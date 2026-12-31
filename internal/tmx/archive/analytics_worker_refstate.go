package archive

import (
	"sort"
	"time"

	log "github.com/sirupsen/logrus"
)

// The worker's one record of a journal ref across passes (FLT-1279). Each unit's work in a pass
// gives a result on the unit (outcome, size verdict, ownDeadline); three writers turn results
// into the ref's record:
//
//	settleRun    after the unit's work (executeUnit, or parkOversized for the units it settles)
//	settleFinal  after the finalize that holds the unit commits
//	dropRef      on an explicit replay (backfill or unpark), under the worker lock
//
// and every derived value reads the record: the deadline cap, the known-staller tier and the
// extended budget, the unpark exemption, and the stalled classes in status. No other counter
// keeps any of them.
//
// Transitions (S = the ref's record; an episode is open while deadlines > 0 or unjudged != ""):
//
//	size verdict (under, exempt, over)      settleRun    unjudged, unjudgedPasses, sizeStalled cleared
//	no size verdict, safe cause c           settleRun    unjudged = c, unjudgedPasses+1, sizeStalled |= ownDeadline
//	extraction used its whole own budget    settleRun    deadlines+1; at limits().deadlineDeferrals the
//	                                                     outcome turns terminal (work:timeout)
//	cap decision with the exemption         takeExempt   exempt cleared, whatever follows
//	finalize: completed or parked           settleFinal  S dropped
//	finalize: acknowledged otherwise        settleFinal  queued cleared; deadlines kept (the cap holds)
//	explicit replay                         dropRef      S dropped (an unpark then grants exempt)
//
// The record is in memory: a restart drops every one, as deadline counts always were.
type refState struct {
	// deadlines counts extraction runs of the ref that used the unit's whole own budget since it
	// last completed, parked or was replayed. At limits().deadlineDeferrals its extraction ends
	// in a terminal work:timeout without running.
	deadlines int
	// unjudged is a session's open size failure: the safe cause (stage:class[:SQLSTATE], never
	// row data or message text) of its latest pass that ended before a size verdict, "" once a
	// verdict is reached. unjudgedPasses counts the passes since the failure opened.
	unjudged       string
	unjudgedPasses int
	// sizeStalled: one of those passes used the unit's whole own budget. Like deadlines it puts
	// the ref with the known stallers, on the extended budget, but it never reaches the cap.
	sizeStalled bool
	// since and at are the first and latest pass of the open episode while queued.
	since, at time.Time
	// queued: no finalize has acknowledged the ref's journal entries since the episode's latest
	// pass. A dead-lettered ref keeps its deadlines (the cap) but no longer holds entries.
	queued bool
	// exempt: an explicit unpark's one exemption from the size cap, used at the next cap decision.
	exempt bool
}

func (s *refState) open() bool { return s.deadlines > 0 || s.unjudged != "" }

// stalled is the known-staller tier: the ref used its whole own budget before, in its
// extraction or in its size check, and runs after fresh units, on the extended budget.
func (s *refState) stalled() bool { return s.deadlines > 0 || s.sizeStalled }

// sizeVerdict is a session unit's size judgment in one pass.
type sizeVerdict uint8

const (
	sizeNotRun   sizeVerdict = iota // not a session, or its work ended before the judgment
	sizeUnder                       // within the cap: the judged set is prefetched and written
	sizeExempt                      // an unpark's exemption lifted the cap this once
	sizeOver                        // over the cap: parked, nothing prefetched
	sizeUnjudged                    // an error before the verdict: deferred, sizeCause says why
)

func unitKey(u *journalUnit) journalRef { return journalRef{u.entries[0].kind, u.entries[0].ref} }

// refRead returns a copy of key's record, the zero record when it has none.
func (an *analytics) refRead(key journalRef) refState {
	an.worker.refMu.Lock()
	defer an.worker.refMu.Unlock()
	if st := an.worker.refs[key]; st != nil {
		return *st
	}
	return refState{}
}

// refWrite changes key's record under its lock, and drops it once it holds nothing.
func (an *analytics) refWrite(key journalRef, change func(*refState)) {
	an.worker.refMu.Lock()
	defer an.worker.refMu.Unlock()
	st := an.worker.refs[key]
	if st == nil {
		st = &refState{}
	}
	change(st)
	if !st.open() && !st.exempt {
		delete(an.worker.refs, key)
		return
	}
	if an.worker.refs == nil {
		an.worker.refs = map[journalRef]*refState{}
	}
	an.worker.refs[key] = st
}

// stalledBefore reports a unit on the known-staller tier.
func (an *analytics) stalledBefore(u *journalUnit) bool {
	st := an.refRead(unitKey(u))
	return st.stalled()
}

// deadlineExhausted reports a ref whose extraction has used up its deadline allowance.
func (an *analytics) deadlineExhausted(key journalRef) bool {
	return an.refRead(key).deadlines >= an.limits().deadlineDeferrals
}

// hasExempt reports a session whose unpark exemption is still unused.
func (an *analytics) hasExempt(ref string) bool { return an.refRead(journalRef{"session", ref}).exempt }

// takeExempt uses up a session's unpark exemption, reporting whether it had one.
func (an *analytics) takeExempt(ref string) (had bool) {
	an.refWrite(journalRef{"session", ref}, func(st *refState) {
		had, st.exempt = st.exempt, false
	})
	return had
}

// grantExempt gives a session one exemption from the size cap. The caller holds the worker lock.
func (an *analytics) grantExempt(ref string) {
	an.refWrite(journalRef{"session", ref}, func(st *refState) { st.exempt = true })
}

// dropRef forgets a replayed ref's record. The caller holds the worker lock.
func (an *analytics) dropRef(key journalRef) {
	an.worker.refMu.Lock()
	defer an.worker.refMu.Unlock()
	delete(an.worker.refs, key)
}

// settleRun applies a unit's pass result to its ref's record, and turns the outcome terminal
// when an extraction deadline uses up the allowance.
func (an *analytics) settleRun(u *journalUnit) {
	key := unitKey(u)
	now := time.Now()
	limit := an.limits().deadlineDeferrals
	exhausted := false
	an.refWrite(key, func(st *refState) {
		wasShown := st.open() && st.queued
		switch u.size {
		case sizeUnder, sizeExempt, sizeOver:
			st.unjudged, st.unjudgedPasses, st.sizeStalled = "", 0, false
		case sizeUnjudged:
			st.unjudged = u.sizeCause
			st.unjudgedPasses++
			st.sizeStalled = st.sizeStalled || u.ownDeadline
		}
		// A unit without a size verdict never extracts, so its own deadline is the size read's.
		if u.ownDeadline && u.size != sizeUnjudged {
			st.deadlines++
			exhausted = st.deadlines >= limit
		}
		if st.open() {
			if !wasShown {
				st.since = now
			}
			st.at, st.queued = now, true
		}
	})
	if exhausted {
		u.outcome, u.deadlineExhausted = workFailed, true
		log.WithFields(log.Fields{"kind": key.kind, "ref": key.ref}).Warn("tmx analytics: unit deadline deferrals exhausted")
	}
}

// settleFinal applies committed outcomes: a completed or parked ref starts afresh, and a ref
// whose entries were all acknowledged otherwise (dead-lettered) no longer holds any.
func (an *analytics) settleFinal(units []*journalUnit) {
	for _, u := range units {
		switch u.outcome {
		case workCompleted, workParked:
			an.dropRef(unitKey(u))
		case workFailed:
			acked := u.deadlineExhausted
			if !acked {
				acked = true
				for _, e := range u.entries {
					acked = acked && e.attempts+1 >= maxAttempts
				}
			}
			if acked {
				an.refWrite(unitKey(u), func(st *refState) { st.queued = false })
			}
		}
	}
}

// refCounts reports how many ref records the worker holds, and how many of them hold no journal
// entries: refs a dead-letter or the attempt ceiling acknowledged, kept only so the deadline cap
// still holds for a later entry. Those live until a replay or a restart; each has a failed row
// (its terminal record), so the failed table bounds them.
func (an *analytics) refCounts() (records, unqueued int) {
	an.worker.refMu.Lock()
	defer an.worker.refMu.Unlock()
	for _, st := range an.worker.refs {
		records++
		if st.open() && !st.queued {
			unqueued++
		}
	}
	return records, unqueued
}

// stallStatus lists, by kind, the classes holding refs with an open episode (a deadline stall
// or a size not judged) whose entries are still queued, all of them when the per-kind backlog
// is unknown, else those whose kind still has journal entries.
func (an *analytics) stallStatus(backlog map[string]int64, known bool) []map[string]any {
	type cause struct{ refs, passes int }
	type class struct {
		since, updated            time.Time
		held, deadlines, unjudged int
		causes                    map[string]*cause
	}
	byKind := map[string]*class{}
	an.worker.refMu.Lock()
	for key, st := range an.worker.refs {
		if !st.open() || !st.queued || known && backlog[key.kind] == 0 {
			continue
		}
		c := byKind[key.kind]
		if c == nil {
			c = &class{since: st.since, updated: st.at, causes: map[string]*cause{}}
			byKind[key.kind] = c
		}
		if st.since.Before(c.since) {
			c.since = st.since
		}
		if st.at.After(c.updated) {
			c.updated = st.at
		}
		c.held++
		if st.deadlines > 0 {
			c.deadlines++
		}
		if st.unjudged != "" {
			c.unjudged++
			k := c.causes[st.unjudged]
			if k == nil {
				k = &cause{}
				c.causes[st.unjudged] = k
			}
			k.refs++
			k.passes += st.unjudgedPasses
		}
	}
	an.worker.refMu.Unlock()
	kinds := make([]string, 0, len(byKind))
	for kind := range byKind {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	out := []map[string]any{}
	now := time.Now()
	for _, kind := range kinds {
		c := byKind[kind]
		names := make([]string, 0, len(c.causes))
		for name := range c.causes {
			names = append(names, name)
		}
		sort.Strings(names)
		causes := make([]map[string]any, 0, len(names))
		for _, name := range names {
			causes = append(causes, map[string]any{"cause": name, "refs": c.causes[name].refs, "passes": c.causes[name].passes})
		}
		entry := map[string]any{
			"kind":            kind,
			"since":           c.since.UTC(),
			"stalled_secs":    int64(now.Sub(c.since).Seconds()),
			"held_units":      c.held,
			"deadline_stalls": c.deadlines,
			"size_unjudged":   c.unjudged,
			"size_causes":     causes,
			"updated":         c.updated.UTC(),
		}
		if known {
			entry["journal_entries"] = backlog[kind]
		}
		out = append(out, entry)
	}
	return out
}
