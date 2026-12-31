package archive

// Test readers of the worker's ref records (refState, FLT-1279). Tests written against the
// deadlineDeferrals map before it moved into the records read and seed deadline counts here,
// with the same assertions.

func (w *workerState) deadlinesOf(key journalRef) int {
	w.refMu.Lock()
	defer w.refMu.Unlock()
	if st := w.refs[key]; st != nil {
		return st.deadlines
	}
	return 0
}

func (w *workerState) setDeadlines(key journalRef, n int) {
	w.refMu.Lock()
	defer w.refMu.Unlock()
	if w.refs == nil {
		w.refs = map[journalRef]*refState{}
	}
	st := w.refs[key]
	if st == nil {
		st = &refState{}
		w.refs[key] = st
	}
	st.deadlines = n
}

// refCount is the number of ref records held (the old deadline map's length, when only
// deadline counts are in play).
func (w *workerState) refCount() int {
	w.refMu.Lock()
	defer w.refMu.Unlock()
	return len(w.refs)
}
