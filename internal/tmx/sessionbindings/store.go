// Package sessionbindings persists session affinity independently of token storage.
package sessionbindings

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/base64"
	"github.com/MoeForge/moego/json"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// escapePrefix marks a session key or alias stored as base64url (FLT-439). Upstream v8.1.16 joins
// the caller scope into affinity keys with NUL, which Postgres TEXT and JSONB refuse. Keys that
// are valid UTF-8 without NUL are stored as they are, so rows written before the escape load
// unchanged. A plain key that already starts with the prefix is escaped too, so every stored value
// decodes to exactly one key. Pre-escape keys start with a provider name, never with "~".
const escapePrefix = "~tmx-b64~"

// skipWarnEvery bounds the warning for bindings Postgres refuses, which repeats every save.
const skipWarnEvery = 10 * time.Minute

func encodeKey(key string) string {
	if strings.IndexByte(key, 0) < 0 && utf8.ValidString(key) && !strings.HasPrefix(key, escapePrefix) {
		return key
	}
	return escapePrefix + base64.RawURLEncoding.EncodeToString([]byte(key))
}

func decodeKey(stored string) (string, error) {
	rest, ok := strings.CutPrefix(stored, escapePrefix)
	if !ok {
		return stored, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(rest)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

type Store struct {
	db       *sql.DB
	table    string
	previous map[string]string
	mu       sync.Mutex
	lastWarn time.Time
}

// warnSkipped logs at most once per skipWarnEvery. It names no session key or auth id.
func (s *Store) warnSkipped(msg string, count int, code string) {
	if count == 0 || time.Since(s.lastWarn) < skipWarnEvery {
		return
	}
	s.lastWarn = time.Now()
	log.WithFields(log.Fields{"skipped": count, "sqlstate": code}).Warn(msg)
}

// Open shares the existing tmx database pool and follows its schema migration style.
func Open(ctx context.Context, db *sql.DB, schema string) (*Store, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	table := `"` + strings.ReplaceAll(schema, `"`, `""`) + `".session_bindings`
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS `+table+` (
 session_key TEXT PRIMARY KEY, auth_id TEXT NOT NULL, aliases JSONB NOT NULL,
 expires_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())`)
	if err != nil {
		return nil, err
	}
	return &Store{db: db, table: table, previous: make(map[string]string)}, nil
}

func (s *Store) Load(ctx context.Context) ([]auth.SessionBinding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT auth_id,aliases,expires_at FROM `+s.table+` WHERE expires_at > now() ORDER BY session_key`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []auth.SessionBinding{}
	unreadable := 0
	for rows.Next() {
		var binding auth.SessionBinding
		var aliases []byte
		if err = rows.Scan(&binding.AuthID, &aliases, &binding.ExpiresAt); err != nil {
			return nil, err
		}
		// One unreadable row costs only its own binding, not the whole restore.
		if json.Unmarshal(aliases, &binding.Aliases) != nil || decodeAliases(binding.Aliases) != nil {
			unreadable++
			continue
		}
		out = append(out, binding)
	}
	s.warnSkipped("tmx: session binding rows skipped on load; aliases unreadable", unreadable, "")
	return out, rows.Err()
}

func decodeAliases(aliases []string) error {
	for i, alias := range aliases {
		key, err := decodeKey(alias)
		if err != nil {
			return err
		}
		aliases[i] = key
	}
	return nil
}

// storedBinding is the binding as it is stored: escaped aliases (a copy; the caller's stay as
// they are). Its JSON is also the change fingerprint, which must keep every byte: plain JSON of
// the raw aliases turns invalid UTF-8 into U+FFFD, so distinct aliases would look unchanged.
func storedBinding(binding auth.SessionBinding) auth.SessionBinding {
	stored := make([]string, len(binding.Aliases))
	for i, alias := range binding.Aliases {
		stored[i] = encodeKey(alias)
	}
	return auth.SessionBinding{AuthID: encodeKey(binding.AuthID), Aliases: stored, ExpiresAt: binding.ExpiresAt}
}

// upsert writes one binding inside a savepoint, so a value Postgres refuses (SQLSTATE class 22,
// data exception) rolls back only that binding and the transaction stays usable.
func (s *Store) upsert(ctx context.Context, tx *sql.Tx, binding auth.SessionBinding, stored []string) (refused string, err error) {
	aliases, err := json.Marshal(stored)
	if err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, `SAVEPOINT tmx_binding`); err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO `+s.table+` (session_key,auth_id,aliases,expires_at) VALUES ($1,$2,$3,$4)
   ON CONFLICT(session_key) DO UPDATE SET auth_id=EXCLUDED.auth_id,aliases=EXCLUDED.aliases,expires_at=EXCLUDED.expires_at,updated_at=now()`, stored[0], binding.AuthID, aliases, binding.ExpiresAt)
	var pgErr *pgconn.PgError
	if err != nil && errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "22") && ctx.Err() == nil {
		if _, errRollback := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT tmx_binding`); errRollback != nil {
			return "", errRollback
		}
		return pgErr.Code, nil
	}
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `RELEASE SAVEPOINT tmx_binding`)
	return "", err
}

// Save writes changed groups and deletes groups invalidated since the last successful save.
func (s *Store) Save(ctx context.Context, bindings []auth.SessionBinding) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[string]string, len(bindings))
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	skipped, skippedCode := 0, ""
	for _, binding := range bindings {
		if len(binding.Aliases) == 0 || !binding.ExpiresAt.After(time.Now()) {
			continue
		}
		key := binding.Aliases[0]
		// PostgreSQL timestamps have microsecond resolution.
		binding.ExpiresAt = binding.ExpiresAt.UTC().Truncate(time.Microsecond)
		stored := storedBinding(binding)
		raw, errMarshal := json.Marshal(stored)
		if errMarshal != nil {
			return errMarshal
		}
		next[key] = string(raw)
		if s.previous[key] == string(raw) {
			continue
		}
		refused, errUpsert := s.upsert(ctx, tx, binding, stored.Aliases)
		if errUpsert != nil {
			return errUpsert
		}
		if refused != "" {
			// Keep the last stored state: its row is neither deleted nor marked current, so the
			// next save tries this binding again.
			skipped, skippedCode = skipped+1, refused
			if old, ok := s.previous[key]; ok {
				next[key] = old
			} else {
				delete(next, key)
			}
		}
	}
	for key := range s.previous {
		if _, ok := next[key]; !ok {
			if _, err = tx.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE session_key=$1`, encodeKey(key)); err != nil {
				return err
			}
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE expires_at <= now()`); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.previous = next
	s.warnSkipped("tmx: session bindings skipped; Postgres refused a value", skipped, skippedCode)
	return nil
}

type Worker struct {
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
	store   *Store
	manager *auth.Manager
	enabled func() bool
}

func Start(ctx context.Context, db *sql.DB, schema string, manager *auth.Manager, enabled func() bool) (*Worker, error) {
	store, err := Open(ctx, db, schema)
	if err != nil {
		return nil, err
	}
	w := &Worker{make(chan struct{}), make(chan struct{}), sync.Once{}, store, manager, enabled}
	if enabled() {
		if err = w.restore(ctx); err != nil {
			return nil, fmt.Errorf("restore session bindings: %w", err)
		}
	}
	go w.run()
	return w, nil
}
func (w *Worker) restore(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	bindings, err := w.store.Load(ctx)
	if err != nil {
		return err
	}
	// Track loaded keys too, so disabled/removed credentials are deleted on the next save.
	for _, b := range bindings {
		if len(b.Aliases) > 0 {
			w.store.previous[b.Aliases[0]] = "loaded"
		}
	}
	w.manager.RestoreSessionBindings(bindings)
	return nil
}
func (w *Worker) flush() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.store.Save(ctx, w.manager.SnapshotSessionBindings()); err != nil {
		log.WithError(err).Warn("tmx: session binding persistence failed")
	}
}
func (w *Worker) run() {
	defer close(w.done)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	wasEnabled := w.enabled()
	for {
		select {
		case <-ticker.C:
			enabled := w.enabled()
			if enabled && !wasEnabled {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := w.restore(ctx)
				cancel()
				if err != nil {
					log.WithError(err).Warn("tmx: session binding restore failed")
					continue
				}
			}
			if enabled {
				w.flush()
			}
			wasEnabled = enabled
		case <-w.stop:
			if w.enabled() {
				w.flush()
			}
			return
		}
	}
}
func (w *Worker) Close() {
	if w == nil {
		return
	}
	w.once.Do(func() { close(w.stop); <-w.done })
}

// CloseContext bounds the final binding save by the service shutdown window.
func (w *Worker) CloseContext(ctx context.Context) {
	if w == nil {
		return
	}
	done := make(chan struct{})
	go func() { w.Close(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// FlushContext checkpoints bindings while the service still accepts completions.
func (w *Worker) FlushContext(ctx context.Context) error {
	if w == nil || !w.enabled() {
		return nil
	}
	return w.store.Save(ctx, w.manager.SnapshotSessionBindings())
}
