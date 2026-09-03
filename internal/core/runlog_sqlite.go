// ============================================================================
// SQLite-backed RunEventStore Implementation
// ============================================================================
// Provides:
// - Durable event storage with crash recovery
// - Efficient replay from any sequence number
// - Tail functionality for UI streaming
// - Concurrent-safe access

package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// ErrDuplicateEvent is returned when an event's DedupeKey was already journaled for the run.
var ErrDuplicateEvent = errors.New("duplicate event: dedupe key already journaled")

// SQLiteRunEventStore implements RunEventStore with SQLite persistence
type SQLiteRunEventStore struct {
	db     *sql.DB
	dbPath string
	mu     sync.RWMutex

	// Secrets vault (spec C.2): run_secrets rows are AES-256-GCM encrypted
	// under the deployment wrap key, in the one format every vault home shares
	// (vault.go). A nil vault is disabled and SaveSecret fails closed with
	// ErrVaultDisabled — never an ephemeral key.
	vault *VaultCrypto

	// Prepared statements for performance
	stmtQuery           *sql.Stmt
	stmtQueryByType     *sql.Stmt
	stmtQueryByCorrel   *sql.Stmt
	stmtGetLastSeq      *sql.Stmt
	stmtGetLatestEvents *sql.Stmt
}

// SQLiteStoreConfig configures the SQLite store
type SQLiteStoreConfig struct {
	// Path to the SQLite database file
	DBPath string

	// WrapKey is the optional run_secrets wrapping-key material (spec C.2.3):
	// AGENTD_WRAP_KEY / a mounted key file in agentd standalone, fabricd-held
	// in ledger mode. nil = vault disabled (SaveSecret fails with a clear
	// error; never an ephemeral key). The material is never stored or logged.
	WrapKey []byte

	// WAL mode for better concurrent access (default: true)
	WALMode bool

	// Busy timeout in milliseconds (default: 5000)
	BusyTimeoutMS int

	// Sync mode: "OFF", "NORMAL", "FULL" (default: "NORMAL")
	SyncMode string
}

// DefaultSQLiteStoreConfig returns sensible defaults
func DefaultSQLiteStoreConfig(dbPath string) SQLiteStoreConfig {
	return SQLiteStoreConfig{
		DBPath:        dbPath,
		WALMode:       true,
		BusyTimeoutMS: 5000,
		SyncMode:      "NORMAL",
	}
}

// NewSQLiteRunEventStore creates a new SQLite-backed event store
func NewSQLiteRunEventStore(config SQLiteStoreConfig) (*SQLiteRunEventStore, error) {
	// Ensure directory exists
	dir := filepath.Dir(config.DBPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create database directory: %w", err)
	}

	// Open database with modernc.org/sqlite driver
	db, err := sql.Open("sqlite", config.DBPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Configure database
	pragmas := []string{
		fmt.Sprintf("PRAGMA busy_timeout = %d", config.BusyTimeoutMS),
		fmt.Sprintf("PRAGMA synchronous = %s", config.SyncMode),
	}
	if config.WALMode {
		pragmas = append(pragmas, "PRAGMA journal_mode = WAL")
	}

	for _, pragma := range pragmas {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to set pragma %q: %w", pragma, err)
		}
	}

	// Create schema
	if err := createSchema(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create schema: %w", err)
	}

	store := &SQLiteRunEventStore{
		db:     db,
		dbPath: config.DBPath,
	}

	// Prepare statements
	if err := store.prepareStatements(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to prepare statements: %w", err)
	}

	// Enable the secrets vault when the caller supplied wrap material.
	if len(config.WrapKey) > 0 {
		if err := store.SetWrapKey(config.WrapKey); err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to configure vault wrap key: %w", err)
		}
	}

	return store, nil
}

// createSchema creates the database schema
func createSchema(db *sql.DB) error {
	schema := `
		CREATE TABLE IF NOT EXISTS run_events (
			run_id       TEXT NOT NULL,
			seq          INTEGER NOT NULL,
			ts           INTEGER NOT NULL,
			type         TEXT NOT NULL,
			payload_json TEXT NOT NULL,
			agent_id     INTEGER,
			correlation  INTEGER,
			conversation INTEGER,
			metadata_json TEXT,
			PRIMARY KEY (run_id, seq)
		);

		CREATE INDEX IF NOT EXISTS idx_run_events_ts 
			ON run_events(run_id, ts);

		CREATE INDEX IF NOT EXISTS idx_run_events_type 
			ON run_events(run_id, type);

		CREATE INDEX IF NOT EXISTS idx_run_events_correlation 
			ON run_events(correlation) WHERE correlation IS NOT NULL AND correlation != 0;

		-- Track run metadata for quick lookups
		CREATE TABLE IF NOT EXISTS runs (
			run_id     TEXT PRIMARY KEY,
			started_at INTEGER NOT NULL,
			ended_at   INTEGER,
			status     TEXT NOT NULL DEFAULT 'running',
			last_seq   INTEGER NOT NULL DEFAULT 0
		);

		CREATE INDEX IF NOT EXISTS idx_runs_status 
			ON runs(status);
	`

	if _, err := db.Exec(schema); err != nil {
		return err
	}

	// Run migrations for existing databases
	return migrateSchema(db)
}

// migrateSchema handles schema upgrades for existing databases
func migrateSchema(db *sql.DB) error {
	// Migration 1: Add thread_id column to runs table
	_, err := db.Exec(`ALTER TABLE runs ADD COLUMN thread_id TEXT`)
	if err != nil {
		// Ignore error if column already exists (SQLite returns "duplicate column name")
		errStr := err.Error()
		if !stringContains(errStr, "duplicate column") && !stringContains(errStr, "already exists") {
			return err
		}
	}

	// Create index for thread_id (ignore if exists)
	_, _ = db.Exec(`CREATE INDEX IF NOT EXISTS idx_runs_thread ON runs(thread_id) WHERE thread_id IS NOT NULL`)

	// ============================================================================
	// Migration 2: 8-Hour Runtime Support (leases, progress, snapshots)
	// ============================================================================

	// Add lease and progress fields to runs table
	migrations := []string{
		`ALTER TABLE runs ADD COLUMN lease_owner TEXT`,
		`ALTER TABLE runs ADD COLUMN lease_expires_at INTEGER`,
		`ALTER TABLE runs ADD COLUMN last_heartbeat_at INTEGER`,
		`ALTER TABLE runs ADD COLUMN current_step INTEGER DEFAULT 0`,
		`ALTER TABLE runs ADD COLUMN max_steps INTEGER`,
		`ALTER TABLE runs ADD COLUMN run_timeout_sec INTEGER`,
		`ALTER TABLE runs ADD COLUMN waiting_reason TEXT`,
		`ALTER TABLE runs ADD COLUMN last_error TEXT`,
	}

	for _, m := range migrations {
		_, err := db.Exec(m)
		if err != nil {
			errStr := err.Error()
			if !stringContains(errStr, "duplicate column") && !stringContains(errStr, "already exists") {
				return err
			}
		}
	}

	// Create index for lease recovery queries
	_, _ = db.Exec(`CREATE INDEX IF NOT EXISTS idx_runs_lease ON runs(status, lease_expires_at)`)

	// Add dedupe_key to run_events for idempotent replay
	_, err = db.Exec(`ALTER TABLE run_events ADD COLUMN dedupe_key TEXT`)
	if err != nil {
		errStr := err.Error()
		if !stringContains(errStr, "duplicate column") && !stringContains(errStr, "already exists") {
			return err
		}
	}

	// Unique index for dedupe (only where dedupe_key is set)
	_, _ = db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_events_dedupe ON run_events(run_id, dedupe_key) WHERE dedupe_key IS NOT NULL`)

	// Create snapshots table for checkpoint persistence
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS snapshots (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			run_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			created_at INTEGER NOT NULL,
			schema_version INTEGER NOT NULL,
			codec TEXT NOT NULL DEFAULT 'gzip+cowrie',
			payload_blob BLOB NOT NULL,
			size_bytes INTEGER NOT NULL,
			UNIQUE(run_id, seq)
		)
	`)
	if err != nil {
		return fmt.Errorf("create snapshots table: %w", err)
	}

	// Index for snapshot lookup
	_, _ = db.Exec(`CREATE INDEX IF NOT EXISTS idx_snapshots_run ON snapshots(run_id, seq DESC)`)

	// ============================================================================
	// Migration 3: Secrets Vault (spec C.2.1)
	// ============================================================================
	// One encrypted secret per (run, key_name). ciphertext is nonce||AES-256-GCM
	// of the plaintext (never the plaintext itself, so no journal/DB scan can
	// recover it). wrap_key_id is the fingerprint of the deployment key that
	// encrypted the row (C.2.3), kept per row so a wrap-key rotation can
	// re-encrypt exactly the affected rows offline. revoked_at IS NULL = live;
	// a revoked row is kept for audit and never returned by LoadSecrets. STRICT
	// typing keeps the BLOB column honest.
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS run_secrets (
			run_id       TEXT NOT NULL,
			key_name     TEXT NOT NULL,   -- "llm.api_key", "tool_bridge.token", ...
			ciphertext   BLOB NOT NULL,   -- nonce||AES-256-GCM(plaintext)
			wrap_key_id  TEXT NOT NULL,   -- fingerprint of the wrapping key (C.2.3)
			created_at   INTEGER NOT NULL,
			revoked_at   INTEGER,         -- NULL = live
			PRIMARY KEY (run_id, key_name)
		) STRICT
	`)
	if err != nil {
		return fmt.Errorf("create run_secrets table: %w", err)
	}

	// ============================================================================
	// Migration 4: Cross-harness grading (task identity + which harness ran it)
	// ============================================================================
	// task_id is sha256(canonical JSON of the task spec), computed by the CALLER
	// and stored opaquely: agentd never learns how the fingerprint is made, which
	// is what keeps it from having to import fabric (where the canonicaliser and
	// its stability test already live). harness names who drove the loop --
	// "agentd" for its own runs, "hermes"/"claude-code"/"omp" for a foreign tape
	// posted to POST /runs/{id}/events.
	//
	// Together they are the entire grading primitive: one task run by several
	// harnesses is a GROUP BY (task_id, harness). Nothing here dedupes or skips
	// work because a fingerprint matched -- identity is for grouping and lookup.
	for _, m := range []string{
		`ALTER TABLE runs ADD COLUMN task_id TEXT`,
		`ALTER TABLE runs ADD COLUMN harness TEXT`,
	} {
		if _, err := db.Exec(m); err != nil {
			errStr := err.Error()
			if !stringContains(errStr, "duplicate column") && !stringContains(errStr, "already exists") {
				return err
			}
		}
	}
	_, _ = db.Exec(`CREATE INDEX IF NOT EXISTS idx_runs_task ON runs(task_id, harness) WHERE task_id IS NOT NULL`)

	return nil
}

// metaString pulls an optional string out of event metadata as a SQL-friendly
// any: nil when absent or empty, so COALESCE in an upsert keeps the stored
// value instead of overwriting it with "".
func metaString(m map[string]any, key string) any {
	if v, ok := m[key].(string); ok && v != "" {
		return v
	}
	return nil
}

// stringContains is a simple substring check to avoid import cycles
func stringContains(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// prepareStatements prepares SQL statements for reuse
func (s *SQLiteRunEventStore) prepareStatements() error {
	var err error

	// Query events from sequence
	s.stmtQuery, err = s.db.Prepare(`
		SELECT run_id, seq, ts, type, payload_json, agent_id, correlation, conversation, metadata_json, dedupe_key
		FROM run_events
		WHERE run_id = ? AND seq >= ?
		ORDER BY seq ASC
		LIMIT ?
	`)
	if err != nil {
		return fmt.Errorf("prepare query: %w", err)
	}

	// Query by type
	s.stmtQueryByType, err = s.db.Prepare(`
		SELECT run_id, seq, ts, type, payload_json, agent_id, correlation, conversation, metadata_json, dedupe_key
		FROM run_events
		WHERE run_id = ? AND type = ?
		ORDER BY seq ASC
	`)
	if err != nil {
		return fmt.Errorf("prepare query by type: %w", err)
	}

	// Query by correlation
	s.stmtQueryByCorrel, err = s.db.Prepare(`
		SELECT run_id, seq, ts, type, payload_json, agent_id, correlation, conversation, metadata_json, dedupe_key
		FROM run_events
		WHERE correlation = ?
		ORDER BY seq ASC
	`)
	if err != nil {
		return fmt.Errorf("prepare query by correlation: %w", err)
	}

	// Get last sequence number
	s.stmtGetLastSeq, err = s.db.Prepare(`
		SELECT COALESCE(MAX(seq), 0) FROM run_events WHERE run_id = ?
	`)
	if err != nil {
		return fmt.Errorf("prepare get last seq: %w", err)
	}

	// Get latest events (for tail)
	s.stmtGetLatestEvents, err = s.db.Prepare(`
		SELECT run_id, seq, ts, type, payload_json, agent_id, correlation, conversation, metadata_json, dedupe_key
		FROM run_events
		WHERE run_id = ? AND seq > ?
		ORDER BY seq ASC
	`)
	if err != nil {
		return fmt.Errorf("prepare get latest events: %w", err)
	}

	return nil
}

// ============================================================================
// RunEventStore Interface Implementation
// ============================================================================

// Append stores a new event
func (s *SQLiteRunEventStore) Append(event *RunEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	payloadJSON, err := json.Marshal(event.Payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}
	var metadataJSON []byte
	if event.Metadata != nil {
		if metadataJSON, err = json.Marshal(event.Metadata); err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}
	}
	// Secrets never reach disk: redact at the single write path (SSE tails this table too).
	payloadJSON = redactJSON(payloadJSON)
	metadataJSON = redactJSON(metadataJSON)
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	ts := event.Timestamp.UnixMilli()
	var dedupe any
	if event.DedupeKey != "" {
		dedupe = event.DedupeKey
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// seq is assigned in SQL, inside the tx, so it survives restarts.
	err = tx.QueryRow(`
		INSERT INTO run_events (run_id, seq, ts, type, payload_json, agent_id, correlation, conversation, metadata_json, dedupe_key)
		VALUES (?, (SELECT COALESCE(MAX(seq), 0) + 1 FROM run_events WHERE run_id = ?), ?, ?, ?, ?, ?, ?, ?, ?)
		RETURNING seq`,
		string(event.RunID), string(event.RunID), ts, string(event.Type), string(payloadJSON),
		event.AgentID, uint64(event.Correlation), uint64(event.Conversation), string(metadataJSON), dedupe,
	).Scan(&event.SeqNum)
	if err != nil {
		if strings.Contains(err.Error(), "dedupe_key") {
			return ErrDuplicateEvent
		}
		return fmt.Errorf("failed to insert event: %w", err)
	}

	// The runs row is created by whichever event arrives first, not only by
	// RUN_STARTED. A foreign harness posting its tape to POST /runs/{id}/events
	// need not open with RUN_STARTED, and every branch below except that one is
	// an UPDATE -- so without this the run would exist in run_events and be
	// invisible to ListRuns, GetRunInfo and every reader built on the runs table.
	//
	// task_id and harness ride in metadata alongside thread_id rather than in
	// the payload: they describe the run, not the event, and any event of the
	// run may carry them. COALESCE means the first event to name them wins and
	// a later silent event cannot erase them.
	if _, err := tx.Exec(`
		INSERT INTO runs (run_id, started_at, status, last_seq, task_id, harness)
		VALUES (?, ?, 'running', ?, ?, ?)
		ON CONFLICT(run_id) DO UPDATE SET
			task_id = COALESCE(excluded.task_id, task_id),
			harness = COALESCE(excluded.harness, harness)`,
		string(event.RunID), ts, event.SeqNum,
		metaString(event.Metadata, "task_id"), metaString(event.Metadata, "harness"),
	); err != nil {
		return err
	}

	switch event.Type {
	case RunEventRunStarted:
		// UPDATE, not the INSERT OR REPLACE this used to be: REPLACE deletes the
		// row and re-inserts it, so a second RUN_STARTED silently nulled every
		// column it did not name -- lease, current_step, max_steps, last_error.
		_, err = tx.Exec(`UPDATE runs SET thread_id = COALESCE(?, thread_id),
			started_at = ?, status = 'running', last_seq = ? WHERE run_id = ?`,
			metaString(event.Metadata, "thread_id"), ts, event.SeqNum, string(event.RunID))
	case RunEventRunCompleted, RunEventRunFailed, RunEventRunCancelled:
		status := "completed"
		switch event.Type {
		case RunEventRunFailed:
			status = "failed"
		case RunEventRunCancelled:
			status = "cancelled"
		}
		// Why the run ended, in the one indexed column that answers it. Until
		// now only the recovery path wrote last_error, so a run that died
		// in-process left it NULL and its reason lived only inside the terminal
		// event's payload -- which is why "which runs failed, and why" was not
		// a question this journal could answer without a scan.
		//
		// The reason is read back out of the REDACTED payloadJSON rather than
		// off event.Payload: redaction rewrites the marshaled bytes, not the
		// struct, so the struct field would put an unredacted "401 for key
		// sk-..." into a column the HTTP layer serves. RUN_CANCELLED reuses
		// Payload.Error for its reason, so a cancelled run explains itself in
		// the same column. COALESCE keeps a reason the recovery path already
		// recorded when the terminal event carries none.
		var reason struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(payloadJSON, &reason) // payloadJSON is our own Marshal output; no reason is not an error
		_, err = tx.Exec(`UPDATE runs SET ended_at = ?, status = ?, last_seq = ?,
			last_error = COALESCE(NULLIF(?, ''), last_error) WHERE run_id = ?`,
			ts, status, event.SeqNum, reason.Error, string(event.RunID))
	default:
		_, err = tx.Exec(`UPDATE runs SET last_seq = ? WHERE run_id = ?`, event.SeqNum, string(event.RunID))
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

// Query retrieves events starting from a sequence number
func (s *SQLiteRunEventStore) Query(runID RunID, fromSeq uint64, limit int) ([]*RunEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if limit <= 0 {
		limit = 1000
	}

	rows, err := s.stmtQuery.Query(string(runID), fromSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("query failed: %w", err)
	}
	defer rows.Close()

	return s.scanEvents(rows)
}

// QueryByType retrieves events of a specific type
func (s *SQLiteRunEventStore) QueryByType(runID RunID, eventType RunEventType) ([]*RunEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.stmtQueryByType.Query(string(runID), string(eventType))
	if err != nil {
		return nil, fmt.Errorf("query by type failed: %w", err)
	}
	defer rows.Close()

	return s.scanEvents(rows)
}

// QueryByCorrelation retrieves events by correlation ID
func (s *SQLiteRunEventStore) QueryByCorrelation(correlation MsgID) ([]*RunEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.stmtQueryByCorrel.Query(uint64(correlation))
	if err != nil {
		return nil, fmt.Errorf("query by correlation failed: %w", err)
	}
	defer rows.Close()

	return s.scanEvents(rows)
}

// GetLastSeqNum returns the last sequence number for a run
func (s *SQLiteRunEventStore) GetLastSeqNum(runID RunID) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var seq uint64
	err := s.stmtGetLastSeq.QueryRow(string(runID)).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("get last seq failed: %w", err)
	}
	return seq, nil
}

// Close closes the database connection
func (s *SQLiteRunEventStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Close prepared statements
	if s.stmtQuery != nil {
		s.stmtQuery.Close()
	}
	if s.stmtQueryByType != nil {
		s.stmtQueryByType.Close()
	}
	if s.stmtQueryByCorrel != nil {
		s.stmtQueryByCorrel.Close()
	}
	if s.stmtGetLastSeq != nil {
		s.stmtGetLastSeq.Close()
	}
	if s.stmtGetLatestEvents != nil {
		s.stmtGetLatestEvents.Close()
	}

	return s.db.Close()
}

// ============================================================================
// Extended Functionality: Tail, Run Management
// ============================================================================

// Tail returns new events since lastSeq (for streaming)
func (s *SQLiteRunEventStore) Tail(runID RunID, lastSeq uint64) ([]*RunEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.stmtGetLatestEvents.Query(string(runID), lastSeq)
	if err != nil {
		return nil, fmt.Errorf("tail query failed: %w", err)
	}
	defer rows.Close()

	return s.scanEvents(rows)
}

// TailChannel returns a channel that streams new events (poll-based)
func (s *SQLiteRunEventStore) TailChannel(ctx context.Context, runID RunID, fromSeq uint64, pollInterval time.Duration) <-chan *RunEvent {
	ch := make(chan *RunEvent, 100)

	go func() {
		defer close(ch)

		lastSeq := fromSeq
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				done := s.isRunComplete(runID) // read before Tail: the terminal event is committed with the status
				events, err := s.Tail(runID, lastSeq)
				if err != nil {
					continue // Log and retry
				}

				for _, event := range events {
					select {
					case ch <- event:
						lastSeq = event.SeqNum
					case <-ctx.Done():
						return
					}
				}

				if done {
					return
				}
			}
		}
	}()

	return ch
}

// isRunComplete checks if a run has finished
func (s *SQLiteRunEventStore) isRunComplete(runID RunID) bool {
	var status string
	err := s.db.QueryRow(`SELECT status FROM runs WHERE run_id = ?`, string(runID)).Scan(&status)
	if err != nil {
		return false
	}
	return status == "completed" || status == "failed" || status == "cancelled"
}

// ReplayAll replays all events for a run
func (s *SQLiteRunEventStore) ReplayAll(runID RunID) ([]*RunEvent, error) {
	return s.Query(runID, 0, 0)
}

// GetRunStatus returns the current status of a run
func (s *SQLiteRunEventStore) GetRunStatus(runID RunID) (string, error) {
	var status string
	err := s.db.QueryRow(`SELECT status FROM runs WHERE run_id = ?`, string(runID)).Scan(&status)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("run not found: %s", runID)
	}
	return status, err
}

// ListRuns returns whole run rows matching the status filter, newest first.
// It hands back *RunInfo rather than ids because every caller needed the row
// anyway and re-queried it one run at a time -- N+1 round trips to render one
// listing, and a listing that showed only what a second query could afford.
func (s *SQLiteRunEventStore) ListRuns(status string, limit int) ([]*RunInfo, error) {
	query := `SELECT ` + runInfoColumns + ` FROM runs`
	args := []any{}

	if status != "" {
		query += ` WHERE status = ?`
		args = append(args, status)
	}

	query += ` ORDER BY started_at DESC`

	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("list runs failed: %w", err)
	}
	defer rows.Close()

	var infos []*RunInfo
	for rows.Next() {
		info, err := scanRunInfo(rows)
		if err != nil {
			return nil, fmt.Errorf("list runs: %w", err)
		}
		infos = append(infos, info)
	}

	return infos, rows.Err()
}

// DeleteRun deletes all events for a run
func (s *SQLiteRunEventStore) DeleteRun(runID RunID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`DELETE FROM run_events WHERE run_id = ?`, string(runID)); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM runs WHERE run_id = ?`, string(runID)); err != nil {
		return err
	}

	return tx.Commit()
}

// Vacuum runs VACUUM to reclaim space
func (s *SQLiteRunEventStore) Vacuum() error {
	_, err := s.db.Exec("VACUUM")
	return err
}

// ============================================================================
// Internal Helpers
// ============================================================================

// scanEvents scans rows into RunEvent slice
func (s *SQLiteRunEventStore) scanEvents(rows *sql.Rows) ([]*RunEvent, error) {
	var events []*RunEvent

	for rows.Next() {
		var (
			runID        string
			seq          uint64
			ts           int64
			eventType    string
			payloadJSON  string
			agentID      sql.NullInt64
			correlation  sql.NullInt64
			conversation sql.NullInt64
			metadataJSON sql.NullString
			dedupeKey    sql.NullString
		)

		err := rows.Scan(
			&runID, &seq, &ts, &eventType, &payloadJSON,
			&agentID, &correlation, &conversation, &metadataJSON, &dedupeKey,
		)
		if err != nil {
			return nil, fmt.Errorf("scan failed: %w", err)
		}

		event := &RunEvent{
			RunID:     RunID(runID),
			SeqNum:    seq,
			Timestamp: time.UnixMilli(ts),
			Type:      RunEventType(eventType),
		}

		// Parse payload. The typed struct is what every existing reader
		// asserts on, so it stays; RawPayload keeps the bytes the struct has
		// no field for (see RunEvent.RawPayload).
		if payloadJSON != "" {
			event.RawPayload = json.RawMessage(payloadJSON)
			var payload RunEventPayload
			if err := json.Unmarshal([]byte(payloadJSON), &payload); err == nil {
				event.Payload = &payload
			}
		}

		// Optional fields
		if agentID.Valid {
			event.AgentID = AgentID(agentID.Int64)
		}
		if correlation.Valid {
			event.Correlation = MsgID(correlation.Int64)
		}
		if conversation.Valid {
			event.Conversation = ConvID(conversation.Int64)
		}
		if metadataJSON.Valid && metadataJSON.String != "" {
			var metadata map[string]any
			if err := json.Unmarshal([]byte(metadataJSON.String), &metadata); err == nil {
				event.Metadata = metadata
			}
		}
		if dedupeKey.Valid {
			event.DedupeKey = dedupeKey.String
		}

		events = append(events, event)
	}

	return events, rows.Err()
}

// ============================================================================
// Lease Management (8-Hour Runtime Support)
// ============================================================================

// RunStatus represents the state of a run
type RunStatus string

const (
	RunStatusQueued           RunStatus = "queued"
	RunStatusRunning          RunStatus = "running"
	RunStatusPaused           RunStatus = "paused"
	RunStatusPausedRequested  RunStatus = "paused_requested"
	RunStatusAwaitingApproval RunStatus = "awaiting_approval"
	RunStatusCompleted        RunStatus = "completed"
	RunStatusFailed           RunStatus = "failed"
	RunStatusCancelled        RunStatus = "cancelled"
	RunStatusTimedOut         RunStatus = "timed_out"
	RunStatusStuck            RunStatus = "stuck"
	RunStatusNeedsReview      RunStatus = "needs_review"
)

// RunInfo contains extended run information for recovery and monitoring
type RunInfo struct {
	RunID           RunID
	ThreadID        string
	Status          RunStatus
	StartedAt       time.Time
	EndedAt         *time.Time
	LastSeq         uint64
	LeaseOwner      string
	LeaseExpiresAt  *time.Time
	LastHeartbeatAt *time.Time
	CurrentStep     int
	MaxSteps        int
	RunTimeoutSec   int
	WaitingReason   string
	LastError       string
	TaskID          string // sha256 of the task spec, computed by the caller (migration 4)
	Harness         string // who drove the loop: agentd, hermes, claude-code, omp
}

// TryAcquireLease atomically acquires a lease for a run.
// Returns true if the lease was acquired, false if already held by another worker.
func (s *SQLiteRunEventStore) TryAcquireLease(ctx context.Context, runID RunID, owner string, duration time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().Unix()
	exp := time.Now().Add(duration).Unix()

	res, err := s.db.ExecContext(ctx, `
		UPDATE runs
		SET lease_owner = ?, lease_expires_at = ?, last_heartbeat_at = ?, status = 'running'
		WHERE run_id = ?
		  AND (lease_expires_at IS NULL OR lease_expires_at < ?)
		  AND status IN ('queued', 'running', 'paused_requested', 'needs_review')
	`, owner, exp, now, string(runID), now)
	if err != nil {
		return false, fmt.Errorf("acquire lease: %w", err)
	}

	n, _ := res.RowsAffected()
	return n == 1, nil
}

// ExtendLease extends the lease for a run (heartbeat).
// Returns error if the lease is not held by this owner.
func (s *SQLiteRunEventStore) ExtendLease(ctx context.Context, runID RunID, owner string, duration time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().Unix()
	exp := time.Now().Add(duration).Unix()

	res, err := s.db.ExecContext(ctx, `
		UPDATE runs
		SET lease_expires_at = ?, last_heartbeat_at = ?
		WHERE run_id = ?
		  AND lease_owner = ?
		  AND status = 'running'
	`, exp, now, string(runID), owner)
	if err != nil {
		return fmt.Errorf("extend lease: %w", err)
	}

	n, _ := res.RowsAffected()
	if n != 1 {
		return fmt.Errorf("lease not held by %s", owner)
	}
	return nil
}

// ReleaseLease releases the lease for a run.
func (s *SQLiteRunEventStore) ReleaseLease(ctx context.Context, runID RunID, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.db.ExecContext(ctx, `
		UPDATE runs
		SET lease_owner = NULL, lease_expires_at = NULL
		WHERE run_id = ?
		  AND lease_owner = ?
	`, string(runID), owner)
	return err
}

// FindRecoverableRuns finds runs that need recovery:
// - Status is 'running' but lease has expired
// - Status is 'queued' (never started or interrupted before lease)
// - Status is 'needs_review' with no active lease
//
// A run whose harness is not agentd is never a candidate. Recovery resumes a
// run by replaying agentd's own loop from its snapshot; there is no loop to
// resume for a tape another harness wrote, and resumeRun rejects one for
// lacking a RUN_STARTED event -- which recoverRun then records as a *failed*
// run with a fabricated last_error. That is worse than doing nothing: status
// and last_error are the columns the whole cross-harness corpus is graded on,
// so a sweep that cannot possibly help must not be allowed to write to them.
// Foreign rows sit at 'running' until their own harness posts an outcome,
// which is an honest "still open", not an invented failure.
func (s *SQLiteRunEventStore) FindRecoverableRuns(ctx context.Context) ([]RunID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().Unix()

	rows, err := s.db.QueryContext(ctx, `
		SELECT run_id FROM runs
		WHERE (harness IS NULL OR harness IN ('', 'agentd'))
		  AND (
			-- Running but lease expired
			(status = 'running' AND (lease_expires_at IS NULL OR lease_expires_at < ?))
			-- Queued and waiting
			OR status = 'queued'
		)
		ORDER BY started_at ASC
	`, now)
	if err != nil {
		return nil, fmt.Errorf("find recoverable runs: %w", err)
	}
	defer rows.Close()

	var runIDs []RunID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		runIDs = append(runIDs, RunID(id))
	}

	return runIDs, rows.Err()
}

// runInfoColumns is the one column list behind every runs-row read. It and
// scanRunInfo are a pair: the SELECT order and the Scan order must match, so
// they live adjacent and are never written twice.
const runInfoColumns = `run_id, thread_id, status, started_at, ended_at, last_seq,
		lease_owner, lease_expires_at, last_heartbeat_at,
		current_step, max_steps, run_timeout_sec, waiting_reason, last_error,
		task_id, harness`

// scanRunInfo decodes one runs row selected with runInfoColumns. *sql.Row and
// *sql.Rows both satisfy the parameter, so the single-row and list paths share
// one decoder: a column added to one read cannot silently skip the other.
// The error is returned unwrapped so callers can still test sql.ErrNoRows.
func scanRunInfo(sc interface{ Scan(...any) error }) (*RunInfo, error) {
	var (
		info            RunInfo
		threadID        sql.NullString
		endedAt         sql.NullInt64
		leaseOwner      sql.NullString
		leaseExpiresAt  sql.NullInt64
		lastHeartbeatAt sql.NullInt64
		currentStep     sql.NullInt64
		maxSteps        sql.NullInt64
		runTimeoutSec   sql.NullInt64
		waitingReason   sql.NullString
		lastError       sql.NullString
		taskID          sql.NullString
		harness         sql.NullString
		startedAt       int64
		status          string
	)

	if err := sc.Scan(
		&info.RunID, &threadID, &status, &startedAt, &endedAt, &info.LastSeq,
		&leaseOwner, &leaseExpiresAt, &lastHeartbeatAt,
		&currentStep, &maxSteps, &runTimeoutSec, &waitingReason, &lastError,
		&taskID, &harness,
	); err != nil {
		return nil, err
	}

	info.Status = RunStatus(status)
	info.StartedAt = time.Unix(startedAt/1000, (startedAt%1000)*1e6)

	if threadID.Valid {
		info.ThreadID = threadID.String
	}
	if endedAt.Valid {
		t := time.Unix(endedAt.Int64/1000, (endedAt.Int64%1000)*1e6)
		info.EndedAt = &t
	}
	if leaseOwner.Valid {
		info.LeaseOwner = leaseOwner.String
	}
	if leaseExpiresAt.Valid {
		t := time.Unix(leaseExpiresAt.Int64, 0)
		info.LeaseExpiresAt = &t
	}
	if lastHeartbeatAt.Valid {
		t := time.Unix(lastHeartbeatAt.Int64, 0)
		info.LastHeartbeatAt = &t
	}
	if currentStep.Valid {
		info.CurrentStep = int(currentStep.Int64)
	}
	if maxSteps.Valid {
		info.MaxSteps = int(maxSteps.Int64)
	}
	if runTimeoutSec.Valid {
		info.RunTimeoutSec = int(runTimeoutSec.Int64)
	}
	if waitingReason.Valid {
		info.WaitingReason = waitingReason.String
	}
	if lastError.Valid {
		info.LastError = lastError.String
	}
	if taskID.Valid {
		info.TaskID = taskID.String
	}
	if harness.Valid {
		info.Harness = harness.String
	}

	return &info, nil
}

// GetRunInfo retrieves extended run information
func (s *SQLiteRunEventStore) GetRunInfo(ctx context.Context, runID RunID) (*RunInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	info, err := scanRunInfo(s.db.QueryRowContext(ctx,
		`SELECT `+runInfoColumns+` FROM runs WHERE run_id = ?`, string(runID)))
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("run not found: %s", runID)
	}
	if err != nil {
		return nil, fmt.Errorf("get run info: %w", err)
	}
	return info, nil
}

// UpdateRunProgress updates the current step and optionally status
func (s *SQLiteRunEventStore) UpdateRunProgress(ctx context.Context, runID RunID, step int, status *RunStatus, waitingReason, lastError *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	query := `UPDATE runs SET current_step = ?`
	args := []interface{}{step}

	if status != nil {
		query += `, status = ?`
		args = append(args, string(*status))
	}
	if waitingReason != nil {
		query += `, waiting_reason = ?`
		args = append(args, *waitingReason)
	}
	if lastError != nil {
		query += `, last_error = ?`
		args = append(args, *lastError)
	}

	query += ` WHERE run_id = ?`
	args = append(args, string(runID))

	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

// SetRunStatus updates the run status
func (s *SQLiteRunEventStore) SetRunStatus(ctx context.Context, runID RunID, status RunStatus, waitingReason, lastError string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.db.ExecContext(ctx, `
		UPDATE runs SET status = ?, waiting_reason = ?, last_error = ?
		WHERE run_id = ?
	`, string(status), waitingReason, lastError, string(runID))
	return err
}

// ============================================================================
// Snapshot Management (Checkpoint Persistence)
// ============================================================================

// SaveSnapshot stores a checkpoint snapshot
func (s *SQLiteRunEventStore) SaveSnapshot(ctx context.Context, runID RunID, seq uint64, schemaVersion int, codec string, blob []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().Unix()
	size := len(blob)

	_, err := s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO snapshots (run_id, seq, created_at, schema_version, codec, payload_blob, size_bytes)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, string(runID), seq, now, schemaVersion, codec, blob, size)
	if err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}

	return nil
}

// LoadLatestSnapshot retrieves the most recent snapshot for a run
func (s *SQLiteRunEventStore) LoadLatestSnapshot(ctx context.Context, runID RunID) (seq uint64, schemaVersion int, codec string, blob []byte, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	err = s.db.QueryRowContext(ctx, `
		SELECT seq, schema_version, codec, payload_blob
		FROM snapshots
		WHERE run_id = ?
		ORDER BY seq DESC
		LIMIT 1
	`, string(runID)).Scan(&seq, &schemaVersion, &codec, &blob)

	if err == sql.ErrNoRows {
		return 0, 0, "", nil, nil // No snapshot exists
	}
	if err != nil {
		return 0, 0, "", nil, fmt.Errorf("load snapshot: %w", err)
	}

	return seq, schemaVersion, codec, blob, nil
}

// DeleteOldSnapshots removes snapshots older than the specified seq, keeping at least minKeep
func (s *SQLiteRunEventStore) DeleteOldSnapshots(ctx context.Context, runID RunID, beforeSeq uint64, minKeep int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Keep the most recent minKeep snapshots
	_, err := s.db.ExecContext(ctx, `
		DELETE FROM snapshots
		WHERE run_id = ? AND seq < ? AND id NOT IN (
			SELECT id FROM snapshots WHERE run_id = ? ORDER BY seq DESC LIMIT ?
		)
	`, string(runID), beforeSeq, string(runID), minKeep)
	return err
}

// ============================================================================
// Dedupe Key Support (Idempotent Replay)
// ============================================================================

// HasDedupeKey checks if a dedupe key already exists for a run
func (s *SQLiteRunEventStore) HasDedupeKey(ctx context.Context, runID RunID, dedupeKey string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var count int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM run_events
		WHERE run_id = ? AND dedupe_key = ?
	`, string(runID), dedupeKey).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// GetEventByDedupeKey retrieves an event by its dedupe key
func (s *SQLiteRunEventStore) GetEventByDedupeKey(ctx context.Context, runID RunID, dedupeKey string) (*RunEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.db.QueryContext(ctx, `
		SELECT run_id, seq, ts, type, payload_json, agent_id, correlation, conversation, metadata_json, dedupe_key
		FROM run_events
		WHERE run_id = ? AND dedupe_key = ?
	`, string(runID), dedupeKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events, err := s.scanEvents(rows)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, nil
	}
	return events[0], nil
}

// ============================================================================
// Secrets Vault (spec C.2) — run_secrets store methods
// ============================================================================
// These implement SecretStore (vault.go) against the run_secrets table. Each
// method is one atomic statement executed under the same mu discipline as
// Append. Plaintext is AES-256-GCM encrypted BEFORE it reaches SQLite and is
// never logged; the vault never touches run_events, so it bypasses Append's
// redaction by construction and never appears as an event row.

// SetWrapKey enables (or, with nil/empty material, disables) the run_secrets
// vault with the given wrapping-key material. Any length is accepted: the
// AES-256 key and the wrap_key_id are derived by VaultCrypto under separate
// domains (spec C.2.3, vault.go). The material itself is never stored.
func (s *SQLiteRunEventStore) SetWrapKey(material []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.vault = NewVaultCrypto(material)
	return nil
}

// SaveSecret encrypts plaintext under the store's wrap key and stores it for
// runID under keyName (spec C.2.2). Rows are one-per-(run,key); saving again
// replaces the row (reviving a revoked row with fresh ciphertext — an explicit
// re-store, not a resume). Fails with ErrVaultDisabled when no wrap key is
// configured.
func (s *SQLiteRunEventStore) SaveSecret(ctx context.Context, runID RunID, keyName, plaintext string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.vault == nil {
		return ErrVaultDisabled
	}
	ct, err := s.vault.Seal(plaintext)
	if err != nil {
		return fmt.Errorf("save secret %s: %w", keyName, err)
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO run_secrets (run_id, key_name, ciphertext, wrap_key_id, created_at, revoked_at)
		VALUES (?, ?, ?, ?, ?, NULL)
		ON CONFLICT(run_id, key_name) DO UPDATE SET
			ciphertext = excluded.ciphertext,
			wrap_key_id = excluded.wrap_key_id,
			created_at = excluded.created_at,
			revoked_at = NULL
	`, string(runID), keyName, ct, s.vault.KeyID(), time.Now().UnixMilli())
	if err != nil {
		return fmt.Errorf("save secret %s: %w", keyName, err)
	}
	return nil
}

// LoadSecrets decrypts and returns every LIVE secret for runID (spec C.2.2);
// revoked rows are omitted — probe SecretState to tell "revoked" from "absent".
// A row encrypted under a different wrap key is a hard error: the vault is
// unreadable until the right key is mounted or the row is re-encrypted.
func (s *SQLiteRunEventStore) LoadSecrets(ctx context.Context, runID RunID) (map[string]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.db.QueryContext(ctx, `
		SELECT key_name, ciphertext, wrap_key_id FROM run_secrets
		WHERE run_id = ? AND revoked_at IS NULL
	`, string(runID))
	if err != nil {
		return nil, fmt.Errorf("load secrets: %w", err)
	}
	defer rows.Close()

	out := make(map[string]string)
	for rows.Next() {
		var keyName, wrapID string
		var ct []byte
		if err := rows.Scan(&keyName, &ct, &wrapID); err != nil {
			return nil, fmt.Errorf("load secrets: %w", err)
		}
		if s.vault == nil {
			return nil, fmt.Errorf("load secret %s: %w (row encrypted under wrap key %s)", keyName, ErrVaultDisabled, wrapID)
		}
		if wrapID != s.vault.KeyID() {
			return nil, fmt.Errorf("load secret %s: encrypted under wrap key %s, current is %s (mount the right key or rotate)", keyName, wrapID, s.vault.KeyID())
		}
		pt, err := s.vault.Open(ct)
		if err != nil {
			return nil, fmt.Errorf("load secret %s: %w", keyName, err)
		}
		out[keyName] = pt
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load secrets: %w", err)
	}
	return out, nil
}

// RevokeSecret idempotently marks the (run, key) row revoked (spec C.2.6).
// The row is kept for audit; a revoked row is never returned by LoadSecrets
// and a resume refuses it. No row = no-op success.
func (s *SQLiteRunEventStore) RevokeSecret(ctx context.Context, runID RunID, keyName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.db.ExecContext(ctx, `
		UPDATE run_secrets SET revoked_at = ?
		WHERE run_id = ? AND key_name = ? AND revoked_at IS NULL
	`, time.Now().UnixMilli(), string(runID), keyName)
	if err != nil {
		return fmt.Errorf("revoke secret %s: %w", keyName, err)
	}
	return nil
}

// SecretState classifies the stored row for one (run, key): SecretAbsent when
// the run was never started with that secret, SecretLive while the row is
// usable, SecretRevoked once RevokeSecret ran. The resume path uses this to
// inject a live key and to refuse (not retry) a revoked one.
func (s *SQLiteRunEventStore) SecretState(ctx context.Context, runID RunID, keyName string) (SecretState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var revoked sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT revoked_at FROM run_secrets WHERE run_id = ? AND key_name = ?
	`, string(runID), keyName).Scan(&revoked)
	if err == sql.ErrNoRows {
		return SecretAbsent, nil
	}
	if err != nil {
		return SecretAbsent, fmt.Errorf("secret state %s: %w", keyName, err)
	}
	if revoked.Valid {
		return SecretRevoked, nil
	}
	return SecretLive, nil
}

// ============================================================================
// Factory Functions
// ============================================================================

// NewSQLiteRunEventStoreDefault creates a store with default config
func NewSQLiteRunEventStoreDefault(dbPath string) (*SQLiteRunEventStore, error) {
	return NewSQLiteRunEventStore(DefaultSQLiteStoreConfig(dbPath))
}

// MustNewSQLiteRunEventStore panics on error (for tests)
func MustNewSQLiteRunEventStore(dbPath string) *SQLiteRunEventStore {
	store, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		panic(err)
	}
	return store
}
