package core

// Secrets vault acceptance (gap-close spec C.4/C.5): AES-256-GCM round trip,
// the vault never emits an event row, plaintext never reaches the DB file or
// any storage home, revocation refuses, and a legacy DB gains run_secrets.

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testWrapMaterial is the vault test wrap key: any length is accepted, the
// AES-256 key and wrap_key_id derive from it (vault.go).
var testWrapMaterial = []byte("agentd-vault-test-wrap-key-material-0001")

// rowCiphertext reads the stored nonce||ct for one (run, key) directly from
// the table (raw bytes, never decrypted here).
func rowCiphertext(t *testing.T, store *SQLiteRunEventStore, run RunID, keyName string) []byte {
	t.Helper()
	var ct []byte
	err := store.db.QueryRow(`SELECT ciphertext FROM run_secrets WHERE run_id = ? AND key_name = ?`,
		string(run), keyName).Scan(&ct)
	if err != nil {
		t.Fatalf("read ciphertext: %v", err)
	}
	return ct
}

func TestVaultAESGCMRoundTripAndNonceUniqueness(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "vault.db")
	store := MustNewSQLiteRunEventStore(dbPath)
	defer store.Close()
	if err := store.SetWrapKey(testWrapMaterial); err != nil {
		t.Fatal(err)
	}

	run := RunID("vault-1")
	secret := "sk-vault-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, secret); err != nil {
		t.Fatalf("SaveSecret: %v", err)
	}
	if err := store.SaveSecret(context.Background(), run, "tool_bridge.token", "tb-token-12345"); err != nil {
		t.Fatalf("SaveSecret: %v", err)
	}

	// Round trip: LoadSecrets decrypts both live keys.
	got, err := store.LoadSecrets(context.Background(), run)
	if err != nil {
		t.Fatalf("LoadSecrets: %v", err)
	}
	if got[VaultKeyLLMAPIKey] != secret || got["tool_bridge.token"] != "tb-token-12345" {
		t.Errorf("round trip mismatch: %v", got)
	}

	// Fresh nonce per save: two saves of the same plaintext differ on disk.
	first := rowCiphertext(t, store, run, VaultKeyLLMAPIKey)
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, secret); err != nil {
		t.Fatalf("SaveSecret again: %v", err)
	}
	second := rowCiphertext(t, store, run, VaultKeyLLMAPIKey)
	if bytes.Equal(first, second) {
		t.Error("two saves of the same plaintext produced identical ciphertext (nonce reuse)")
	}
	if bytes.Contains(first, []byte(secret)) || bytes.Contains(second, []byte(secret)) {
		t.Error("ciphertext contains the plaintext")
	}

	// Durable across reopen: a resume on another process opens the same DB
	// with the same wrap key and reads the secret back.
	store.Close()
	storeB := MustNewSQLiteRunEventStore(dbPath)
	defer storeB.Close()
	if err := storeB.SetWrapKey(testWrapMaterial); err != nil {
		t.Fatal(err)
	}
	gotB, err := storeB.LoadSecrets(context.Background(), run)
	if err != nil {
		t.Fatalf("LoadSecrets after reopen: %v", err)
	}
	if gotB[VaultKeyLLMAPIKey] != secret {
		t.Errorf("secret lost across reopen: %v", gotB)
	}
}

func TestVaultSaveSecretNeverEmitsEventRow(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")
	store := MustNewSQLiteRunEventStore(db)
	store.SetWrapKey(testWrapMaterial)

	run := RunID("vault-events")
	secret := "sk-vault-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, secret); err != nil {
		t.Fatal(err)
	}

	// The vault is not an event row and does not advance the journal.
	evs, err := store.Query(run, 0, 10)
	if err != nil || len(evs) != 0 {
		t.Fatalf("vault save emitted %d events (err %v); want 0", len(evs), err)
	}
	if seq, err := store.GetLastSeqNum(run); err != nil || seq != 0 {
		t.Fatalf("vault save advanced seq to %d (err %v); want 0", seq, err)
	}
	if _, err := store.GetRunStatus(run); err == nil {
		t.Fatal("vault save created a runs row")
	}

	// Raw DB bytes contain no plaintext (journal AND vault pages).
	store.Close()
	for _, f := range []string{db, db + "-wal", db + "-shm"} {
		if b, err := os.ReadFile(f); err == nil && strings.Contains(string(b), secret) {
			t.Errorf("secret %q found in %s", secret, f)
		}
	}
}

func TestVaultPlantNeverReachesAnyStorageHome(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")
	store := MustNewSQLiteRunEventStore(db)
	defer store.Close()
	store.SetWrapKey(testWrapMaterial)

	run := RunID("vault-plant")
	secret := "sk-vault-dddddddddddddddddddddddddddddddddddd"

	// Home 1: event rows (Append redacts); Home 2: snapshots (MarshalSnapshot
	// redacts); Home 3: the vault (encrypted before insert).
	if err := store.Append(&RunEvent{RunID: run, Type: RunEventToolCallCompleted,
		Payload: &RunEventPayload{ToolName: "bash", Output: "found " + secret + " in output"}}); err != nil {
		t.Fatal(err)
	}
	snap := NewSnapshotBuilder(run, 1).
		SetAgentLoop(1, []ChatMessage{{Role: "tool", Content: "key " + secret + " in tool output"}}, ModeAuto).
		Build()
	blob, _, err := MarshalSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveSnapshot(context.Background(), run, 1, SnapshotSchemaVersion, SnapshotCodec, blob); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, secret); err != nil {
		t.Fatal(err)
	}

	// Raw file bytes (the C.4.2 scan) must be clean across the whole file.
	store.Close()
	for _, f := range []string{db, db + "-wal", db + "-shm"} {
		if b, err := os.ReadFile(f); err == nil && strings.Contains(string(b), secret) {
			t.Errorf("secret %q survived in %s", secret, f)
		}
	}

	// Spot-check each storage home directly.
	store2 := MustNewSQLiteRunEventStore(db)
	defer store2.Close()
	store2.SetWrapKey(testWrapMaterial)

	var payloadJSON string
	if err := store2.db.QueryRow(`SELECT payload_json FROM run_events WHERE run_id = ? LIMIT 1`, string(run)).Scan(&payloadJSON); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payloadJSON, secret) {
		t.Error("secret survived in run_events.payload_json")
	}
	if !strings.Contains(payloadJSON, "[REDACTED]") {
		t.Error("event redaction marker missing")
	}

	var snapBlob []byte
	if err := store2.db.QueryRow(`SELECT payload_blob FROM snapshots WHERE run_id = ? LIMIT 1`, string(run)).Scan(&snapBlob); err != nil {
		t.Fatal(err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(snapBlob))
	if err != nil {
		t.Fatal(err)
	}
	snapRaw, err := io.ReadAll(zr)
	zr.Close()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(snapRaw, []byte(secret)) {
		t.Error("secret survived in snapshots.payload_blob")
	}
	if !bytes.Contains(snapRaw, []byte("[REDACTED]")) {
		t.Error("snapshot redaction marker missing")
	}

	ct := rowCiphertext(t, store2, run, VaultKeyLLMAPIKey)
	if bytes.Contains(ct, []byte(secret)) {
		t.Error("secret survived in run_secrets.ciphertext")
	}
}

func TestVaultDisabledWithoutWrapKey(t *testing.T) {
	store := MustNewSQLiteRunEventStore(filepath.Join(t.TempDir(), "v.db"))
	defer store.Close()
	// No SetWrapKey: SaveSecret must fail closed with a clear error — never
	// mint an ephemeral key that a resume could not recover (spec C.2.3).
	err := store.SaveSecret(context.Background(), RunID("r"), VaultKeyLLMAPIKey, "sk-vault-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
	if !errors.Is(err, ErrVaultDisabled) {
		t.Fatalf("want ErrVaultDisabled, got %v", err)
	}
	// Reads still answer (absent), so unkeyed resumes behave exactly as before.
	if st, err := store.SecretState(context.Background(), RunID("r"), VaultKeyLLMAPIKey); err != nil || st != SecretAbsent {
		t.Errorf("SecretState = %v, %v; want absent", st, err)
	}
	if got, err := store.LoadSecrets(context.Background(), RunID("r")); err != nil || len(got) != 0 {
		t.Errorf("LoadSecrets = %v, %v; want empty map", got, err)
	}
}

func TestVaultRevokeIsIdempotentAndRefusesLoads(t *testing.T) {
	store := MustNewSQLiteRunEventStore(filepath.Join(t.TempDir(), "v.db"))
	defer store.Close()
	store.SetWrapKey(testWrapMaterial)

	run := RunID("vault-revoke")
	secret := "sk-vault-ffffffffffffffffffffffffffffffffffffff"
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, secret); err != nil {
		t.Fatal(err)
	}
	if st, _ := store.SecretState(context.Background(), run, VaultKeyLLMAPIKey); st != SecretLive {
		t.Fatalf("fresh secret state = %v, want live", st)
	}

	// Revoking twice is fine (idempotent) and flips the row to revoked.
	for i := 0; i < 2; i++ {
		if err := store.RevokeSecret(context.Background(), run, VaultKeyLLMAPIKey); err != nil {
			t.Fatalf("revoke #%d: %v", i+1, err)
		}
	}
	if st, _ := store.SecretState(context.Background(), run, VaultKeyLLMAPIKey); st != SecretRevoked {
		t.Fatalf("revoked secret state = %v, want revoked", st)
	}
	// A revoked row is never returned by LoadSecrets.
	if got, err := store.LoadSecrets(context.Background(), run); err != nil || len(got) != 0 {
		t.Errorf("LoadSecrets after revoke = %v, %v; want empty", got, err)
	}

	// Re-saving is an explicit re-store (a fresh attempt), not a resume: the
	// row revives with fresh ciphertext and a new nonce.
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, secret); err != nil {
		t.Fatal(err)
	}
	if st, _ := store.SecretState(context.Background(), run, VaultKeyLLMAPIKey); st != SecretLive {
		t.Fatalf("re-stored secret state = %v, want live", st)
	}
	if got, err := store.LoadSecrets(context.Background(), run); err != nil || got[VaultKeyLLMAPIKey] != secret {
		t.Errorf("re-stored secret lost: %v, %v", got, err)
	}
}

func TestVaultMigrationAddsRunSecrets(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "legacy.db")

	// A database created before the vault existed (the v0 schema: run_events
	// and runs only, no snapshots columns beyond v0, no run_secrets).
	legacy, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	_, err = legacy.Exec(`
		CREATE TABLE run_events (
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
		CREATE TABLE runs (
			run_id     TEXT PRIMARY KEY,
			started_at INTEGER NOT NULL,
			ended_at   INTEGER,
			status     TEXT NOT NULL DEFAULT 'running',
			last_seq   INTEGER NOT NULL DEFAULT 0
		);
	`)
	if err != nil {
		t.Fatal(err)
	}
	legacy.Close()

	// Opening the legacy DB migrates it (createSchema + migrateSchema).
	store := MustNewSQLiteRunEventStore(db)
	defer store.Close()
	store.SetWrapKey(testWrapMaterial)

	rows, err := store.db.Query(`PRAGMA table_info(run_secrets)`)
	if err != nil {
		t.Fatalf("run_secrets missing after migration: %v", err)
	}
	cols := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		cols[name] = true
	}
	rows.Close()
	for _, want := range []string{"run_id", "key_name", "ciphertext", "wrap_key_id", "created_at", "revoked_at"} {
		if !cols[want] {
			t.Errorf("migrated run_secrets lacks column %q", want)
		}
	}

	// STRICT typing is live: a TEXT value cannot land in the BLOB column.
	if _, err := store.db.Exec(`INSERT INTO run_secrets (run_id, key_name, ciphertext, wrap_key_id, created_at) VALUES ('x', 'y', 'text-not-blob', 'k', 1)`); err == nil {
		t.Error("STRICT not enforced on run_secrets (TEXT stored in BLOB column)")
	}

	// And the vault works on the migrated DB.
	run := RunID("migrated-run")
	if err := store.SaveSecret(context.Background(), run, VaultKeyLLMAPIKey, "sk-vault-migrated-aaaaaaaaaaaaaaaaaaaaaaaaaaaa"); err != nil {
		t.Fatalf("SaveSecret on migrated db: %v", err)
	}
	if got, err := store.LoadSecrets(context.Background(), run); err != nil || got[VaultKeyLLMAPIKey] == "" {
		t.Errorf("LoadSecrets on migrated db: %v, %v", got, err)
	}
}

func TestVaultSnapshotRedactsSecret(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")
	store := MustNewSQLiteRunEventStore(db)
	defer store.Close()

	secret := "sk-vault-snapshot-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	snap := NewSnapshotBuilder(RunID("snap-1"), 3).
		SetAgentLoop(3, []ChatMessage{{Role: "tool", Content: "key " + secret + " in tool output"}}, ModeAuto).
		Build()
	blob, size, err := MarshalSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	if size == 0 {
		t.Fatal("empty snapshot blob")
	}

	// marshal → redact → gzip → gunzip: the secret is gone and the JSON still
	// parses back into the snapshot (redaction is JSON-safe).
	zr, err := gzip.NewReader(bytes.NewReader(blob))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(zr)
	zr.Close()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(secret)) {
		t.Error("secret survived marshal→redact→gzip→gunzip")
	}
	if !bytes.Contains(raw, []byte("[REDACTED]")) {
		t.Error("snapshot bytes carry no redaction marker")
	}
	back, err := UnmarshalSnapshot(blob)
	if err != nil {
		t.Fatalf("redacted snapshot no longer parses: %v", err)
	}
	if len(back.AgentLoop.Messages) != 1 || back.AgentLoop.Step != 3 {
		t.Errorf("snapshot structure changed by redaction: %+v", back.AgentLoop)
	}

	// The stored payload_blob in the DB carries no plaintext either.
	if err := store.SaveSnapshot(context.Background(), RunID("snap-1"), 3, SnapshotSchemaVersion, SnapshotCodec, blob); err != nil {
		t.Fatal(err)
	}
	store.Close()
	if b, err := os.ReadFile(db); err == nil && strings.Contains(string(b), secret) {
		t.Error("secret survived in the db file via snapshots.payload_blob")
	}
}

// TestVaultWrapKeyIDLeaksNoKeyMaterial pins the domain separation between the
// AES key and the wrap_key_id (vault.go). wrap_key_id is stored in plaintext
// in every run_secrets row, so if it were derived from the same digest as the
// key — as `hex(sha256(material)[:8])` is — every row would publish the first
// eight bytes of the key that encrypts it. This fails the moment the two
// derivations are collapsed back into one digest.
func TestVaultWrapKeyIDLeaksNoKeyMaterial(t *testing.T) {
	c := NewVaultCrypto(testWrapMaterial)
	if c == nil {
		t.Fatal("vault disabled for non-empty material")
	}
	keyHex := hex.EncodeToString(c.aesKey)
	if strings.HasPrefix(keyHex, c.KeyID()) {
		t.Fatalf("wrap_key_id %s is a prefix of the AES key %s: the plaintext id column leaks key material", c.KeyID(), keyHex)
	}
	if strings.Contains(keyHex, c.KeyID()) {
		t.Fatalf("wrap_key_id %s appears inside the AES key %s", c.KeyID(), keyHex)
	}

	// Still deterministic and still distinguishing: the same material must
	// produce the same id (rotation detection depends on it), a different
	// material a different one.
	if same := NewVaultCrypto(testWrapMaterial); same.KeyID() != c.KeyID() {
		t.Fatalf("wrap_key_id not deterministic: %s vs %s", same.KeyID(), c.KeyID())
	}
	if other := NewVaultCrypto([]byte("a-different-deployment-key")); other.KeyID() == c.KeyID() {
		t.Fatal("two different wrap keys share a wrap_key_id: a foreign row would decrypt-fail instead of refusing loudly")
	}

	// A disabled vault names no key and refuses both directions.
	if off := NewVaultCrypto(nil); off.KeyID() != "" {
		t.Fatalf("disabled vault reports key id %q", off.KeyID())
	}
	if _, err := NewVaultCrypto(nil).Seal("x"); !errors.Is(err, ErrVaultDisabled) {
		t.Fatalf("disabled Seal error = %v, want ErrVaultDisabled", err)
	}
	if _, err := NewVaultCrypto(nil).Open([]byte("xxxxxxxxxxxxxxxx")); !errors.Is(err, ErrVaultDisabled) {
		t.Fatalf("disabled Open error = %v, want ErrVaultDisabled", err)
	}
}
