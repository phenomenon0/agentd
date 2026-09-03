// ============================================================================
// Secrets Vault (gap-close spec C.2) — run_secrets crypto + surface
// ============================================================================
// Per-run secrets live in their own SQLite table (run_secrets), NOT in the
// event journal: Append is the redaction choke point and would scrub nothing
// here anyway — a secret that reached run_events.payload_json would also reach
// the SSE tail. The vault encrypts before insert with AES-256-GCM under a
// deployment wrapping key (stdlib crypto/aes + crypto/cipher only — agentd
// go.mod has no golang.org/x/crypto), stores nonce||ciphertext, and never logs
// plaintext.
//
// The SQLiteRunEventStore methods implementing this surface live in
// runlog_sqlite.go; this file holds the shared crypto, the wrap-key
// derivation, and the SecretStore interface so a ledger-backed store (fabric)
// can implement the same surface against its own coordinator table without
// inheriting anything SQLite-specific (the RunStore rule, runlog.go).

package core

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// VaultKeyLLMAPIKey is the run_secrets key_name under which the HTTP start
// path stores the LLM api key (spec C.2.4). It is the only key_name agentd
// itself writes in v0; the vault is generic so later callers ("tool_bridge.token", …)
// reuse it unchanged. RunConfig stays key-free (runlog.go:166 invariant); the
// vault row is the durable marker that a run is keyed.
const VaultKeyLLMAPIKey = "llm.api_key"

// ErrVaultDisabled is returned by SaveSecret when the store has no wrapping
// key configured. agentd must never mint an ephemeral key: a key that cannot
// be recovered would let a keyed run start but never resume (spec C.2.3).
var ErrVaultDisabled = errors.New("secrets vault disabled: no wrap key configured (set AGENTD_WRAP_KEY, AGENTD_WRAP_KEY_FILE, or --wrap-key-file)")

// SecretState classifies the stored row for one (run, key).
type SecretState int

const (
	// SecretAbsent: no row — the run was not started with that secret
	// (local backends resume key-less exactly as before the vault).
	SecretAbsent SecretState = iota
	// SecretLive: a live (non-revoked) row exists.
	SecretLive
	// SecretRevoked: the row exists but was revoked; a new attempt must
	// refuse with a clear error, never retry auth key-less (spec C.2.6).
	SecretRevoked
)

func (s SecretState) String() string {
	switch s {
	case SecretLive:
		return "live"
	case SecretRevoked:
		return "revoked"
	default:
		return "absent"
	}
}

// SecretStore is the vault surface a run runtime needs. Kept as a separate,
// small interface (not part of RunStore) so a SQLite-less / ledger-backed
// store can implement it against its own run_secrets table; nothing in the
// runtime may reach for the SQLite-only methods.
type SecretStore interface {
	// SaveSecret encrypts plaintext under the deployment wrap key and stores
	// it for runID under keyName. One row per (run, key); saving again
	// replaces the row. Fails with ErrVaultDisabled when no wrap key is set.
	SaveSecret(ctx context.Context, runID RunID, keyName, plaintext string) error
	// LoadSecrets decrypts and returns every LIVE secret for runID. Revoked
	// rows are omitted; probe SecretState to distinguish "revoked" from
	// "absent". A row encrypted under a different wrap key is a hard error.
	LoadSecrets(ctx context.Context, runID RunID) (map[string]string, error)
	// RevokeSecret idempotently marks the row revoked; the row is kept for
	// audit and never returned by LoadSecrets again. No row = no-op success.
	RevokeSecret(ctx context.Context, runID RunID, keyName string) error
	// SecretState classifies the stored row for one (run, key).
	SecretState(ctx context.Context, runID RunID, keyName string) (SecretState, error)
}

// ---- wrapping key (spec C.2.3) ---------------------------------------------
//
// v0 = one key per deployment. fabricd holds it in ledger mode; agentd
// standalone reads it from AGENTD_WRAP_KEY (inline material) or a mounted key
// file (AGENTD_WRAP_KEY_FILE / --wrap-key-file) — the same path AGENTD_TOKEN
// already enters (cmd/agentd/main.go). The key must be reachable from any node
// that may resume a run: a per-node key would break "killed on A resumes on B".
//
// Any-length material is accepted; SHA-256 normalizes it into the AES-256
// key. Neither the material nor the derived key is ever stored or logged, and
// wrap_key_id is hashed under its own domain tag: that column sits in
// plaintext beside the ciphertext, so deriving it from the key's own digest
// would publish the first eight bytes of the key it names.

// VaultCrypto is the one implementation of the run_secrets format, shared by
// every vault home: agentd's SQLite store and any host that embeds the
// runtime (fabric's ledger vault reaches it through the facade). The two
// homes must decrypt each other's rows — where a run's secrets live is a
// placement choice, not a format choice — so the format lives here once
// instead of being copied and kept byte-identical by hand.
type VaultCrypto struct {
	aesKey []byte // 32-byte AES-256 key, SHA-256(material)
	keyID  string // wrap_key_id stored per row
}

// vaultKeyIDDomain separates the wrap_key_id digest from the key digest.
const vaultKeyIDDomain = "agentd/run_secrets/wrap_key_id\x00"

// NewVaultCrypto binds the vault format to wrapping-key material of any
// length. Empty material returns nil — a disabled vault, where Seal fails
// closed rather than minting an ephemeral key that no other node could
// recover (spec C.2.3).
func NewVaultCrypto(material []byte) *VaultCrypto {
	if len(material) == 0 {
		return nil
	}
	aesKey := sha256.Sum256(material)
	id := sha256.New()
	id.Write([]byte(vaultKeyIDDomain))
	id.Write(material)
	return &VaultCrypto{aesKey: aesKey[:], keyID: hex.EncodeToString(id.Sum(nil)[:8])}
}

// KeyID is the wrap_key_id stored per row, so an offline re-encryption under
// a rotated key can tell which rows still need it, and a load can refuse
// loudly when the mounted key is not the one that encrypted a row. The zero
// value of a disabled (nil) vault is "".
func (c *VaultCrypto) KeyID() string {
	if c == nil {
		return ""
	}
	return c.keyID
}

// secretNonceSize is the AES-GCM nonce length. Every Seal draws a fresh
// random nonce and stores it ahead of the ciphertext (layout: nonce||ct), so
// identical plaintexts never share bytes on disk.
const secretNonceSize = 12

// Seal encrypts plaintext and returns the stored layout, nonce||ciphertext.
func (c *VaultCrypto) Seal(plaintext string) ([]byte, error) {
	if c == nil {
		return nil, ErrVaultDisabled
	}
	gcm, err := c.gcm()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, secretNonceSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("nonce: %w", err)
	}
	// Seal appends the ciphertext after nonce[:0]: stored layout is nonce||ct.
	return gcm.Seal(nonce, nonce, []byte(plaintext), nil), nil
}

// Open decrypts a nonce||ciphertext blob produced by Seal.
func (c *VaultCrypto) Open(blob []byte) (string, error) {
	if c == nil {
		return "", ErrVaultDisabled
	}
	if len(blob) < secretNonceSize {
		return "", errors.New("ciphertext too short")
	}
	gcm, err := c.gcm()
	if err != nil {
		return "", err
	}
	pt, err := gcm.Open(nil, blob[:secretNonceSize], blob[secretNonceSize:], nil)
	if err != nil {
		return "", fmt.Errorf("decrypt failed (wrong wrap key or corrupted row): %w", err)
	}
	return string(pt), nil
}

func (c *VaultCrypto) gcm() (cipher.AEAD, error) {
	block, err := aes.NewCipher(c.aesKey)
	if err != nil {
		return nil, fmt.Errorf("aes: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("gcm: %w", err)
	}
	return gcm, nil
}
