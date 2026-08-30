package security

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
)

func TestEd25519IdentityAndTampering(t *testing.T) {
	apub, apriv, _ := ed25519.GenerateKey(rand.Reader)
	bpub, bpriv, _ := ed25519.GenerateKey(rand.Reader)
	trust := map[string]map[string]ed25519.PublicKey{"a": {"v1": apub}, "b": {"v1": bpub}}
	a, err := NewEd25519("a", "v1", apriv, trust)
	if err != nil {
		t.Fatal(err)
	}

	b, err := NewEd25519("b", "v1", bpriv, trust)
	if err != nil {
		t.Fatal(err)
	}

	seal, err := a.Sign("a", []byte("original"))
	if err != nil {
		t.Fatal(err)
	}

	if err = b.Verify("a", []byte("original"), seal); err != nil {
		t.Fatal(err)
	}

	if b.Verify("a", []byte("tampered"), seal) == nil {
		t.Fatal("accepted tampering")
	}

	if b.Verify("b", []byte("original"), seal) == nil {
		t.Fatal("accepted identity spoof")
	}

	if _, err = b.Sign("a", []byte("original")); err == nil {
		t.Fatal("allowed impersonation")
	}

	seal.Algorithm = "hmac-sha256"

	if b.Verify("a", []byte("original"), seal) == nil {
		t.Fatal("accepted algorithm swap")
	}
}

func TestHMACRejectsShortKeys(t *testing.T) {
	if _, err := NewHMAC("a", "v1", []byte("short"), nil); err == nil {
		t.Fatal("accepted weak key")
	}
}

func TestRejectConflictingSigningKeys(t *testing.T) {
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	other, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := NewEd25519("worker", "v1", private, map[string]map[string]ed25519.PublicKey{
		"worker": {"v1": other},
	}); err == nil {
		t.Error("accepted a different public key under the active key ID")
	}

	// A private key includes its public half. Length alone cannot validate the pair.
	private[0] ^= 1

	if _, err := NewEd25519("worker", "v1", private, nil); err == nil {
		t.Error("accepted an inconsistent Ed25519 key pair")
	}

	if _, err := NewHMAC("worker", "v1", bytes.Repeat([]byte{1}, 32), map[string]map[string][]byte{
		"worker": {"v1": bytes.Repeat([]byte{2}, 32)},
	}); err == nil {
		t.Error("accepted a different secret under the active key ID")
	}
}

func TestEd25519KeyRotation(t *testing.T) {
	oldPublic, oldKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	newPublic, newKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	before, err := NewEd25519("worker", "old", oldKey, nil)
	if err != nil {
		t.Fatal(err)
	}

	ring := map[string]map[string]ed25519.PublicKey{"worker": {"old": oldPublic, "new": newPublic}}
	overlap, err := NewEd25519("worker", "new", newKey, ring)
	if err != nil {
		t.Fatal(err)
	}

	delete(ring["worker"], "old")
	rotated, err := NewEd25519("worker", "new", newKey, ring)
	if err != nil {
		t.Fatal(err)
	}

	body := []byte("pending")
	oldSeal, err := before.Sign("worker", body)
	if err != nil {
		t.Fatal(err)
	}

	newSeal, err := overlap.Sign("worker", body)
	if err != nil {
		t.Fatal(err)
	}

	if overlap.Verify("worker", body, oldSeal) != nil || rotated.Verify("worker", body, newSeal) != nil {
		t.Fatal("failed to verify a trusted message during rotation")
	}

	if rotated.Verify("worker", body, oldSeal) == nil {
		t.Fatal("retired key is still trusted")
	}
}
