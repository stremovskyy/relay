package security

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
)

func TestEd25519IdentityTamperingAndRotation(t *testing.T) {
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
