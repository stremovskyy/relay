package security

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
)

// Ed25519 keeps other services' signing keys out of receivers. The caller owns
// key distribution and rotation; existing public keys must remain trusted long
// enough to drain old messages. Private keys never go into the workflow state.
type Ed25519 struct {
	service string
	keyID   string
	private ed25519.PrivateKey
	trusted map[string]map[string]ed25519.PublicKey
}

// NewEd25519 copies the local signing key and public keys indexed by service and key ID.
func NewEd25519(
	service, keyID string,
	private ed25519.PrivateKey,
	trusted map[string]map[string]ed25519.PublicKey,
) (*Ed25519, error) {
	if service == "" || keyID == "" || len(private) != ed25519.PrivateKeySize {
		return nil, errors.New("relay/security: invalid Ed25519 signing identity")
	}

	if !private.Equal(ed25519.NewKeyFromSeed(private.Seed())) {
		return nil, errors.New("relay/security: inconsistent Ed25519 private key")
	}

	public := private.Public().(ed25519.PublicKey)

	if expected, ok := trusted[service][keyID]; ok && !public.Equal(expected) {
		return nil, errors.New("relay/security: signing key does not match trusted public key")
	}

	a := &Ed25519{
		service: service,
		keyID:   keyID,
		private: append(ed25519.PrivateKey(nil), private...),
		trusted: map[string]map[string]ed25519.PublicKey{},
	}

	for s, ring := range trusted {
		a.trusted[s] = map[string]ed25519.PublicKey{}

		for id, pub := range ring {
			if len(pub) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("relay/security: invalid public key for %s", s)
			}

			a.trusted[s][id] = append(ed25519.PublicKey(nil), pub...)
		}
	}

	if a.trusted[service] == nil {
		a.trusted[service] = map[string]ed25519.PublicKey{}
	}

	a.trusted[service][keyID] = public

	return a, nil
}

func (a *Ed25519) Sign(source string, body []byte) (Seal, error) {
	if source != a.service {
		return Seal{}, errors.New("relay/security: cannot sign for another service")
	}

	return Seal{Algorithm: "ed25519", KeyID: a.keyID, Signature: hex.EncodeToString(ed25519.Sign(a.private, body))}, nil
}

func (a *Ed25519) Verify(source string, body []byte, seal Seal) error {
	if seal.Algorithm != "ed25519" {
		return errors.New("relay/security: algorithm mismatch")
	}

	pub := a.trusted[source][seal.KeyID]
	sig, err := hex.DecodeString(seal.Signature)

	if len(pub) != ed25519.PublicKeySize || err != nil || !ed25519.Verify(pub, body, sig) {
		return errors.New("relay/security: invalid signature")
	}

	return nil
}

var _ Authenticator = (*Ed25519)(nil)
