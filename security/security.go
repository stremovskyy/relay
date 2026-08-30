// Package security authenticates Relay's internal protocol. Signing does not
// encrypt payloads; use TLS and encrypted storage for confidentiality.
package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// Seal identifies the algorithm and key used to sign a protocol message.
type Seal struct {
	Algorithm string `json:"algorithm"`
	KeyID     string `json:"key_id"`
	Signature string `json:"signature"`
}

// Authenticator signs outgoing messages and verifies the claimed source of incoming messages.
type Authenticator interface {
	Sign(source string, body []byte) (Seal, error)
	Verify(source string, body []byte, seal Seal) error
}

// HMAC uses an independent signing key per service. Receivers accept a keyring
// to permit overlap during key rotation. Verification grants identity, not
// authorization; the runtime separately checks each protocol message's role.
// HMAC verification keys also permit forgery by any holder. Use Ed25519 when
// service identities must be isolated from one another.
type HMAC struct {
	service string
	keyID   string
	signing []byte
	trusted map[string]map[string][]byte
}

// NewHMAC copies the signing secret and trusted secrets indexed by service and key ID.
// Each key needs at least 32 bytes. Anyone holding a verification secret can also sign.
func NewHMAC(service, keyID string, signing []byte, trusted map[string]map[string][]byte) (*HMAC, error) {
	if service == "" || keyID == "" || len(signing) < 32 {
		return nil, errors.New("relay/security: signing keys must have at least 32 bytes")
	}

	if expected, ok := trusted[service][keyID]; ok && !hmac.Equal(signing, expected) {
		return nil, errors.New("relay/security: signing secret does not match trusted secret")
	}

	h := &HMAC{
		service: service,
		keyID:   keyID,
		signing: append([]byte(nil), signing...),
		trusted: make(map[string]map[string][]byte),
	}

	for s, ring := range trusted {
		h.trusted[s] = make(map[string][]byte)

		for k, v := range ring {
			if len(v) < 32 {
				return nil, fmt.Errorf("relay/security: short key for %s", s)
			}

			h.trusted[s][k] = append([]byte(nil), v...)
		}
	}

	if h.trusted[service] == nil {
		h.trusted[service] = make(map[string][]byte)
	}

	h.trusted[service][keyID] = h.signing

	return h, nil
}

func (h *HMAC) Sign(source string, body []byte) (Seal, error) {
	if source != h.service {
		return Seal{}, errors.New("relay/security: cannot impersonate another service")
	}

	mac := hmac.New(sha256.New, h.signing)
	_, _ = mac.Write(body)

	return Seal{KeyID: h.keyID, Algorithm: "hmac-sha256", Signature: hex.EncodeToString(mac.Sum(nil))}, nil
}

func (h *HMAC) Verify(source string, body []byte, s Seal) error {
	if s.Algorithm != "hmac-sha256" {
		return errors.New("relay/security: algorithm mismatch")
	}

	key := h.trusted[source][s.KeyID]

	if len(key) == 0 {
		return errors.New("relay/security: unknown signer")
	}

	got, err := hex.DecodeString(s.Signature)
	if err != nil {
		return errors.New("relay/security: invalid MAC")
	}

	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(body)

	if !hmac.Equal(got, mac.Sum(nil)) {
		return errors.New("relay/security: invalid MAC")
	}

	return nil
}

var _ Authenticator = (*HMAC)(nil)
