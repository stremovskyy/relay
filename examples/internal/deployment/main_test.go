package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestAuthenticate(t *testing.T) {
	token := rand.Text() + rand.Text()
	bearer := "Bearer " + token
	handler := authenticate(token, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	for _, tc := range []struct {
		name    string
		headers []string
		want    int
	}{
		{"missing", nil, http.StatusUnauthorized},
		{"wrong", []string{"Bearer wrong"}, http.StatusUnauthorized},
		{"ambiguous", []string{bearer, bearer}, http.StatusUnauthorized},
		{"valid", []string{bearer}, http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/ready", nil)

			for _, value := range tc.headers {
				req.Header.Add("Authorization", value)
			}

			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)

			if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("status = %d, cache control = %q", w.Code, w.Header().Get("Cache-Control"))
			}
		})
	}
}

func TestLoadAuthChecksPaymentKeyring(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("RELAY_KEY_FILE", filepath.Join(dir, "banker.key"))
	t.Setenv("RELAY_TRUSTED_FILE", filepath.Join(dir, "trusted.json"))
	t.Setenv("RELAY_KEY_ID", "current")
	ring := map[string]map[string]ed25519.PublicKey{}

	for _, name := range []string{"banker", "receipts", "notifier"} {
		pub, secret, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}

		ring[name] = map[string]ed25519.PublicKey{"current": pub}

		if name == "banker" {
			encoded := base64.StdEncoding.EncodeToString(secret)

			if err := os.WriteFile(os.Getenv("RELAY_KEY_FILE"), []byte(encoded), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}

	writeRing := func() {
		t.Helper()
		data, err := json.Marshal(ring)
		if err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(os.Getenv("RELAY_TRUSTED_FILE"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	writeRing()
	auth, err := loadAuth("banker")
	if err != nil {
		t.Fatal(err)
	}

	seal, err := auth.Sign("banker", []byte("test"))

	if err != nil || seal.KeyID != "current" {
		t.Fatalf("signing key ID = %q, err = %v", seal.KeyID, err)
	}

	t.Setenv("RELAY_KEY_ID", "unknown")

	if _, err := loadAuth("banker"); err == nil {
		t.Fatal("accepted unknown local signing key")
	}

	t.Setenv("RELAY_KEY_ID", "current")
	delete(ring, "receipts")
	writeRing()

	if _, err := loadAuth("banker"); err == nil {
		t.Fatal("accepted a missing participant")
	}
}
