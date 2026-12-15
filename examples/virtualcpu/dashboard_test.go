package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stremovskyy/relay/examples/virtualcpu/machine"
)

func TestHTTP(t *testing.T) {
	evaluate := func(_ context.Context, kind, key string, pins []machine.Pins) ([]machine.Signal, string, bool, error) {
		out := make([]machine.Signal, len(pins))

		for i, p := range pins {
			out[i].Bit = machine.Gate(kind)(p)
		}

		return out, key, false, nil
	}
	handler := routes(nil, evaluate, nil)

	for _, tc := range []struct {
		body, origin string
		want         int
	}{
		{`{"Level":1,"Program":"1 1"}`, "", 200},
		{`{"Level":1,"Program":"1 1"}`, "http://example.org", 403},
		{`{}{}`, "", 400},
		{strings.Repeat(" ", 16385), "", 400},
	} {
		r := httptest.NewRequest(http.MethodPost, "http://localhost/api/run", strings.NewReader(tc.body))

		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)

		if w.Code != tc.want || tc.want == 200 && !strings.Contains(w.Body.String(), `"Count":2`) {
			t.Errorf("%d %s", w.Code, w.Body.String())
		}
	}
}
