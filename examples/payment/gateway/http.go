package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/stremovskyy/relay"
)

// HTTP calls a payment gateway that supports lookup by operation key.
// See HTTP.md for the request and response formats.
type HTTP[I, O any] struct {
	base   *url.URL
	token  string
	client *http.Client
}

func NewHTTP[I, O any](endpoint, token string, client *http.Client) (*HTTP[I, O], error) {
	u, err := url.Parse(endpoint)

	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("provider endpoint must be an absolute URL without credentials, query or fragment")
	}

	if u.Scheme != "https" &&
		!(u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1")) {
		return nil, errors.New("provider endpoint requires HTTPS (HTTP is allowed only on loopback)")
	}

	if token == "" || strings.ContainsAny(token, "\r\n") || client == nil || client.Timeout <= 0 {
		return nil, errors.New("provider token and an HTTP client with a positive timeout are required")
	}

	copied := *client
	copied.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	return &HTTP[I, O]{base: u, token: token, client: &copied}, nil
}

func (p *HTTP[I, O]) Execute(ctx context.Context, invocation relay.Invocation, input I) (O, error) {
	var zero O
	raw, err := json.Marshal(input)
	if err != nil {
		return zero, relay.Attention("provider_input_encoding")
	}

	if len(raw) > 1<<20 {
		return zero, relay.Attention("provider_input_too_large")
	}

	return p.request(ctx, http.MethodPost, invocation.Key, raw)
}

func (p *HTTP[I, O]) Resolve(ctx context.Context, invocation relay.Invocation, _ I) (O, error) {
	// A lookup can return 404 while the original charge is still processing.
	return p.request(ctx, http.MethodGet, invocation.Key, nil)
}

func (p *HTTP[I, O]) request(ctx context.Context, method, key string, body []byte) (O, error) {
	var zero O

	if key == "" {
		return zero, relay.Attention("provider_operation_key_required")
	}

	endpoint := *p.base
	endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/operations"
	endpoint.RawPath = ""

	if method == http.MethodGet {
		// Encode the key as a single path segment.
		endpoint.Path += "/" + key
		endpoint.RawPath = strings.TrimRight(p.base.EscapedPath(), "/") + "/operations/" + url.PathEscape(key)
	}

	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return zero, relay.Attention("provider_request_invalid")
	}

	req.Header.Set("Authorization", "Bearer "+p.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Idempotency-Key", key)

	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}

	response, err := p.client.Do(req)
	if err != nil {
		return zero, relay.Unknown("provider_transport_unknown", time.Second)
	}

	defer response.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))

	if err != nil || len(raw) > 1<<20 {
		return zero, relay.Unknown("provider_response_invalid", time.Second)
	}

	switch response.StatusCode {
	case http.StatusOK, http.StatusCreated:
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()

		if err = dec.Decode(&zero); err != nil {
			return zero, relay.Unknown("provider_response_invalid", time.Second)
		}

		var extra any

		if err = dec.Decode(&extra); err != io.EOF {
			return zero, relay.Unknown("provider_response_invalid", time.Second)
		}

		if v, ok := any(&zero).(relay.Validator); ok {
			if err = v.Validate(); err != nil {
				return zero, relay.Attention("provider_output_invalid")
			}
		}

		return zero, nil

	case http.StatusAccepted:
		return zero, relay.Awaiting("provider_pending", time.Second)
	case http.StatusNotFound:
		return zero, relay.Unknown("provider_result_not_found", time.Second)

	case http.StatusUnprocessableEntity:
		// A 422 alone does not confirm rejection.
		var refusal struct {
			State string `json:"state"`
		}

		if json.Unmarshal(raw, &refusal) == nil && refusal.State == "rejected" {
			return zero, relay.Reject("provider_rejected")
		}

		return zero, relay.Unknown("provider_refusal_unconfirmed", time.Second)

	case http.StatusConflict:
		return zero, relay.Attention("provider_idempotency_conflict")
	case http.StatusUnauthorized, http.StatusForbidden:
		return zero, relay.Attention("provider_authorization")
	default:
		return zero, relay.Unknown("provider_status_unconfirmed", time.Second)
	}
}
