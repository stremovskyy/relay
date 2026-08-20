package relay

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrClientOnly   = errors.New("relay: client-only node cannot execute or receive work")
	ErrInvalidPlan  = errors.New("relay: invalid plan")
	ErrConflict     = errors.New("relay: idempotency conflict")
	ErrFenced       = errors.New("relay: stale or expired execution")
	ErrInvalidRun   = errors.New("relay: invalid run")
	ErrInvalidCall  = errors.New("relay: invalid or closed call scope")
	ErrUnauthorized = errors.New("relay: unauthorized message")
	ErrUnsupported  = errors.New("relay: unsupported operation")
	ErrTooLate      = errors.New("relay: completion already owns the decision")
	ErrCorruptState = errors.New("relay: invalid persisted state")
)

type ErrorKind string

const (
	Retryable      ErrorKind = "retryable"
	Rejected       ErrorKind = "rejected"
	Uncertain      ErrorKind = "uncertain"
	Pending        ErrorKind = "pending"
	NeedsAttention ErrorKind = "attention"
)

// Failure deliberately separates a public code from the unpersisted cause.
// A code must not contain credentials, PII, or a provider's raw response body.
type Failure struct {
	Kind  ErrorKind     `json:"kind"`
	Code  string        `json:"code"`
	Delay time.Duration `json:"delay,omitempty"`
	cause error
}

func (f *Failure) Error() string { return fmt.Sprintf("relay: %s (%s)", f.Kind, f.Code) }
func (f *Failure) Unwrap() error { return f.cause }

// Retry asserts that another execute attempt is safe: the operation definitely
// did not happen, or the adapter provides an adequate idempotency guarantee.
func Retry(code string, delay time.Duration) error {
	return &Failure{Kind: Retryable, Code: code, Delay: delay}
}

// Reject asserts a definitive business refusal, not a timeout or ambiguous I/O.
func Reject(code string) error { return &Failure{Kind: Rejected, Code: code} }

func Unknown(code string, delay time.Duration) error {
	return &Failure{Kind: Uncertain, Code: code, Delay: delay}
}

func Awaiting(code string, delay time.Duration) error {
	return &Failure{Kind: Pending, Code: code, Delay: delay}
}
func Attention(code string) error { return &Failure{Kind: NeedsAttention, Code: code} }

func failure(err error, fallback ErrorKind) *Failure {
	if err == nil {
		return nil
	}

	var f *Failure

	if errors.As(err, &f) && f != nil {
		c := *f
		c.cause = nil

		switch c.Kind {
		case Retryable, Rejected, Uncertain, Pending, NeedsAttention:

		default:
			c.Kind = fallback
			c.Code = "invalid_failure_kind"
		}

		if c.Code == "" {
			c.Code = "unspecified"
		}

		if len(c.Code) > 160 {
			c.Code = c.Code[:160]
		}

		return &c
	}

	return &Failure{Kind: fallback, Code: "unclassified_error"}
}

// RunError describes a known non-successful business outcome. An attention
// state may still be resumable; it does not assert that effects were undone.
type RunError struct {
	ID    string
	State Status
	Code  string
}

func (e *RunError) Error() string {
	return fmt.Sprintf("relay: run %s is %s (%s)", e.ID, e.State, e.Code)
}

// Greater priority wins when a handler encounters several managed failures.
func failurePriority(f *Failure) int {
	if f == nil {
		return 0
	}

	switch f.Kind {
	case NeedsAttention:
		return 4
	case Uncertain, Pending:
		return 3
	case Retryable:
		return 2
	default:
		return 1
	}
}
