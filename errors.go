package relay

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrClientOnly       = errors.New("relay: client-only node cannot execute or receive work")
	ErrInvalidPlan      = errors.New("relay: invalid plan")
	ErrConflict         = errors.New("relay: idempotency conflict")
	ErrFenced           = errors.New("relay: stale or expired execution")
	ErrInvalidRun       = errors.New("relay: invalid run")
	ErrInvalidCall      = errors.New("relay: invalid or closed call scope")
	ErrUnauthorized     = errors.New("relay: unauthorized message")
	ErrUnsupported      = errors.New("relay: unsupported operation")
	ErrTooLate          = errors.New("relay: completion already owns the decision")
	ErrDeadlineExceeded = errors.New("relay: signal deadline exceeded")
	ErrCorruptState     = errors.New("relay: invalid persisted state")
)

// ErrorKind describes how Relay should handle a failure.
type ErrorKind string

const (
	Retryable      ErrorKind = "retryable"
	Rejected       ErrorKind = "rejected"
	Uncertain      ErrorKind = "uncertain"
	Pending        ErrorKind = "pending"
	NeedsAttention ErrorKind = "attention"
)

// Failure records a retry decision and code. The cause stays in memory.
// Keep credentials, personal data and raw provider responses out of Code.
type Failure struct {
	Kind        ErrorKind     `json:"kind"`
	Code        string        `json:"code"`
	Delay       time.Duration `json:"delay,omitempty"`
	cause       error
	interrupted bool
	recheck     bool
}

func (f *Failure) Error() string { return fmt.Sprintf("relay: %s (%s)", f.Kind, f.Code) }
func (f *Failure) Unwrap() error { return f.cause }

// Retry permits another attempt. Use it only if the operation had no
// effect or the provider guarantees idempotency.
func Retry(code string, delay time.Duration) error {
	return &Failure{Kind: Retryable, Code: code, Delay: delay}
}

// Reject records a confirmed refusal. Use [Unknown] after a timeout.
func Reject(code string) error { return &Failure{Kind: Rejected, Code: code} }

// Unknown marks an uncertain external outcome. Relay must resolve the original operation before retrying it.
func Unknown(code string, delay time.Duration) error {
	return &Failure{Kind: Uncertain, Code: code, Delay: delay}
}

// Awaiting reports confirmed processing inside Effect. Relay waits for delay
// before Resolve without consuming a retry. Use Unknown for an ambiguous result.
func Awaiting(code string, delay time.Duration) error {
	return &Failure{Kind: Pending, Code: code, Delay: delay}
}

// Attention pauses automatic retries until the cause is reviewed.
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

	if errors.Is(err, ErrDeadlineExceeded) {
		return &Failure{Kind: NeedsAttention, Code: "deadline_exceeded"}
	}

	return &Failure{Kind: fallback, Code: "unclassified_error"}
}

// RunError reports a failed, cancelled or compensated run, or one that
// needs attention. A step that needs attention may still be resumed.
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
