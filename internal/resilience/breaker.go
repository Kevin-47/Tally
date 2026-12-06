// Author: kevingeorge
//
// Package resilience provides timeouts, fallback execution, and a thread-safe
// Circuit Breaker (CLOSED -> OPEN -> HALF_OPEN) for external payment gateway
// and analytics calls.
package resilience

import (
	"context"
	"errors"
	"sync"
	"time"
)

// State represents the current state of a CircuitBreaker.
type State string

const (
	StateClosed   State = "closed"
	StateOpen     State = "open"
	StateHalfOpen State = "half_open"
)

// ErrCircuitOpen is returned when a call is rejected because the circuit is open
// and no fallback was provided.
var ErrCircuitOpen = errors.New("resilience: circuit breaker is open")

// Config tunes thresholds and timeouts for a CircuitBreaker.
type Config struct {
	Name             string
	FailureThreshold int
	OpenTimeout      time.Duration
	HalfOpenMaxCalls int
	CallTimeout      time.Duration
	OnStateChange    func(name string, from, to State)
}

// DefaultConfig returns sensible defaults for external HTTP/payment calls.
func DefaultConfig(name string) Config {
	return Config{
		Name:             name,
		FailureThreshold: 5,
		OpenTimeout:      15 * time.Second,
		HalfOpenMaxCalls: 2,
		CallTimeout:      3 * time.Second,
	}
}

// CircuitBreaker guards an external dependency against cascading failures.
type CircuitBreaker struct {
	cfg Config
	now func() time.Time

	mu              sync.Mutex
	state           State
	failures        int
	openedAt        time.Time
	halfOpenAttempt int
	halfOpenSuccess int
}

// NewCircuitBreaker constructs a CircuitBreaker in the CLOSED state.
func NewCircuitBreaker(cfg Config) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 15 * time.Second
	}
	if cfg.HalfOpenMaxCalls <= 0 {
		cfg.HalfOpenMaxCalls = 1
	}
	return &CircuitBreaker{
		cfg:   cfg,
		now:   time.Now,
		state: StateClosed,
	}
}

// SetClock overrides the breaker's clock for deterministic tests.
func (cb *CircuitBreaker) SetClock(now func() time.Time) {
	if now != nil {
		cb.now = now
	}
}

// State returns the current effective State (promoting OPEN -> HALF_OPEN once
// OpenTimeout has elapsed).
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.maybeTransitionToHalfOpen()
	return cb.state
}

// Execute runs fn with an optional CallTimeout, falling back to fallback (if
// non-nil) when the circuit is open or fn fails.
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func(context.Context) error, fallback func(context.Context, error) error) error {
	if !cb.allow() {
		if fallback != nil {
			return fallback(ctx, ErrCircuitOpen)
		}
		return ErrCircuitOpen
	}

	callCtx := ctx
	var cancel context.CancelFunc
	if cb.cfg.CallTimeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, cb.cfg.CallTimeout)
		defer cancel()
	}

	err := fn(callCtx)
	cb.record(err == nil)
	if err != nil && fallback != nil {
		return fallback(ctx, err)
	}
	return err
}

func (cb *CircuitBreaker) allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.maybeTransitionToHalfOpen()
	switch cb.state {
	case StateClosed:
		return true
	case StateOpen:
		return false
	case StateHalfOpen:
		if cb.halfOpenAttempt >= cb.cfg.HalfOpenMaxCalls {
			return false
		}
		cb.halfOpenAttempt++
		return true
	default:
		return true
	}
}

func (cb *CircuitBreaker) record(success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		if success {
			cb.failures = 0
			return
		}
		cb.failures++
		if cb.failures >= cb.cfg.FailureThreshold {
			cb.transition(StateOpen)
			cb.openedAt = cb.now()
		}
	case StateHalfOpen:
		if !success {
			cb.transition(StateOpen)
			cb.openedAt = cb.now()
			return
		}
		cb.halfOpenSuccess++
		if cb.halfOpenSuccess >= cb.cfg.HalfOpenMaxCalls {
			cb.failures = 0
			cb.transition(StateClosed)
		}
	}
}

func (cb *CircuitBreaker) maybeTransitionToHalfOpen() {
	if cb.state == StateOpen && cb.now().Sub(cb.openedAt) >= cb.cfg.OpenTimeout {
		cb.halfOpenAttempt = 0
		cb.halfOpenSuccess = 0
		cb.transition(StateHalfOpen)
	}
}

func (cb *CircuitBreaker) transition(to State) {
	if cb.state == to {
		return
	}
	from := cb.state
	cb.state = to
	if cb.cfg.OnStateChange != nil {
		cb.cfg.OnStateChange(cb.cfg.Name, from, to)
	}
}
