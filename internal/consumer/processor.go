// Author: kevingeorge
package consumer

import (
	"context"
	"fmt"
	"math"
	"time"
)

// ProcessStatus describes the outcome of processing a single message.
type ProcessStatus string

const (
	StatusProcessed ProcessStatus = "processed"
	StatusDuplicate ProcessStatus = "duplicate"
	StatusDLQ       ProcessStatus = "dlq"
)

// Handler processes a single event message. Returning a non-nil error triggers
// exponential-backoff retries up to RetryPolicy.MaxAttempts before DLQ.
type Handler func(ctx context.Context, msg Message) error

// DLQPublisher optionally ships dead-lettered records to a Kafka DLQ topic.
type DLQPublisher interface {
	PublishDLQ(ctx context.Context, rec DLQRecord) error
}

// RetryPolicy controls exponential backoff between failed handler attempts.
type RetryPolicy struct {
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Multiplier     float64
}

// DefaultRetryPolicy returns 3 attempts starting at 100ms, doubling up to 5s.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     5 * time.Second,
		Multiplier:     2.0,
	}
}

// Result reports the outcome of Processor.Process.
type Result struct {
	Status    ProcessStatus
	Attempts  int
	Err       error
	DLQRecord *DLQRecord
}

// Processor wraps a Handler with idempotency checks, exponential-backoff
// retries, and DLQ persistence/publishing.
type Processor struct {
	store   Store
	handler Handler
	policy  RetryPolicy
	dlqPub  DLQPublisher
	onEvent func(status ProcessStatus)
}

// Option configures optional Processor behavior.
type Option func(*Processor)

// WithRetryPolicy overrides the default RetryPolicy.
func WithRetryPolicy(p RetryPolicy) Option {
	return func(proc *Processor) {
		if p.MaxAttempts > 0 {
			proc.policy = p
		}
	}
}

// WithDLQPublisher attaches a Kafka (or fake) DLQ publisher.
func WithDLQPublisher(pub DLQPublisher) Option {
	return func(proc *Processor) {
		proc.dlqPub = pub
	}
}

// WithObserver attaches a callback invoked with each message's ProcessStatus.
func WithObserver(fn func(status ProcessStatus)) Option {
	return func(proc *Processor) {
		proc.onEvent = fn
	}
}

// NewProcessor constructs an idempotent event Processor.
func NewProcessor(store Store, handler Handler, opts ...Option) *Processor {
	p := &Processor{
		store:   store,
		handler: handler,
		policy:  DefaultRetryPolicy(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// Process checks idempotency, executes the handler with exponential backoff
// retries, and routes exhausted messages to the DLQ.
func (p *Processor) Process(ctx context.Context, msg Message) (Result, error) {
	if msg.EventID != "" {
		seen, err := p.store.HasProcessed(ctx, msg.ConsumerGroup, msg.EventID)
		if err != nil {
			return Result{}, fmt.Errorf("consumer: idempotency check: %w", err)
		}
		if seen {
			p.observe(StatusDuplicate)
			return Result{Status: StatusDuplicate}, nil
		}
	}

	maxAttempts := p.policy.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := p.handler(ctx, msg); err == nil {
			if msg.EventID != "" {
				if err := p.store.MarkProcessed(ctx, msg); err != nil {
					return Result{}, fmt.Errorf("consumer: mark processed: %w", err)
				}
			}
			p.observe(StatusProcessed)
			return Result{Status: StatusProcessed, Attempts: attempt}, nil
		} else {
			lastErr = err
		}

		if attempt < maxAttempts {
			delay := p.backoffFor(attempt)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Result{Attempts: attempt, Err: ctx.Err()}, ctx.Err()
			case <-timer.C:
			}
		}
	}

	rec, err := p.store.SaveDLQ(ctx, msg, lastErr.Error(), maxAttempts)
	if err != nil {
		return Result{Attempts: maxAttempts, Err: lastErr}, fmt.Errorf("consumer: save dlq: %w", err)
	}
	if p.dlqPub != nil {
		_ = p.dlqPub.PublishDLQ(ctx, rec)
	}
	p.observe(StatusDLQ)
	return Result{
		Status:    StatusDLQ,
		Attempts:  maxAttempts,
		Err:       lastErr,
		DLQRecord: &rec,
	}, nil
}

// ReplayDLQ re-runs a dead-lettered event through the handler and, on success,
// marks it processed and updates the DLQ record status to replayed.
func (p *Processor) ReplayDLQ(ctx context.Context, id string) (DLQRecord, error) {
	rec, ok, err := p.store.GetDLQ(ctx, id)
	if err != nil {
		return DLQRecord{}, err
	}
	if !ok {
		return DLQRecord{}, ErrDLQNotFound
	}
	msg := Message{
		EventID:       rec.EventID,
		ConsumerGroup: rec.ConsumerGroup,
		Topic:         rec.Topic,
		EventType:     rec.EventType,
		AggregateID:   rec.AggregateID,
		Payload:       rec.Payload,
	}
	if err := p.handler(ctx, msg); err != nil {
		return rec, fmt.Errorf("consumer: replay handler failed: %w", err)
	}
	if msg.EventID != "" {
		if err := p.store.MarkProcessed(ctx, msg); err != nil {
			return rec, err
		}
	}
	if err := p.store.MarkDLQStatus(ctx, id, DLQReplayed); err != nil {
		return rec, err
	}
	rec.Status = DLQReplayed
	now := time.Now().UTC()
	rec.ReplayedAt = &now
	return rec, nil
}

func (p *Processor) backoffFor(attempt int) time.Duration {
	mult := p.policy.Multiplier
	if mult <= 0 {
		mult = 2.0
	}
	d := float64(p.policy.InitialBackoff) * math.Pow(mult, float64(attempt-1))
	dur := time.Duration(d)
	if p.policy.MaxBackoff > 0 && dur > p.policy.MaxBackoff {
		return p.policy.MaxBackoff
	}
	return dur
}

func (p *Processor) observe(st ProcessStatus) {
	if p.onEvent != nil {
		p.onEvent(st)
	}
}
