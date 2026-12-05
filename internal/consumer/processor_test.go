// Author: kevingeorge
package consumer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeDLQPub struct {
	mu      sync.Mutex
	records []DLQRecord
}

func (f *fakeDLQPub) PublishDLQ(_ context.Context, rec DLQRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, rec)
	return nil
}

func TestProcessor_Idempotency(t *testing.T) {
	store := NewMemStore()
	calls := 0
	proc := NewProcessor(store, func(_ context.Context, _ Message) error {
		calls++
		return nil
	})

	msg := Message{
		EventID:       "ev-1",
		ConsumerGroup: "grp-1",
		EventType:     "transfer.posted",
		AggregateID:   "tr-1",
		Payload:       []byte(`{"ID":"tr-1"}`),
	}

	res1, err := proc.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("first Process: %v", err)
	}
	if res1.Status != StatusProcessed || calls != 1 {
		t.Fatalf("first: status=%s calls=%d, want processed/1", res1.Status, calls)
	}

	// Second delivery of same EventID must be skipped.
	res2, err := proc.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("second Process: %v", err)
	}
	if res2.Status != StatusDuplicate || calls != 1 {
		t.Fatalf("second: status=%s calls=%d, want duplicate/1", res2.Status, calls)
	}
}

func TestProcessor_RetryThenSucceed(t *testing.T) {
	store := NewMemStore()
	attempts := 0
	proc := NewProcessor(store, func(_ context.Context, _ Message) error {
		attempts++
		if attempts < 3 {
			return errors.New("transient error")
		}
		return nil
	}, WithRetryPolicy(RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: 1 * time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Multiplier:     2.0,
	}))

	res, err := proc.Process(context.Background(), Message{
		EventID:       "ev-retry",
		ConsumerGroup: "grp-1",
		Payload:       []byte(`{}`),
	})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if res.Status != StatusProcessed || res.Attempts != 3 {
		t.Fatalf("got status=%s attempts=%d, want processed/3", res.Status, res.Attempts)
	}
}

func TestProcessor_ExhaustsRetriesToDLQAndReplay(t *testing.T) {
	store := NewMemStore()
	pub := &fakeDLQPub{}
	fail := true

	proc := NewProcessor(store, func(_ context.Context, _ Message) error {
		if fail {
			return errors.New("poison payload")
		}
		return nil
	}, WithRetryPolicy(RetryPolicy{
		MaxAttempts:    2,
		InitialBackoff: 1 * time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
		Multiplier:     2.0,
	}), WithDLQPublisher(pub))

	res, err := proc.Process(context.Background(), Message{
		EventID:       "ev-poison",
		ConsumerGroup: "grp-1",
		Topic:         "ledger.transfers",
		EventType:     "transfer.posted",
		AggregateID:   "tr-bad",
		Payload:       []byte(`{"ID":"tr-bad"}`),
	})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if res.Status != StatusDLQ || res.DLQRecord == nil || len(pub.records) != 1 {
		t.Fatalf("expected DLQ result and 1 published record, got %+v", res)
	}

	// Fix the downstream issue and replay from DLQ.
	fail = false
	replayed, err := proc.ReplayDLQ(context.Background(), res.DLQRecord.ID)
	if err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	if replayed.Status != DLQReplayed {
		t.Fatalf("replayed status = %s, want replayed", replayed.Status)
	}

	// Subsequent delivery of ev-poison is now deduplicated.
	dup, err := proc.Process(context.Background(), Message{
		EventID:       "ev-poison",
		ConsumerGroup: "grp-1",
	})
	if err != nil || dup.Status != StatusDuplicate {
		t.Fatalf("expected duplicate after replay, got %+v err=%v", dup, err)
	}
}
