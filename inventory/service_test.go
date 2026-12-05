// Author: kevingeorge
package inventory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestInventory_ReserveCommitRelease(t *testing.T) {
	svc := New(NewMemStore())
	ctx := context.Background()
	if err := svc.CreateItem(ctx, "SKU-1", "Widget", 10); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}

	// Reserve 4 units.
	r1, err := svc.Reserve(ctx, ReserveRequest{
		IdempotencyKey: "res-1",
		OrderID:        "ord-1",
		SKU:            "SKU-1",
		Quantity:       4,
		TTL:            5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	// Idempotent replay returns same reservation.
	r1Replay, err := svc.Reserve(ctx, ReserveRequest{
		IdempotencyKey: "res-1",
		OrderID:        "ord-1",
		SKU:            "SKU-1",
		Quantity:       4,
		TTL:            5 * time.Minute,
	})
	if err != nil || r1Replay.ID != r1.ID {
		t.Fatalf("replay mismatch: %v / %s vs %s", err, r1Replay.ID, r1.ID)
	}

	it, _ := svc.GetItem(ctx, "SKU-1")
	if it.Total != 10 || it.Reserved != 4 || it.Available() != 6 {
		t.Fatalf("after reserve: %+v", it)
	}

	// Commit r1 -> Total drops to 6, Reserved drops to 0.
	committed, err := svc.Commit(ctx, r1.ID)
	if err != nil || committed.Status != StatusCommitted {
		t.Fatalf("Commit: %v %+v", err, committed)
	}
	it, _ = svc.GetItem(ctx, "SKU-1")
	if it.Total != 6 || it.Reserved != 0 || it.Available() != 6 {
		t.Fatalf("after commit: %+v", it)
	}

	// Reserve 3 then Release -> Available returns to 6.
	r2, err := svc.Reserve(ctx, ReserveRequest{
		IdempotencyKey: "res-2",
		OrderID:        "ord-2",
		SKU:            "SKU-1",
		Quantity:       3,
	})
	if err != nil {
		t.Fatalf("Reserve 2: %v", err)
	}
	rel, err := svc.Release(ctx, r2.ID)
	if err != nil || rel.Status != StatusReleased {
		t.Fatalf("Release: %v %+v", err, rel)
	}
	it, _ = svc.GetItem(ctx, "SKU-1")
	if it.Total != 6 || it.Reserved != 0 || it.Available() != 6 {
		t.Fatalf("after release: %+v", it)
	}
}

func TestInventory_ConcurrentNoOversell(t *testing.T) {
	svc := New(NewMemStore())
	ctx := context.Background()
	if err := svc.CreateItem(ctx, "HOT-ITEM", "Limited Drop", 10); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}

	var succeeded atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_, err := svc.Reserve(ctx, ReserveRequest{
				IdempotencyKey: fmt.Sprintf("drop-%d", n),
				OrderID:        fmt.Sprintf("ord-%d", n),
				SKU:            "HOT-ITEM",
				Quantity:       1,
				TTL:            time.Minute,
			})
			if err == nil {
				succeeded.Add(1)
			} else if !errors.Is(err, ErrInsufficientStock) {
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if got := succeeded.Load(); got != 10 {
		t.Fatalf("succeeded = %d, want exactly 10 (no oversell)", got)
	}
	it, _ := svc.GetItem(ctx, "HOT-ITEM")
	if it.Available() != 0 || it.Reserved != 10 {
		t.Fatalf("final item state = %+v, want reserved=10 available=0", it)
	}
}

func TestInventory_TTLExpiry(t *testing.T) {
	svc := New(NewMemStore())
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	svc.SetClock(func() time.Time { return now })
	ctx := context.Background()

	_ = svc.CreateItem(ctx, "SKU-TTL", "Flash Item", 5)
	r, err := svc.Reserve(ctx, ReserveRequest{
		IdempotencyKey: "ttl-1",
		OrderID:        "ord-ttl",
		SKU:            "SKU-TTL",
		Quantity:       5,
		TTL:            30 * time.Second,
	})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	// Before expiry: sweep expires 0.
	n, err := svc.ExpireReservations(ctx)
	if err != nil || n != 0 {
		t.Fatalf("before expiry: n=%d err=%v, want 0", n, err)
	}

	// Advance past TTL: sweep releases all 5 units.
	now = now.Add(31 * time.Second)
	n, err = svc.ExpireReservations(ctx)
	if err != nil || n != 1 {
		t.Fatalf("after expiry: n=%d err=%v, want 1", n, err)
	}
	it, _ := svc.GetItem(ctx, "SKU-TTL")
	if it.Available() != 5 || it.Reserved != 0 {
		t.Fatalf("after expiry item = %+v, want available=5 reserved=0", it)
	}
	if _, err := svc.Commit(ctx, r.ID); !errors.Is(err, ErrReservationExpired) {
		t.Fatalf("commit expired: got %v, want ErrReservationExpired", err)
	}
}
