// Author: kevingeorge
//
// Package inventory implements stock management with TTL-based reservations,
// idempotent reserve/commit/release operations, and concurrency-safe oversell
// prevention.
package inventory

import (
	"context"
	"errors"
	"time"
)

// ReservationStatus is the lifecycle state of a stock reservation.
type ReservationStatus string

const (
	StatusReserved  ReservationStatus = "reserved"
	StatusCommitted ReservationStatus = "committed"
	StatusReleased  ReservationStatus = "released"
	StatusExpired   ReservationStatus = "expired"
)

// Item represents stock for a single SKU. Available = Total - Reserved.
type Item struct {
	SKU       string    `json:"sku"`
	Name      string    `json:"name"`
	Total     int64     `json:"total"`
	Reserved  int64     `json:"reserved"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Available returns the unreserved quantity available for new reservations.
func (i Item) Available() int64 { return i.Total - i.Reserved }

// Reservation is a time-bounded hold on stock for an order.
type Reservation struct {
	ID             string            `json:"id"`
	IdempotencyKey string            `json:"idempotency_key"`
	OrderID        string            `json:"order_id"`
	SKU            string            `json:"sku"`
	Quantity       int64             `json:"quantity"`
	Status         ReservationStatus `json:"status"`
	CreatedAt      time.Time         `json:"created_at"`
	ExpiresAt      time.Time         `json:"expires_at,omitempty"`
}

// ReserveRequest reserves Quantity units of SKU for OrderID until TTL elapses.
type ReserveRequest struct {
	IdempotencyKey string
	OrderID        string
	SKU            string
	Quantity       int64
	TTL            time.Duration
}

// Store is the persistence boundary for inventory.
type Store interface {
	CreateItem(ctx context.Context, item Item) error
	GetItem(ctx context.Context, sku string) (Item, error)
	Reserve(ctx context.Context, req ReserveRequest, now time.Time) (Reservation, error)
	Commit(ctx context.Context, reservationID string) (Reservation, error)
	Release(ctx context.Context, reservationID string) (Reservation, error)
	GetReservation(ctx context.Context, id string) (Reservation, bool, error)
	ExpireReservations(ctx context.Context, now time.Time) (int, error)
}

var (
	ErrInvalidQuantity       = errors.New("inventory: quantity must be positive")
	ErrMissingIdempotencyKey = errors.New("inventory: idempotency key is required")
	ErrMissingSKU            = errors.New("inventory: sku is required")
	ErrItemNotFound          = errors.New("inventory: item not found")
	ErrItemExists            = errors.New("inventory: item already exists with different attributes")
	ErrInsufficientStock     = errors.New("inventory: insufficient available stock")
	ErrIdempotencyConflict   = errors.New("inventory: idempotency key reused with different parameters")
	ErrReservationNotFound   = errors.New("inventory: reservation not found")
	ErrReservationNotActive  = errors.New("inventory: reservation is not active")
	ErrReservationExpired    = errors.New("inventory: reservation has expired")
)
