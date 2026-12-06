// Author: kevingeorge
//
// Package analytics provides a ClickHouse HTTP analytics sink guarded by a
// resilience.CircuitBreaker so analytics outages never impact payment flows.
package analytics

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mkmbhs/ledger/internal/resilience"
)

// ScoredTransaction is a flattened fraud + payment analytics row for ClickHouse.
type ScoredTransaction struct {
	EventTime     time.Time `json:"event_time"`
	TraceID       string    `json:"trace_id"`
	Operation     string    `json:"operation"`
	FromAccountID string    `json:"from_account_id"`
	ToAccountID   string    `json:"to_account_id"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	FraudScore    int       `json:"fraud_score"`
	Decision      string    `json:"decision"`
}

// ClickHouseSink writes analytics rows to ClickHouse's HTTP interface
// (INSERT INTO ... FORMAT JSONEachRow) protected by a CircuitBreaker.
type ClickHouseSink struct {
	baseURL string
	client  *http.Client
	breaker *resilience.CircuitBreaker
}

// NewClickHouseSink creates a ClickHouseSink; if baseURL is empty, Record is a no-op.
func NewClickHouseSink(baseURL string, breaker *resilience.CircuitBreaker) *ClickHouseSink {
	if breaker == nil {
		breaker = resilience.NewCircuitBreaker(resilience.DefaultConfig("clickhouse"))
	}
	return &ClickHouseSink{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: 2 * time.Second},
		breaker: breaker,
	}
}

func (c *ClickHouseSink) Enabled() bool { return c.baseURL != "" }

// RecordScoredTransaction inserts row into ClickHouse (non-blocking / best-effort
// via circuit breaker fallback).
func (c *ClickHouseSink) RecordScoredTransaction(ctx context.Context, row ScoredTransaction) error {
	if !c.Enabled() {
		return nil
	}
	if row.EventTime.IsZero() {
		row.EventTime = time.Now().UTC()
	}
	body, err := json.Marshal(row)
	if err != nil {
		return err
	}
	return c.breaker.Execute(ctx, func(bctx context.Context) error {
		endpoint := c.baseURL + "/?query=INSERT+INTO+scored_transactions+FORMAT+JSONEachRow"
		req, err := http.NewRequestWithContext(bctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		resp, err := c.client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return fmt.Errorf("clickhouse returned status %d", resp.StatusCode)
		}
		return nil
	}, func(_ context.Context, _ error) error {
		return nil // fail-open for analytics
	})
}
