// Author: kevingeorge
//
// Package rest exposes the ledger Service over a JSON/HTTP API built on the
// Go 1.22 net/http method+pattern router. It is a thin transport layer: it
// decodes a request, calls the Service, and maps ledger sentinel errors onto
// HTTP status codes. Every business rule lives in the Service, not here.

// there are few more changes that i have to implement in this...
package rest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/mkmbhs/ledger"
	"github.com/mkmbhs/ledger/disputes"
	"github.com/mkmbhs/ledger/fraud"
	"github.com/mkmbhs/ledger/fx"
	"github.com/mkmbhs/ledger/internal/consumer"
	"github.com/mkmbhs/ledger/internal/payment"
	"github.com/mkmbhs/ledger/internal/schema"
	"github.com/mkmbhs/ledger/inventory"
	"github.com/mkmbhs/ledger/notification"
	"github.com/mkmbhs/ledger/order"
	"github.com/mkmbhs/ledger/reconcile"
)

// DLQManager exposes Dead-Letter Queue inspection and replay operations to REST.
type DLQManager interface {
	ListDLQ(ctx context.Context, status consumer.DLQStatus, limit int) ([]consumer.DLQRecord, error)
	ReplayDLQ(ctx context.Context, id string) (consumer.DLQRecord, error)
	DiscardDLQ(ctx context.Context, id string) error
}

// HandlerOption configures optional REST endpoints on NewHandler.
type HandlerOption func(*handler)

// WithDLQManager enables the /v1/dlq inspection and replay endpoints.
func WithDLQManager(dlq DLQManager) HandlerOption {
	return func(h *handler) {
		h.dlq = dlq
	}
}

// WithInventoryService enables the /v1/inventory endpoints.
func WithInventoryService(inv *inventory.Service) HandlerOption {
	return func(h *handler) {
		h.inv = inv
	}
}

// WithOrderOrchestrator enables the /v1/orders saga endpoints.
func WithOrderOrchestrator(ord *order.Orchestrator) HandlerOption {
	return func(h *handler) {
		h.ord = ord
	}
}

// WithNotificationService enables the GET /v1/notifications endpoint.
func WithNotificationService(notif *notification.Service) HandlerOption {
	return func(h *handler) {
		h.notif = notif
	}
}

// WithReconciler enables /v1/reconcile endpoints.
func WithReconciler(rec reconcile.Runner) HandlerOption {
	return func(h *handler) {
		h.rec = rec
	}
}

// WithSchemaRegistry enables GET /v1/schemas.
func WithSchemaRegistry(reg *schema.Registry) HandlerOption {
	return func(h *handler) {
		h.schemas = reg
	}
}

// WithFraudReviewStore enables /v1/fraud/reviews and /v1/fraud/dataset.
func WithFraudReviewStore(rs fraud.ReviewStore) HandlerOption {
	return func(h *handler) {
		h.reviews = rs
	}
}

// WithWebhookProcessor enables POST /v1/webhooks/stripe.
func WithWebhookProcessor(wp *payment.WebhookProcessor) HandlerOption {
	return func(h *handler) {
		h.webhooks = wp
	}
}

// WithFXService enables /v1/fx/rates and /v1/fx/convert.
func WithFXService(fxs *fx.Service) HandlerOption {
	return func(h *handler) {
		h.fxSvc = fxs
	}
}

// WithDisputeService enables /v1/refunds and /v1/disputes.
func WithDisputeService(ds *disputes.Service) HandlerOption {
	return func(h *handler) {
		h.disp = ds
	}
}

// NewHandler returns an http.Handler routing the ledger HTTP API to svc.
func NewHandler(svc *ledger.Service, opts ...HandlerOption) http.Handler {
	h := &handler{svc: svc}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/transfers", h.createTransfer)
	mux.HandleFunc("POST /v1/postings", h.createPosting)
	mux.HandleFunc("POST /v1/holds", h.createHold)
	mux.HandleFunc("POST /v1/holds/{id}/capture", h.captureHold)
	mux.HandleFunc("POST /v1/holds/{id}/void", h.voidHold)
	mux.HandleFunc("GET /v1/accounts/{id}", h.getAccount)
	mux.HandleFunc("GET /v1/accounts/{id}/entries", h.getEntries)
	mux.HandleFunc("POST /v1/accounts", h.createAccount)
	mux.HandleFunc("POST /v1/fraud/evaluate", h.evaluateFraud)
	mux.HandleFunc("GET /v1/dlq", h.listDLQ)
	mux.HandleFunc("POST /v1/dlq/{id}/replay", h.replayDLQ)
	mux.HandleFunc("POST /v1/dlq/{id}/discard", h.discardDLQ)
	mux.HandleFunc("POST /v1/inventory/items", h.createInventoryItem)
	mux.HandleFunc("GET /v1/inventory/items/{sku}", h.getInventoryItem)
	mux.HandleFunc("POST /v1/inventory/reservations", h.reserveInventory)
	mux.HandleFunc("GET /v1/inventory/reservations/{id}", h.getInventoryReservation)
	mux.HandleFunc("POST /v1/inventory/reservations/{id}/commit", h.commitInventory)
	mux.HandleFunc("POST /v1/inventory/reservations/{id}/release", h.releaseInventory)
	mux.HandleFunc("POST /v1/inventory/expire", h.expireInventory)
	mux.HandleFunc("POST /v1/orders", h.placeOrder)
	mux.HandleFunc("GET /v1/orders/{id}", h.getOrder)
	mux.HandleFunc("POST /v1/orders/recover", h.recoverOrders)
	mux.HandleFunc("GET /v1/notifications", h.listNotifications)
	mux.HandleFunc("POST /v1/reconcile/run", h.runReconcile)
	mux.HandleFunc("GET /v1/reconcile/runs", h.listReconcileRuns)
	mux.HandleFunc("GET /v1/schemas", h.listSchemas)
	mux.HandleFunc("GET /v1/fraud/reviews", h.listFraudReviews)
	mux.HandleFunc("POST /v1/fraud/reviews/{id}/approve", h.approveFraudReview)
	mux.HandleFunc("POST /v1/fraud/reviews/{id}/reject", h.rejectFraudReview)
	mux.HandleFunc("GET /v1/fraud/dataset", h.exportFraudDataset)
	mux.HandleFunc("POST /v1/webhooks/stripe", h.stripeWebhook)
	mux.HandleFunc("GET /v1/fx/rates", h.listFXRates)
	mux.HandleFunc("POST /v1/fx/convert", h.convertFX)
	mux.HandleFunc("POST /v1/refunds", h.createRefund)
	mux.HandleFunc("POST /v1/disputes", h.openDispute)
	mux.HandleFunc("GET /v1/disputes", h.listDisputes)
	mux.HandleFunc("POST /v1/disputes/{id}/resolve", h.resolveDispute)
	mux.HandleFunc("GET /console", h.opsConsole)
	mux.HandleFunc("GET /healthz", h.healthz)
	return mux
}

// handler binds the Service to the HTTP routes. It holds no state of its own.
type handler struct {
	svc      *ledger.Service
	dlq      DLQManager
	inv      *inventory.Service
	ord      *order.Orchestrator
	notif    *notification.Service
	rec      reconcile.Runner
	schemas  *schema.Registry
	reviews  fraud.ReviewStore
	webhooks *payment.WebhookProcessor
	fxSvc    *fx.Service
	disp     *disputes.Service
}

func (h *handler) createTransfer(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IdempotencyKey string            `json:"idempotency_key"`
		FromAccountID  string            `json:"from_account_id"`
		ToAccountID    string            `json:"to_account_id"`
		Amount         int64             `json:"amount"`
		Metadata       *fraudMetadataDTO `json:"metadata,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	t, err := h.svc.Transfer(r.Context(), ledger.TransferRequest{
		IdempotencyKey: body.IdempotencyKey,
		FromAccountID:  body.FromAccountID,
		ToAccountID:    body.ToAccountID,
		Amount:         ledger.Money(body.Amount),
		Metadata:       body.Metadata.toDomain(),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"transfer": toTransferDTO(t)})
}

func (h *handler) createPosting(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IdempotencyKey string `json:"idempotency_key"`
		Currency       string `json:"currency"`
		Postings       []struct {
			AccountID string `json:"account_id"`
			Amount    int64  `json:"amount"` // signed: negative debits, positive credits
		} `json:"postings"`
		Metadata *fraudMetadataDTO `json:"metadata,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	req := ledger.PostRequest{
		IdempotencyKey: body.IdempotencyKey,
		Currency:       body.Currency,
		Metadata:       body.Metadata.toDomain(),
	}
	for _, p := range body.Postings {
		req.Postings = append(req.Postings, ledger.Posting{AccountID: p.AccountID, Amount: ledger.Money(p.Amount)})
	}
	t, err := h.svc.Post(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"transfer": toTransferDTO(t)})
}

func (h *handler) createHold(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IdempotencyKey   string            `json:"idempotency_key"`
		FromAccountID    string            `json:"from_account_id"`
		ToAccountID      string            `json:"to_account_id"`
		Amount           int64             `json:"amount"`
		ExpiresInSeconds int64             `json:"expires_in_seconds"`
		Metadata         *fraudMetadataDTO `json:"metadata,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	req := ledger.AuthorizeRequest{
		IdempotencyKey: body.IdempotencyKey,
		FromAccountID:  body.FromAccountID,
		ToAccountID:    body.ToAccountID,
		Amount:         ledger.Money(body.Amount),
		Metadata:       body.Metadata.toDomain(),
	}
	if body.ExpiresInSeconds > 0 {
		req.ExpiresIn = time.Duration(body.ExpiresInSeconds) * time.Second
	}
	hold, err := h.svc.Authorize(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"hold": toHoldDTO(hold)})
}

func (h *handler) captureHold(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IdempotencyKey string `json:"idempotency_key"`
		Amount         int64  `json:"amount"`
	}
	if !decode(w, r, &body) {
		return
	}
	t, err := h.svc.Capture(r.Context(), ledger.CaptureRequest{
		IdempotencyKey: body.IdempotencyKey,
		HoldID:         r.PathValue("id"),
		Amount:         ledger.Money(body.Amount),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"transfer": toTransferDTO(t)})
}

func (h *handler) voidHold(w http.ResponseWriter, r *http.Request) {
	hold, err := h.svc.Void(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"hold": toHoldDTO(hold)})
}

func (h *handler) getAccount(w http.ResponseWriter, r *http.Request) {
	a, err := h.svc.Account(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toAccountDTO(a))
}

func (h *handler) getEntries(w http.ResponseWriter, r *http.Request) {
	entries, err := h.svc.AccountHistory(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]entryDTO, len(entries))
	for i, e := range entries {
		out[i] = toEntryDTO(e)
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": out})
}

func (h *handler) createAccount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID       string `json:"id"`
		Currency string `json:"currency"`
		Opening  int64  `json:"opening"`
	}
	if !decode(w, r, &body) {
		return
	}
	if err := h.svc.CreateAccount(r.Context(), body.ID, body.Currency, ledger.Money(body.Opening)); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, accountDTO{
		ID:        body.ID,
		Currency:  body.Currency,
		Balance:   body.Opening,
		Held:      0,
		Available: body.Opening,
	})
}

func (h *handler) evaluateFraud(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IdempotencyKey string            `json:"idempotency_key"`
		Operation      string            `json:"operation"`
		FromAccountID  string            `json:"from_account_id"`
		ToAccountID    string            `json:"to_account_id"`
		Amount         int64             `json:"amount"`
		Currency       string            `json:"currency"`
		Metadata       *fraudMetadataDTO `json:"metadata,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	op := fraud.OperationType(body.Operation)
	if op == "" {
		op = fraud.OpTransfer
	}
	tx := fraud.TransactionContext{
		IdempotencyKey: body.IdempotencyKey,
		Operation:      op,
		FromAccountID:  body.FromAccountID,
		ToAccountID:    body.ToAccountID,
		Amount:         body.Amount,
		Currency:       body.Currency,
	}
	if body.Metadata != nil {
		tx.PaymentMethod = body.Metadata.PaymentMethod
		tx.Category = body.Metadata.Category
		tx.Country = body.Metadata.Country
		tx.AccountCountry = body.Metadata.AccountCountry
		tx.DeviceID = body.Metadata.DeviceID
		tx.IPAddress = body.Metadata.IPAddress
	}
	assessment, err := h.svc.EvaluateFraud(r.Context(), tx)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"assessment": assessment})
}

func (h *handler) listDLQ(w http.ResponseWriter, r *http.Request) {
	if h.dlq == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dlq manager not configured", Code: "not_implemented"})
		return
	}
	status := consumer.DLQStatus(r.URL.Query().Get("status"))
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	records, err := h.dlq.ListDLQ(r.Context(), status, limit)
	if err != nil {
		writeError(w, err)
		return
	}
	if records == nil {
		records = []consumer.DLQRecord{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"dlq_events": records})
}

func (h *handler) replayDLQ(w http.ResponseWriter, r *http.Request) {
	if h.dlq == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dlq manager not configured", Code: "not_implemented"})
		return
	}
	rec, err := h.dlq.ReplayDLQ(r.Context(), r.PathValue("id"))
	if err != nil {
		if errors.Is(err, consumer.ErrDLQNotFound) {
			writeJSON(w, http.StatusNotFound, errorBody{Error: err.Error(), Code: "dlq_not_found"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dlq_event": rec})
}

func (h *handler) discardDLQ(w http.ResponseWriter, r *http.Request) {
	if h.dlq == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dlq manager not configured", Code: "not_implemented"})
		return
	}
	if err := h.dlq.DiscardDLQ(r.Context(), r.PathValue("id")); err != nil {
		if errors.Is(err, consumer.ErrDLQNotFound) {
			writeJSON(w, http.StatusNotFound, errorBody{Error: err.Error(), Code: "dlq_not_found"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "discarded"})
}

func (h *handler) createInventoryItem(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		SKU   string `json:"sku"`
		Name  string `json:"name"`
		Total int64  `json:"total"`
	}
	if !decode(w, r, &body) {
		return
	}
	if err := h.inv.CreateItem(r.Context(), body.SKU, body.Name, body.Total); err != nil {
		writeError(w, err)
		return
	}
	it, err := h.inv.GetItem(r.Context(), body.SKU)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"sku":       it.SKU,
		"name":      it.Name,
		"total":     it.Total,
		"reserved":  it.Reserved,
		"available": it.Available(),
		"version":   it.Version,
	})
}

func (h *handler) getInventoryItem(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	it, err := h.inv.GetItem(r.Context(), r.PathValue("sku"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sku":       it.SKU,
		"name":      it.Name,
		"total":     it.Total,
		"reserved":  it.Reserved,
		"available": it.Available(),
		"version":   it.Version,
	})
}

func (h *handler) reserveInventory(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		IdempotencyKey string `json:"idempotency_key"`
		OrderID        string `json:"order_id"`
		SKU            string `json:"sku"`
		Quantity       int64  `json:"quantity"`
		TTLSeconds     int64  `json:"ttl_seconds"`
	}
	if !decode(w, r, &body) {
		return
	}
	req := inventory.ReserveRequest{
		IdempotencyKey: body.IdempotencyKey,
		OrderID:        body.OrderID,
		SKU:            body.SKU,
		Quantity:       body.Quantity,
	}
	if body.TTLSeconds > 0 {
		req.TTL = time.Duration(body.TTLSeconds) * time.Second
	}
	res, err := h.inv.Reserve(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"reservation": res})
}

func (h *handler) getInventoryReservation(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	res, ok, err := h.inv.GetReservation(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, errorBody{Error: inventory.ErrReservationNotFound.Error(), Code: "reservation_not_found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"reservation": res})
}

func (h *handler) commitInventory(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	res, err := h.inv.Commit(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"reservation": res})
}

func (h *handler) releaseInventory(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	res, err := h.inv.Release(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"reservation": res})
}

func (h *handler) expireInventory(w http.ResponseWriter, r *http.Request) {
	if h.inv == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "inventory service not configured", Code: "not_implemented"})
		return
	}
	n, err := h.inv.ExpireReservations(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"expired": n})
}

func (h *handler) placeOrder(w http.ResponseWriter, r *http.Request) {
	if h.ord == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "order orchestrator not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		IdempotencyKey        string            `json:"idempotency_key"`
		CustomerAccountID     string            `json:"customer_account_id"`
		MerchantAccountID     string            `json:"merchant_account_id"`
		SKU                   string            `json:"sku"`
		Quantity              int64             `json:"quantity"`
		Amount                int64             `json:"amount"`
		Currency              string            `json:"currency"`
		ReservationTTLSeconds int64             `json:"reservation_ttl_seconds"`
		Metadata              *fraudMetadataDTO `json:"metadata,omitempty"`
	}
	if !decode(w, r, &body) {
		return
	}
	req := order.CreateOrderRequest{
		IdempotencyKey:    body.IdempotencyKey,
		CustomerAccountID: body.CustomerAccountID,
		MerchantAccountID: body.MerchantAccountID,
		SKU:               body.SKU,
		Quantity:          body.Quantity,
		Amount:            body.Amount,
		Currency:          body.Currency,
		Metadata:          body.Metadata.toDomain(),
	}
	if body.ReservationTTLSeconds > 0 {
		req.ReservationTTL = time.Duration(body.ReservationTTLSeconds) * time.Second
	}
	ord, steps, err := h.ord.PlaceOrder(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusCreated
	if ord.Status != order.StatusConfirmed {
		status = http.StatusUnprocessableEntity
	}
	writeJSON(w, status, map[string]any{"order": ord, "steps": steps})
}

func (h *handler) getOrder(w http.ResponseWriter, r *http.Request) {
	if h.ord == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "order orchestrator not configured", Code: "not_implemented"})
		return
	}
	ord, steps, ok, err := h.ord.GetOrder(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, errorBody{Error: order.ErrOrderNotFound.Error(), Code: "order_not_found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"order": ord, "steps": steps})
}

func (h *handler) recoverOrders(w http.ResponseWriter, r *http.Request) {
	if h.ord == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "order orchestrator not configured", Code: "not_implemented"})
		return
	}
	resumed, err := h.ord.ResumeInFlight(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"resumed": resumed})
}

func (h *handler) listNotifications(w http.ResponseWriter, r *http.Request) {
	if h.notif == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "notification service not configured", Code: "not_implemented"})
		return
	}
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	items, err := h.notif.List(r.Context(), limit)
	if err != nil {
		writeError(w, err)
		return
	}
	if items == nil {
		items = []notification.Record{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"notifications": items})
}

func (h *handler) runReconcile(w http.ResponseWriter, r *http.Request) {
	if h.rec == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "reconciler not configured", Code: "not_implemented"})
		return
	}
	rep, err := h.rec.Run(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"report": rep})
}

func (h *handler) listReconcileRuns(w http.ResponseWriter, r *http.Request) {
	if h.rec == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "reconciler not configured", Code: "not_implemented"})
		return
	}
	runs, err := h.rec.ListRuns(r.Context(), 20)
	if err != nil {
		writeError(w, err)
		return
	}
	if runs == nil {
		runs = []reconcile.Report{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (h *handler) listSchemas(w http.ResponseWriter, _ *http.Request) {
	reg := h.schemas
	if reg == nil {
		reg = schema.DefaultRegistry()
	}
	writeJSON(w, http.StatusOK, map[string]any{"schemas": reg.List()})
}

func (h *handler) listFraudReviews(w http.ResponseWriter, r *http.Request) {
	if h.reviews == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "fraud review store not configured", Code: "not_implemented"})
		return
	}
	status := fraud.ReviewStatus(r.URL.Query().Get("status"))
	items, err := h.reviews.ListReviews(r.Context(), status, 100)
	if err != nil {
		writeError(w, err)
		return
	}
	if items == nil {
		items = []fraud.ReviewRecord{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"reviews": items})
}

func (h *handler) approveFraudReview(w http.ResponseWriter, r *http.Request) {
	h.resolveFraudReview(w, r, fraud.ReviewApproved)
}

func (h *handler) rejectFraudReview(w http.ResponseWriter, r *http.Request) {
	h.resolveFraudReview(w, r, fraud.ReviewRejected)
}

func (h *handler) resolveFraudReview(w http.ResponseWriter, r *http.Request, st fraud.ReviewStatus) {
	if h.reviews == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "fraud review store not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		Note string `json:"note"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	rec, err := h.reviews.ResolveReview(r.Context(), r.PathValue("id"), st, body.Note)
	if err != nil {
		if errors.Is(err, fraud.ErrReviewNotFound) {
			writeJSON(w, http.StatusNotFound, errorBody{Error: err.Error(), Code: "review_not_found"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"review": rec})
}

func (h *handler) exportFraudDataset(w http.ResponseWriter, r *http.Request) {
	if h.reviews == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "fraud review store not configured", Code: "not_implemented"})
		return
	}
	ds, err := h.reviews.ExportDataset(r.Context(), 500)
	if err != nil {
		writeError(w, err)
		return
	}
	if ds == nil {
		ds = []fraud.TrainingExample{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"examples": ds})
}

func (h *handler) stripeWebhook(w http.ResponseWriter, r *http.Request) {
	if h.webhooks == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "webhook processor not configured", Code: "not_implemented"})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error(), Code: "invalid_request"})
		return
	}
	res, err := h.webhooks.Process(r.Context(), raw, r.Header.Get("Stripe-Signature"))
	if err != nil {
		if errors.Is(err, payment.ErrInvalidWebhookSignature) || errors.Is(err, payment.ErrWebhookExpired) {
			writeJSON(w, http.StatusUnauthorized, errorBody{Error: err.Error(), Code: "invalid_signature"})
			return
		}
		writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error(), Code: "invalid_webhook"})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *handler) listFXRates(w http.ResponseWriter, _ *http.Request) {
	if h.fxSvc == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "fx service not configured", Code: "not_implemented"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rates": h.fxSvc.Rates()})
}

func (h *handler) convertFX(w http.ResponseWriter, r *http.Request) {
	if h.fxSvc == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "fx service not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		IdempotencyKey string `json:"idempotency_key"`
		FromAccountID  string `json:"from_account_id"`
		ToAccountID    string `json:"to_account_id"`
		Amount         int64  `json:"amount"`
	}
	if !decode(w, r, &body) {
		return
	}
	res, err := h.fxSvc.Convert(r.Context(), fx.ConvertRequest{
		IdempotencyKey: body.IdempotencyKey,
		FromAccountID:  body.FromAccountID,
		ToAccountID:    body.ToAccountID,
		Amount:         body.Amount,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"conversion": res})
}

func (h *handler) createRefund(w http.ResponseWriter, r *http.Request) {
	if h.disp == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dispute service not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		IdempotencyKey string `json:"idempotency_key"`
		OrderID        string `json:"order_id"`
		MerchantID     string `json:"merchant_id"`
		CustomerID     string `json:"customer_id"`
		Amount         int64  `json:"amount"`
		Reason         string `json:"reason"`
	}
	if !decode(w, r, &body) {
		return
	}
	ref, err := h.disp.Refund(r.Context(), disputes.RefundRequest{
		IdempotencyKey: body.IdempotencyKey,
		OrderID:        body.OrderID,
		MerchantID:     body.MerchantID,
		CustomerID:     body.CustomerID,
		Amount:         body.Amount,
		Reason:         body.Reason,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"refund": ref})
}

func (h *handler) openDispute(w http.ResponseWriter, r *http.Request) {
	if h.disp == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dispute service not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		IdempotencyKey string `json:"idempotency_key"`
		OrderID        string `json:"order_id"`
		MerchantID     string `json:"merchant_id"`
		CustomerID     string `json:"customer_id"`
		Amount         int64  `json:"amount"`
		Reason         string `json:"reason"`
	}
	if !decode(w, r, &body) {
		return
	}
	d, err := h.disp.OpenDispute(r.Context(), disputes.OpenDisputeRequest{
		IdempotencyKey: body.IdempotencyKey,
		OrderID:        body.OrderID,
		MerchantID:     body.MerchantID,
		CustomerID:     body.CustomerID,
		Amount:         body.Amount,
		Reason:         body.Reason,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"dispute": d})
}

func (h *handler) listDisputes(w http.ResponseWriter, r *http.Request) {
	if h.disp == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dispute service not configured", Code: "not_implemented"})
		return
	}
	items, err := h.disp.ListDisputes(r.Context(), 100)
	if err != nil {
		writeError(w, err)
		return
	}
	if items == nil {
		items = []disputes.Dispute{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"disputes": items})
}

func (h *handler) resolveDispute(w http.ResponseWriter, r *http.Request) {
	if h.disp == nil {
		writeJSON(w, http.StatusNotImplemented, errorBody{Error: "dispute service not configured", Code: "not_implemented"})
		return
	}
	var body struct {
		Outcome string `json:"outcome"`
	}
	if !decode(w, r, &body) {
		return
	}
	d, err := h.disp.ResolveDispute(r.Context(), r.PathValue("id"), body.Outcome)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dispute": d})
}

func (h *handler) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// decode reads a JSON request body into v, writing a 400 and returning false on
// malformed input so the caller can simply return.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error(), Code: "invalid_request"})
		return false
	}
	return true
}

// writeJSON encodes v as the response body with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// errorBody is the JSON shape returned for every error: a human-readable message
// and a stable machine code clients can switch on.
type errorBody struct {
	Error string            `json:"error"`
	Code  string            `json:"code"`
	Fraud *fraud.Assessment `json:"fraud,omitempty"`
}

// writeError maps a ledger error to its HTTP status and code and writes it.
func writeError(w http.ResponseWriter, err error) {
	status, code := statusForError(err)
	eb := errorBody{Error: err.Error(), Code: code}
	var fe *ledger.FraudError
	if errors.As(err, &fe) {
		eb.Fraud = &fe.Assessment
	}
	writeJSON(w, status, eb)
}

// statusForError translates ledger sentinel errors into an HTTP status and a
// stable error code. Unknown errors are treated as a 500 so a bug never leaks
// as a client error.
func statusForError(err error) (int, string) {
	switch {
	case errors.Is(err, ledger.ErrAccountNotFound):
		return http.StatusNotFound, "account_not_found"
	case errors.Is(err, ledger.ErrHoldNotFound):
		return http.StatusNotFound, "hold_not_found"
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		return http.StatusConflict, "idempotency_conflict"
	case errors.Is(err, ledger.ErrAccountExists):
		return http.StatusConflict, "account_exists"
	case errors.Is(err, ledger.ErrInvalidAmount):
		return http.StatusBadRequest, "invalid_amount"
	case errors.Is(err, ledger.ErrSameAccount):
		return http.StatusBadRequest, "same_account"
	case errors.Is(err, ledger.ErrMissingIdempotencyKey):
		return http.StatusBadRequest, "missing_idempotency_key"
	case errors.Is(err, ledger.ErrCurrencyMismatch):
		return http.StatusBadRequest, "currency_mismatch"
	case errors.Is(err, ledger.ErrTooFewPostings):
		return http.StatusBadRequest, "too_few_postings"
	case errors.Is(err, ledger.ErrZeroPosting):
		return http.StatusBadRequest, "zero_posting"
	case errors.Is(err, ledger.ErrDuplicateAccount):
		return http.StatusBadRequest, "duplicate_account"
	case errors.Is(err, ledger.ErrUnbalancedPostings):
		return http.StatusBadRequest, "unbalanced_postings"
	case errors.Is(err, ledger.ErrInsufficientFunds):
		return http.StatusBadRequest, "insufficient_funds"
	case errors.Is(err, ledger.ErrCaptureExceedsHold):
		return http.StatusBadRequest, "capture_exceeds_hold"
	case errors.Is(err, ledger.ErrHoldNotActive):
		return http.StatusBadRequest, "hold_not_active"
	case errors.Is(err, ledger.ErrHoldExpired):
		return http.StatusBadRequest, "hold_expired"
	case errors.Is(err, ledger.ErrFraudBlocked):
		return http.StatusForbidden, "fraud_blocked"
	case errors.Is(err, inventory.ErrItemNotFound):
		return http.StatusNotFound, "item_not_found"
	case errors.Is(err, inventory.ErrReservationNotFound):
		return http.StatusNotFound, "reservation_not_found"
	case errors.Is(err, inventory.ErrItemExists):
		return http.StatusConflict, "item_exists"
	case errors.Is(err, inventory.ErrIdempotencyConflict):
		return http.StatusConflict, "idempotency_conflict"
	case errors.Is(err, inventory.ErrInsufficientStock):
		return http.StatusBadRequest, "insufficient_stock"
	case errors.Is(err, inventory.ErrInvalidQuantity):
		return http.StatusBadRequest, "invalid_quantity"
	case errors.Is(err, inventory.ErrMissingSKU):
		return http.StatusBadRequest, "missing_sku"
	case errors.Is(err, inventory.ErrMissingIdempotencyKey):
		return http.StatusBadRequest, "missing_idempotency_key"
	case errors.Is(err, inventory.ErrReservationNotActive):
		return http.StatusBadRequest, "reservation_not_active"
	case errors.Is(err, inventory.ErrReservationExpired):
		return http.StatusBadRequest, "reservation_expired"
	case errors.Is(err, order.ErrOrderNotFound):
		return http.StatusNotFound, "order_not_found"
	case errors.Is(err, order.ErrIdempotencyConflict):
		return http.StatusConflict, "idempotency_conflict"
	case errors.Is(err, order.ErrMissingIdempotencyKey),
		errors.Is(err, order.ErrInvalidOrder):
		return http.StatusBadRequest, "invalid_order"
	case errors.Is(err, fx.ErrUnsupportedPair),
		errors.Is(err, fx.ErrSameCurrency),
		errors.Is(err, fx.ErrInvalidAmount),
		errors.Is(err, fx.ErrMissingIdempotency):
		return http.StatusBadRequest, "invalid_fx"
	case errors.Is(err, disputes.ErrDisputeNotFound):
		return http.StatusNotFound, "dispute_not_found"
	case errors.Is(err, disputes.ErrDisputeResolved),
		errors.Is(err, disputes.ErrInvalidOutcome),
		errors.Is(err, disputes.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_dispute"
	default:
		return http.StatusInternalServerError, "internal"
	}
}
