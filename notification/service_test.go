// Author: kevingeorge
package notification

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestService_WebhookAndLogDispatch(t *testing.T) {
	var gotSig, gotEvent string
	wh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Signature-SHA256")
		gotEvent = r.Header.Get("X-Event-Type")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer wh.Close()

	store := NewMemStore()
	svc := New(store, &WebhookDispatcher{URL: wh.URL, Secret: "whsec_test"}, ChannelWebhook, wh.URL)

	rec, err := svc.Notify(context.Background(), "ev-1", "ord-1", "order.confirmed", []byte(`{"id":"ord-1"}`))
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if rec.Status != StatusSent || gotSig == "" || gotEvent != "order.confirmed" {
		t.Fatalf("unexpected webhook result: rec=%+v sig=%q ev=%q", rec, gotSig, gotEvent)
	}

	list, err := svc.List(context.Background(), 10)
	if err != nil || len(list) != 1 {
		t.Fatalf("List: len=%d err=%v", len(list), err)
	}
}
