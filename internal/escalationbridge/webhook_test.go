package escalationbridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAskWebhookPostsJSONAndRefusesRedirects(t *testing.T) {
	var receivedMethod, receivedType string
	var receivedBody []byte
	var redirectHits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		case "/elsewhere":
			redirectHits.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/fail":
			http.Error(w, "nope", http.StatusInternalServerError)
		default:
			receivedMethod = r.Method
			receivedType = r.Header.Get("Content-Type")
			receivedBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()

	if err := AskWebhook(context.Background(), server.URL+"/redirect", map[string]any{"q": 1}); err == nil {
		t.Fatal("AskWebhook followed a redirect")
	}
	if redirectHits.Load() != 0 {
		t.Fatalf("redirect target hits = %d, want 0", redirectHits.Load())
	}

	if err := AskWebhook(context.Background(), server.URL+"/fail", map[string]any{"q": 1}); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("AskWebhook(/fail) = %v, want error naming 500", err)
	}

	if err := AskWebhook(context.Background(), server.URL+"/ok", map[string]any{"q": 1}); err != nil {
		t.Fatalf("AskWebhook(/ok): %v", err)
	}
	if receivedMethod != http.MethodPost {
		t.Fatalf("method = %q, want POST", receivedMethod)
	}
	if receivedType != "application/json" {
		t.Fatalf("content-type = %q, want application/json", receivedType)
	}
	var body map[string]any
	if err := json.Unmarshal(receivedBody, &body); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, receivedBody)
	}
	if body["q"] != float64(1) {
		t.Fatalf("body = %#v", body)
	}
}

func TestAskWebhookTimesOutSlowEndpoint(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	err := askWebhook(context.Background(), server.URL+"/slow", map[string]any{"q": 1}, 100*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("askWebhook = %v, want timeout error", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("requests = %d, want 1", requests.Load())
	}
}

func TestAskWebhookHonorsCancelledContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := AskWebhook(ctx, server.URL+"/slow", map[string]any{"q": 1}); err == nil {
		t.Fatal("AskWebhook succeeded with cancelled context")
	}
}
