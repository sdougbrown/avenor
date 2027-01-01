package bridge

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestPublishRequiresSessionWhenAmbiguous(t *testing.T) {
	h, _ := startDSH(t, nil)
	h.call("session.bind", bindA)
	h.call("session.bind", `{"session_id":"bob"}`)
	h.rpc(2, "session.activity", `{"status":"running"}`)
	h.expect("2", -32602)
}

func TestPublishFailsOnTransientErrorAndRefusesInvalidTitle(t *testing.T) {
	var mode atomic.Value
	mode.Store("fail")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/register":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(body)
		case "/session_name":
			if mode.Load().(string) == "fail" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, `{"code":"invalid_name"}`)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()
	h := topLevel(t, srv.URL)
	bindCentralOnly(h, bindA)

	h.rpc(2, "session.harness_name", `{"session_id":"alice","title":"first"}`)
	if notice := h.notification("bridge.notice"); notice["code"] == "" {
		t.Fatalf("missing publication notice: %#v", notice)
	}
	failed := h.expect("2", 0).Result.(map[string]any)
	if failed["ok"] != false {
		t.Fatalf("transient publish result ok = %#v, want false", failed["ok"])
	}
	if msg, _ := failed["error"].(string); msg == "" {
		t.Fatalf("transient publish result missing error: %#v", failed)
	}
	if failed["refused"] == true {
		t.Fatalf("transient publish marked refused: %#v", failed)
	}

	mode.Store("refuse")
	refused := h.call("session.harness_name", `{"session_id":"alice","title":"second"}`)
	if refused["refused"] != true {
		t.Fatalf("invalid_name publish refused = %#v, want true", refused["refused"])
	}
}
