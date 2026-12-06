package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
)

func TestDialLiveRefusesRedirects(t *testing.T) {
	var upgraded bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgraded = true
		c, err := websocket.Accept(w, r, nil)
		if err == nil {
			_ = c.CloseNow()
		}
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/v1/live", http.StatusFound)
	}))
	defer redirect.Close()

	_, err := dialLive(t.Context(), "ws"+strings.TrimPrefix(redirect.URL, "http")+"/v1/live", "http://localhost:5173")
	if err == nil || !strings.Contains(err.Error(), "not following a redirect") {
		t.Errorf("dialLive through a redirect: err = %v, want a refused redirect", err)
	}
	if upgraded {
		t.Error("the redirect's target was reached")
	}

	// Without a redirect, the feed opens and sends the Origin given.
	var gotOrigin string
	direct := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotOrigin = r.Header.Get("Origin")
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err == nil {
			_ = c.CloseNow()
		}
	}))
	defer direct.Close()
	ws, err := dialLive(t.Context(), "ws"+strings.TrimPrefix(direct.URL, "http")+"/v1/live", "http://localhost:5173")
	if err != nil {
		t.Fatalf("dialLive: %v", err)
	}
	_ = ws.CloseNow()
	if gotOrigin != "http://localhost:5173" {
		t.Errorf("Origin = %q, want http://localhost:5173", gotOrigin)
	}
}
