package handlers

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/jetersen/lfsproxy/config"
)

func TestUpstreamTokenFileRotation(t *testing.T) {
	requests := make(chan string, 3)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Header.Get("Authorization")
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	handler := LFSHandler{
		config:      &config.Config{UpstreamTokenFile: tokenFile, UpstreamToken: "static"},
		upstreamURL: upstreamURL,
		metaClient:  upstream.Client(),
	}
	for _, token := range []string{"initial-token", "replacement-token"} {
		if err := os.WriteFile(tokenFile+".new", []byte(token+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tokenFile+".new", tokenFile); err != nil {
			t.Fatal(err)
		}
		_, status, _, err := handler.getFromUpstream(t.Context(), BatchRequest{}, "/objects/batch", nil)
		if err != nil || status != http.StatusUnauthorized {
			t.Fatalf("upstream request returned status %d, error %v", status, err)
		}
		if got := <-requests; got != "Bearer "+token {
			t.Errorf("authorization = %q, want Bearer %s", got, token)
		}
	}
	if err := os.Remove(tokenFile); err != nil {
		t.Fatal(err)
	}
	_, status, _, err := handler.getFromUpstream(t.Context(), BatchRequest{}, "/objects/batch", nil)
	if err == nil || status != http.StatusInternalServerError || len(requests) != 0 {
		t.Fatalf("missing token file returned status %d, error %v, upstream requests %d", status, err, len(requests))
	}
}
