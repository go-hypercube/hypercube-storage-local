package local

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
)

// TestHTTPGrant checks exclusive expiry, signed part identity, required headers and streamed limits.
func TestHTTPGrant(t *testing.T) {
	ts := httptest.NewUnstartedServer(nil)
	key := make([]byte, 32)
	s := openStore(t, Options{Root: t.TempDir(), Signing: &SigningOptions{BaseURL: "http://" + ts.Listener.Addr().String() + "/files", SigningKey: key, MaxUploadBytes: 4}})
	var seconds atomic.Int64
	seconds.Store(1600000000)
	s.now = func() time.Time { return time.Unix(seconds.Load(), 0) }
	h, err := s.Handler()
	must(t, err)
	ts.Config.Handler = h
	ts.Config.ReadTimeout = 10 * time.Second
	ts.Config.WriteTimeout = 10 * time.Second
	ts.Start()
	t.Cleanup(ts.Close)
	// send exercises the real HTTP parser including chunked bodies.
	send := func(g storage.SignedRequest, body string, mutate func(*http.Request)) int {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, g.Method, g.URL, io.NopCloser(strings.NewReader(body)))
		must(t, err)
		req.Header = g.Headers.Clone()
		if mutate != nil {
			mutate(req)
		}
		resp, err := ts.Client().Do(req)
		must(t, err)
		defer func() { must(t, resp.Body.Close()) }()
		_, err = io.Copy(io.Discard, resp.Body)
		must(t, err)
		return resp.StatusCode
	}
	g, err := s.SignPut(t.Context(), "key", storage.PutSignOptions{Expiry: time.Second, PutOptions: storage.PutOptions{Metadata: map[string]string{"m": "some value"}}})
	must(t, err)
	key[0] = 7
	if got := send(g, "data", nil); got != http.StatusNoContent {
		t.Fatal(got)
	}
	if got := send(g, "plain", nil); got != http.StatusRequestEntityTooLarge {
		t.Fatal(got)
	}
	if got := send(g, "bad", func(r *http.Request) { r.Header.Del("X-Hypercube-Metadata") }); got != http.StatusForbidden {
		t.Fatal(got)
	}
	if got := send(g, "bad", func(r *http.Request) { r.Header.Add("Content-Type", "text/plain") }); got != http.StatusForbidden {
		t.Fatal(got)
	}
	seconds.Add(1)
	if got := send(g, "bad", nil); got != http.StatusForbidden {
		t.Fatal(got)
	}
	if fetch(t, s, "key") != "data" {
		t.Fatal("rejected request changed object")
	}
	u, err := s.BeginMultipart(t.Context(), "key", storage.PutOptions{})
	must(t, err)
	g, err = s.SignPart(t.Context(), u, 1, storage.PartSignOptions{Expiry: time.Minute})
	must(t, err)
	for _, change := range []func(*grant){
		func(g *grant) { g.Key += "b" }, func(g *grant) { g.Upload += "b" }, func(g *grant) { g.Part++ }, func(g *grant) { g.Expires = g.Expires.Add(time.Hour) },
	} {
		status := send(g, "bad", func(r *http.Request) {
			q := r.URL.Query()
			b, err := base64.RawURLEncoding.DecodeString(q.Get("grant"))
			must(t, err)
			var payload grant
			must(t, json.Unmarshal(b, &payload))
			change(&payload)
			b, err = json.Marshal(payload)
			must(t, err)
			q.Set("grant", base64.RawURLEncoding.EncodeToString(b))
			r.URL.RawQuery = q.Encode()
		})
		if status != http.StatusForbidden {
			t.Fatal(status)
		}
	}
	if got := send(g, "large", nil); got != http.StatusRequestEntityTooLarge {
		t.Fatal(got)
	}
	page, err := s.ListParts(t.Context(), u, storage.PartListOptions{})
	must(t, err)
	if len(page.Parts) != 0 {
		t.Fatal(page)
	}
}
