package local

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
	"github.com/go-hypercube/go-hypercube/storage/storagetest"
)

// TestConformance exercises every operation through the portable contract.
func TestConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Store {
		t.Helper()
		server := httptest.NewUnstartedServer(nil)
		store, err := New(Options{Root: t.TempDir(), Signing: &SigningOptions{
			BaseURL:    "http://" + server.Listener.Addr().String() + "/files",
			SigningKey: bytes.Repeat([]byte{42}, 32),
		}})
		must(t, err)
		t.Cleanup(func() { must(t, store.Close()) })
		server.Config.Handler, err = store.Handler()
		must(t, err)
		server.Config.ReadTimeout = 10 * time.Second
		server.Config.WriteTimeout = 10 * time.Second
		server.Start()
		t.Cleanup(server.Close)
		return store
	})
}

// TestConformanceBadRequestRejection exercises the real local store while an
// HTTP boundary reports rejected grants as 400, as S3 providers may do.
func TestConformanceBadRequestRejection(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Store {
		t.Helper()
		server := httptest.NewUnstartedServer(nil)
		store, err := New(Options{Root: t.TempDir(), Signing: &SigningOptions{
			BaseURL:    "http://" + server.Listener.Addr().String() + "/files",
			SigningKey: bytes.Repeat([]byte{42}, 32),
		}})
		must(t, err)
		t.Cleanup(func() { must(t, store.Close()) })
		handler, err := store.Handler()
		must(t, err)
		server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handler.ServeHTTP(badRequestRejectionWriter{w}, r)
		})
		server.Config.ReadTimeout = 10 * time.Second
		server.Config.WriteTimeout = 10 * time.Second
		server.Start()
		t.Cleanup(server.Close)
		return store
	})
}

// badRequestRejectionWriter changes only the HTTP status of a real rejection.
type badRequestRejectionWriter struct {
	// ResponseWriter retains the real response headers and body.
	http.ResponseWriter
}

// WriteHeader preserves success and other failure statuses unchanged.
func (w badRequestRejectionWriter) WriteHeader(status int) {
	if status == http.StatusForbidden {
		status = http.StatusBadRequest
	}
	w.ResponseWriter.WriteHeader(status)
}

// must marks unexpected test errors at the originating call.
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
