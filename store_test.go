package local

import (
	"bytes"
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

// must marks unexpected test errors at the originating call.
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
