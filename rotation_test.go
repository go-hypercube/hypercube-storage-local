package local

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/appkey"
	"github.com/go-hypercube/go-hypercube/storage"
)

// TestGrantRotation verifies retained grants across promotion and rejects retired keys.
func TestGrantRotation(t *testing.T) {
	oldKey := bytes.Repeat([]byte{1}, 32)
	newKey := bytes.Repeat([]byte{2}, 32)
	oldRing, err := appkey.New(oldKey)
	if err != nil {
		t.Fatal(err)
	}
	oldKeys, err := oldRing.Derive("storage-grants")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	first, err := New(Options{Root: root, Signing: &SigningOptions{BaseURL: "https://files.example/files", Keys: oldKeys}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = first.Put(t.Context(), "note", bytes.NewBufferString("hello"), storage.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	grant, err := first.SignGet(t.Context(), "note", storage.GetSignOptions{Expiry: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	for _, retain := range []bool{true, false} {
		ring, err := appkey.New(newKey)
		if retain {
			ring, err = appkey.New(newKey, oldKey)
		}
		if err != nil {
			t.Fatal(err)
		}
		keys, err := ring.Derive("storage-grants")
		if err != nil {
			t.Fatal(err)
		}
		disk, err := New(Options{Root: root, Signing: &SigningOptions{BaseURL: "https://files.example/files", Keys: keys}})
		if err != nil {
			t.Fatal(err)
		}
		h, err := disk.Handler()
		if err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequest(http.MethodGet, grant.URL, nil))
		want := http.StatusForbidden
		if retain {
			want = http.StatusOK
		}
		if response.Code != want {
			t.Fatalf("retain=%v status=%d want=%d", retain, response.Code, want)
		}
		fresh, err := disk.SignGet(t.Context(), "note", storage.GetSignOptions{Expiry: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		response = httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequest(http.MethodGet, fresh.URL, nil))
		if response.Code != 200 {
			t.Fatalf("new grant status %d", response.Code)
		}
		if err = disk.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
