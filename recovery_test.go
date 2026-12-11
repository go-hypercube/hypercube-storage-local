package local

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
)

// openStore registers a single test-owned store for shutdown.
func openStore(t *testing.T, opts Options) *Store {
	t.Helper()
	s, err := New(opts)
	must(t, err)
	t.Cleanup(func() { must(t, s.Close()) })
	return s
}

// fetch checks all bytes of a single committed generation.
func fetch(t *testing.T, s *Store, key string) string {
	t.Helper()
	r, err := s.Open(t.Context(), key)
	must(t, err)
	defer func() { must(t, r.Close()) }()
	b, err := io.ReadAll(r)
	must(t, err)
	return string(b)
}

// TestReopen checks attributes, publication, continuation, orphan cleanup, and resumability.
func TestReopen(t *testing.T) {
	root := t.TempDir()
	opts := Options{Root: root}
	s := openStore(t, opts)
	ctx := t.Context()
	attrs := storage.PutOptions{ContentType: "text/plain", Metadata: map[string]string{"owner": "me"}}
	stable, err := s.Put(ctx, "a", strings.NewReader("stable"), attrs)
	must(t, err)
	_, err = s.Put(ctx, "b", strings.NewReader("other"), attrs)
	must(t, err)
	active, err := s.BeginMultipart(ctx, "a", attrs)
	must(t, err)
	etag, err := s.putPart(ctx, active, 1, strings.NewReader("done"))
	must(t, err)
	token, err := s.List(ctx, storage.ListOptions{Limit: 1})
	must(t, err)
	must(t, s.Close())
	orphan := filepath.Join(root, "data", randomID())
	must(t, os.WriteFile(orphan, []byte("orphan"), 0o600))
	s = openStore(t, opts)
	if _, err = os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("uncollected generation: %v", err)
	}
	restored, err := s.Stat(ctx, "a")
	must(t, err)
	if restored.ETag != stable.ETag || restored.Metadata["owner"] != "me" || fetch(t, s, "a") != "stable" {
		t.Fatal(restored)
	}
	next, err := s.List(ctx, storage.ListOptions{Limit: 1, Token: token.NextToken})
	must(t, err)
	if len(next.Objects) != 1 || next.Objects[0].Key != "b" {
		t.Fatal(next)
	}
	parts, err := s.ListParts(ctx, active, storage.PartListOptions{})
	must(t, err)
	if len(parts.Parts) != 1 || parts.Parts[0].ETag != etag {
		t.Fatal(parts)
	}
	info, err := s.CompleteMultipart(ctx, active, []storage.CompletedPart{{Number: 1, ETag: etag}})
	must(t, err)
	must(t, s.Close())
	s = openStore(t, opts)
	if _, err = s.ListParts(ctx, active, storage.PartListOptions{}); !errors.Is(err, storage.ErrUploadNotFound) {
		t.Fatal(err)
	}
	if fetch(t, s, "a") != "done" || info.Metadata["owner"] != "me" || info.ContentType != "text/plain" {
		t.Fatal(info)
	}
}

// TestConfinement verifies an external symlink cannot redirect data writes.
func TestConfinement(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	s := openStore(t, Options{Root: root})
	data := filepath.Join(root, "data")
	must(t, os.Rename(data, data+"-original"))
	must(t, os.Symlink(outside, data))
	_, err := s.Put(t.Context(), "valid/key", strings.NewReader("body"), storage.PutOptions{})
	if err == nil {
		t.Fatal("external data directory accepted")
	}
	entries, err := os.ReadDir(outside)
	must(t, err)
	if len(entries) != 0 {
		t.Fatal("external file created")
	}
}

// TestReaderLifetime checks errors, cancellation and detached metadata.
func TestReaderLifetime(t *testing.T) {
	s := openStore(t, Options{Root: t.TempDir()})
	r, err := s.Open(t.Context(), "missing")
	if !errors.Is(err, storage.ErrNotFound) || r != nil {
		t.Fatalf("missing reader %v, error %v", r, err)
	}
	_, err = s.Put(t.Context(), "object", strings.NewReader("value"), storage.PutOptions{Metadata: map[string]string{"name": "first"}})
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	r, err = s.Open(ctx, "object")
	must(t, err)
	defer func() { must(t, r.Close()) }()
	r.Info().Metadata["name"] = "changed"
	if r.Info().Metadata["name"] != "first" {
		t.Fatal("shared metadata")
	}
	cancel()
	_, err = r.Read(make([]byte, 64))
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	must(t, s.Close())
	if _, err = s.Stat(t.Context(), "object"); !errors.Is(err, storage.ErrClosed) {
		t.Fatal(err)
	}
}

// TestManifestFailure verifies existing data and accepted parts survive failed publication.
func TestManifestFailure(t *testing.T) {
	s := openStore(t, Options{Root: t.TempDir()})
	ctx := t.Context()
	_, err := s.Put(ctx, "key", strings.NewReader("original"), storage.PutOptions{})
	must(t, err)
	u, err := s.BeginMultipart(ctx, "key", storage.PutOptions{})
	must(t, err)
	tag, err := s.putPart(ctx, u, 1, strings.NewReader("new"))
	must(t, err)
	must(t, s.root.Rename("pending", "pending-away"))
	_, err = s.CompleteMultipart(ctx, u, []storage.CompletedPart{{Number: 1, ETag: tag}})
	if err == nil {
		t.Fatal("completion succeeded without manifest staging")
	}
	if _, err = s.putPart(ctx, u, 1, strings.NewReader("wrong")); err == nil {
		t.Fatal("part publication succeeded")
	}
	if got := fetch(t, s, "key"); got != "original" {
		t.Fatal(got)
	}
	must(t, s.root.Rename("pending-away", "pending"))
	_, err = s.CompleteMultipart(ctx, u, []storage.CompletedPart{{Number: 1, ETag: tag}})
	must(t, err)
	if got := fetch(t, s, "key"); got != "new" {
		t.Fatal(got)
	}
}

// TestSigningConfiguration rejects invalid limits and unavailable signing capability.
func TestSigningConfiguration(t *testing.T) {
	key := make([]byte, 32)
	for _, o := range []SigningOptions{
		{BaseURL: "https://host/grants", SigningKey: key[:31]},
		{BaseURL: "/relative", SigningKey: key},
		{BaseURL: "https://user@example.com/path", SigningKey: key},
		{BaseURL: "https://host/path?extra=1", SigningKey: key},
		{BaseURL: "https://host//", SigningKey: key},
		{BaseURL: "https://host/grants", SigningKey: key, MaxUploadBytes: -1},
		{BaseURL: "https://host/grants", SigningKey: key, MaxUploadBytes: storage.MaxPartSize + 1},
	} {
		_, err := New(Options{Root: t.TempDir(), Signing: &o})
		if !errors.Is(err, storage.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	s := openStore(t, Options{Root: t.TempDir()})
	if _, err := s.Handler(); !errors.Is(err, storage.ErrSigningUnavailable) {
		t.Fatal(err)
	}
	if _, err := s.SignGet(t.Context(), "key", storage.GetSignOptions{Expiry: time.Second}); !errors.Is(err, storage.ErrSigningUnavailable) {
		t.Fatal(err)
	}
}

// TestPaginationKeyType rejects redirected key files before accepting their contents.
func TestPaginationKeyType(t *testing.T) {
	root := t.TempDir()
	s := openStore(t, Options{Root: root})
	must(t, s.Close())
	name := filepath.Join(root, "pagination-key")
	must(t, os.Rename(name, name+"-original"))
	must(t, os.Symlink("pagination-key-original", name))
	got, err := New(Options{Root: root})
	if err == nil {
		must(t, got.Close())
		t.Fatal("accepted a nonregular pagination key")
	}
}

// TestBadReferenceStopsCollection keeps recoverable data when a manifest is inconsistent.
func TestBadReferenceStopsCollection(t *testing.T) {
	t.Run("invalid generation", func(t *testing.T) {
		checkDamagedManifest(t, func(r *record) { r.Object.ETag = `"broken"` })
	})
	t.Run("key only", func(t *testing.T) {
		checkDamagedManifest(t, func(r *record) { r.Object = nil })
	})
}

// checkDamagedManifest verifies that recovery stops before it can reclaim committed bytes.
func checkDamagedManifest(t *testing.T, damage func(*record)) {
	t.Helper()
	root := t.TempDir()
	s := openStore(t, Options{Root: root})
	data, err := s.Put(t.Context(), "key", strings.NewReader("keep"), storage.PutOptions{})
	must(t, err)
	must(t, s.Close())
	path := filepath.Join(root, manifestPath("key"))
	raw, err := os.ReadFile(path)
	must(t, err)
	var manifest record
	must(t, json.Unmarshal(raw, &manifest))
	damage(&manifest)
	raw, err = json.Marshal(manifest)
	must(t, err)
	must(t, os.WriteFile(path, raw, 0o600))
	restored, err := New(Options{Root: root})
	if err == nil {
		must(t, restored.Close())
		t.Error("opened inconsistent manifest")
	}
	raw, err = os.ReadFile(filepath.Join(root, dataPath(data.ETag)))
	must(t, err)
	if string(raw) != "keep" {
		t.Fatal("discarded data during failed recovery")
	}
}
