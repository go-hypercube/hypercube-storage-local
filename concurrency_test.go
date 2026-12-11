package local

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
)

// blockedPart signals that a session is reserved and waits for test-controlled input.
type blockedPart struct {
	// entered reports the first read.
	entered chan struct{}
	// resume releases the transfer.
	resume chan struct{}
	// ctx permits bounded shutdown even when the test fails.
	ctx context.Context
}

// Read signals arrival and returns one final block upon release.
func (b blockedPart) Read(p []byte) (int, error) {
	close(b.entered)
	select {
	case <-b.resume:
		return copy(p, "replacement"), io.EOF
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
}

// TestActivePart coordinates real part writes with abort, completion, prune and cancellation.
func TestActivePart(t *testing.T) {
	for _, op := range []string{"abort", "complete"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			s := openStore(t, Options{Root: t.TempDir()})
			_, err := s.Put(ctx, "obj", strings.NewReader("stable"), storage.PutOptions{})
			must(t, err)
			upload, err := s.BeginMultipart(ctx, "obj", storage.PutOptions{})
			must(t, err)
			old, err := s.putPart(ctx, upload, 1, strings.NewReader("original"))
			must(t, err)
			b := blockedPart{make(chan struct{}), make(chan struct{}), ctx}
			wrote := make(chan error, 1)
			go func() { _, err := s.putPart(ctx, upload, 1, b); wrote <- err }()
			select {
			case <-b.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waiting, cancelWait := context.WithCancel(ctx)
			cancelWait()
			if err = s.AbortMultipart(waiting, upload); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			count, err := s.PruneMultipart(ctx, time.Now().Add(time.Hour))
			must(t, err)
			if count != 0 {
				t.Fatal("pruned an active part")
			}
			done := make(chan error, 1)
			go func() {
				if op == "abort" {
					done <- s.AbortMultipart(ctx, upload)
					return
				}
				_, err := s.CompleteMultipart(ctx, upload, []storage.CompletedPart{{Number: 1, ETag: old}})
				done <- err
			}()
			close(b.resume)
			must(t, <-wrote)
			err = <-done
			if op == "abort" {
				must(t, err)
			} else if !errors.Is(err, storage.ErrInvalidPart) {
				t.Fatalf("accepted superseded part: %v", err)
			}
			if got := fetch(t, s, "obj"); got != "stable" {
				t.Fatal(got)
			}
		})
	}
}

// TestPruneActivity distinguishes accepted parts from listing and signing activity.
func TestPruneActivity(t *testing.T) {
	s := openStore(t, Options{Root: t.TempDir(), Signing: &SigningOptions{BaseURL: "https://store.example/files", SigningKey: make([]byte, 32)}})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	ctx := t.Context()
	a, err := s.BeginMultipart(ctx, "key", storage.PutOptions{})
	must(t, err)
	b, err := s.BeginMultipart(ctx, "key", storage.PutOptions{})
	must(t, err)
	now = now.Add(time.Hour)
	_, err = s.SignPart(ctx, a, 1, storage.PartSignOptions{Expiry: time.Second})
	must(t, err)
	_, err = s.ListParts(ctx, a, storage.PartListOptions{})
	must(t, err)
	tag, err := s.putPart(ctx, b, 1, strings.NewReader("keep"))
	must(t, err)
	count, err := s.PruneMultipart(ctx, now)
	must(t, err)
	if count != 1 {
		t.Fatal(count)
	}
	if _, err = s.ListParts(ctx, a, storage.PartListOptions{}); !errors.Is(err, storage.ErrUploadNotFound) {
		t.Fatal(err)
	}
	_, err = s.CompleteMultipart(ctx, b, []storage.CompletedPart{{Number: 1, ETag: tag}})
	must(t, err)
	count, err = s.PruneMultipart(ctx, now.Add(time.Hour))
	must(t, err)
	if count != 0 || fetch(t, s, "key") != "keep" {
		t.Fatal(count)
	}
}

// TestCancelWaitingForSession confirms cancellation can interrupt an already queued operation.
func TestCancelWaitingForSession(t *testing.T) {
	s := openStore(t, Options{Root: t.TempDir()})
	u, err := s.BeginMultipart(t.Context(), "key", storage.PutOptions{})
	must(t, err)
	g, _, err := s.reserve(t.Context(), u)
	must(t, err)
	defer g.unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// The context reports when the waiter selects on Done.
	observed := &observedContext{Context: ctx, waiting: make(chan struct{}, 2)}
	ended := make(chan error, 1)
	go func() { ended <- s.AbortMultipart(observed, u) }()
	// reserve selects once for the store and once for the held session.
	for range 2 {
		select {
		case <-observed.waiting:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	if err = <-ended; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// observedContext signals gate waits while retaining the underlying cancellation semantics.
type observedContext struct {
	// Context controls cancellation and deadline.
	context.Context
	// waiting records a bounded number of gate projections.
	waiting chan struct{}
}

// Done signals the test before supplying its cancellation channel.
func (c *observedContext) Done() <-chan struct{} {
	select {
	case c.waiting <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

// TestAbortEmptyUploadID confirms a missing ID is idempotent and leaves other sessions intact.
func TestAbortEmptyUploadID(t *testing.T) {
	s := openStore(t, Options{Root: t.TempDir()})
	u, err := s.BeginMultipart(t.Context(), "key", storage.PutOptions{})
	must(t, err)
	must(t, s.AbortMultipart(t.Context(), storage.Upload{Key: u.Key}))
	_, err = s.ListParts(t.Context(), u, storage.PartListOptions{})
	must(t, err)
}
