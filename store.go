// Package local implements filesystem-backed object storage for Hypercube.
package local

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/go-hypercube/go-hypercube/appkey"
	"github.com/go-hypercube/go-hypercube/storage"
)

// Options configures a single owner of a managed directory.
type Options struct {
	// Root is a dedicated directory created if necessary.
	Root string
	// Signing enables HTTP bearer grants when provided.
	Signing *SigningOptions
}

// SigningOptions configures the explicitly mounted HTTP handler.
type SigningOptions struct {
	// BaseURL is the fixed public HTTP(S) endpoint, including its mount path.
	BaseURL string
	// Keys contains purpose-derived active and retained grant keys.
	Keys appkey.Set
	// SigningKey supplies a standalone raw secret when Keys is absent. Do not set both.
	SigningKey []byte
	// MaxUploadBytes bounds each signed PUT including parts. Zero uses storage.MaxPartSize.
	MaxUploadBytes int64
}

// Store owns a root handle. Drain handlers, operations and readers before Close.
type Store struct {
	// root confines all internal filesystem operations.
	root *os.Root
	// mu protects published manifests, session reservations and closure.
	mu gate
	// records indexes immutable committed records by logical key.
	records map[string]record
	// sessions serializes transfers and changes to the same multipart upload.
	sessions map[string]gate
	// signing contains detached immutable HTTP configuration.
	signing *signer
	// pageKey authenticates root-specific continuation tokens.
	pageKey []byte
	// now supplies timestamps and enables deterministic expiry tests.
	now func() time.Time
	// closed records shutdown under mu.
	closed bool
}

// gate is a cancellable binary semaphore. An empty gate is available.
type gate chan struct{}

// lock acquires the gate unless the caller's context has ended.
func (g gate) lock(ctx context.Context) error {
	select {
	case g <- struct{}{}:
		if err := ctx.Err(); err != nil {
			g.unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unlock releases a held gate.
func (g gate) unlock() { <-g }

// acquire locks the store and checks its lifetime.
func (s *Store) acquire(ctx context.Context) error {
	if err := s.mu.lock(ctx); err != nil {
		return err
	}
	if s.closed {
		s.mu.unlock()
		return storage.ErrClosed
	}
	return nil
}

// New initializes the root and recovers committed objects and unfinished uploads.
func New(options Options) (*Store, error) {
	if options.Root == "" {
		return nil, fmt.Errorf("%w: missing root", storage.ErrInvalidOptions)
	}
	signing, err := newSigner(options.Signing)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(options.Root, 0o700); err != nil {
		return nil, fmt.Errorf("create storage root: %w", err)
	}
	root, err := os.OpenRoot(options.Root)
	if err != nil {
		return nil, fmt.Errorf("open storage root: %w", err)
	}
	s := &Store{
		root: root, mu: make(gate, 1), records: make(map[string]record),
		sessions: make(map[string]gate), now: time.Now, signing: signing,
	}
	if err = s.restore(); err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("recover storage root: %w", err)
	}
	return s, nil
}

// Close releases the directory handle and prevents new operations.
func (s *Store) Close() error {
	s.mu <- struct{}{}
	defer s.mu.unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.root.Close()
}

// randomID creates a filesystem-safe opaque generation or session identifier.
func randomID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}
