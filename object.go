package local

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/go-hypercube/go-hypercube/storage"
)

// contextReader checks cancellation between bounded reads without owning the source.
type contextReader struct {
	// ctx controls this stream's lifetime.
	ctx context.Context
	// src supplies the next block.
	src io.Reader
}

// Read checks the operation context before accessing the underlying stream.
func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}

// reader owns an open descriptor for an immutable generation.
type reader struct {
	// contextReader streams bytes with cancellation.
	contextReader
	// file is the open descriptor retained across replacements.
	file *os.File
	// info holds the attributes captured at open.
	info storage.ObjectInfo
}

// Close releases this reader's descriptor.
func (r *reader) Close() error { return r.file.Close() }

// Info returns detached attributes of the opened generation.
func (r *reader) Info() storage.ObjectInfo { return r.info.Clone() }

// Seek enables range delivery through http.ServeContent.
func (r *reader) Seek(offset int64, whence int) (int64, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.file.Seek(offset, whence)
}

// stage streams a generation and returns its size and identity after successful closure.
func (s *Store) stage(ctx context.Context, write func(io.Writer) (int64, error)) (string, int64, error) {
	f, etag, err := s.newData()
	if err != nil {
		return "", 0, err
	}
	n, err := write(f)
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		s.discard(etag)
		return "", 0, fmt.Errorf("stage generation: %w", err)
	}
	return etag, n, nil
}

// putData streams an object or part without closing its caller-owned source.
func (s *Store) putData(ctx context.Context, body io.Reader) (string, int64, error) {
	return s.stage(ctx, func(w io.Writer) (int64, error) { return io.Copy(w, contextReader{ctx, body}) })
}

// Put stores a complete stream and its attributes with one manifest replacement.
func (s *Store) Put(ctx context.Context, key string, body io.Reader, options storage.PutOptions) (storage.ObjectInfo, error) {
	if err := storage.ValidateKey(key); err != nil {
		return storage.ObjectInfo{}, err
	}
	options, err := options.Normalize()
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	if body == nil {
		return storage.ObjectInfo{}, storage.ErrInvalidOptions
	}
	if err = s.acquire(ctx); err != nil {
		return storage.ObjectInfo{}, err
	}
	s.mu.unlock()
	etag, n, err := s.putData(ctx, body)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	if err = s.acquire(ctx); err != nil {
		s.discard(etag)
		return storage.ObjectInfo{}, err
	}
	defer s.mu.unlock()
	return s.publish(ctx, s.records[key], key, options, etag, n)
}

// publish installs a staged generation under the store gate, reclaiming obsolete data.
func (s *Store) publish(ctx context.Context, r record, key string, opts storage.PutOptions, etag string, n int64) (storage.ObjectInfo, error) {
	old := r.Object
	info := storage.ObjectInfo{Key: key, ContentType: opts.ContentType, Metadata: opts.Metadata, ETag: etag, Size: n, LastModified: s.now().UTC()}
	r.Key = key
	r.Object = &info
	if err := s.save(ctx, r); err != nil {
		s.discard(etag)
		return storage.ObjectInfo{}, err
	}
	if old != nil {
		s.discard(old.ETag)
	}
	return info.Clone(), nil
}

// Open pins a committed generation until the returned reader is closed.
func (s *Store) Open(ctx context.Context, key string) (storage.Reader, error) {
	r, err := s.open(ctx, key)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// open returns a seekable reader for internal HTTP range serving.
func (s *Store) open(ctx context.Context, key string) (*reader, error) {
	if err := storage.ValidateKey(key); err != nil {
		return nil, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.mu.unlock()
	obj := s.records[key].Object
	if obj == nil {
		return nil, storage.ErrNotFound
	}
	f, err := s.root.Open(dataPath(obj.ETag))
	if err != nil {
		return nil, fmt.Errorf("open generation: %w", err)
	}
	return &reader{contextReader: contextReader{ctx, f}, file: f, info: *obj}, nil
}

// Stat returns detached attributes of the current object.
func (s *Store) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if err := storage.ValidateKey(key); err != nil {
		return storage.ObjectInfo{}, err
	}
	if err := s.acquire(ctx); err != nil {
		return storage.ObjectInfo{}, err
	}
	defer s.mu.unlock()
	if obj := s.records[key].Object; obj != nil {
		return obj.Clone(), nil
	}
	return storage.ObjectInfo{}, storage.ErrNotFound
}

// Delete removes the committed generation and preserves incomplete uploads.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := storage.ValidateKey(key); err != nil {
		return err
	}
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.mu.unlock()
	r := s.records[key]
	old := r.Object
	if old == nil {
		return nil
	}
	r.Object = nil
	if err := s.save(ctx, r); err != nil {
		return err
	}
	s.discard(old.ETag)
	return nil
}

// Copy streams the opened source generation to the destination preserving attributes.
func (s *Store) Copy(ctx context.Context, source, destination string) (storage.ObjectInfo, error) {
	if source == destination {
		return s.Stat(ctx, source)
	}
	if err := storage.ValidateKey(destination); err != nil {
		return storage.ObjectInfo{}, err
	}
	r, err := s.open(ctx, source)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	defer func() { _ = r.Close() }()
	return s.Put(ctx, destination, r, storage.PutOptions{ContentType: r.info.ContentType, Metadata: r.info.Metadata})
}
