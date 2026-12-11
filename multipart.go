package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
)

// BeginMultipart persists a new session with its immutable object attributes.
func (s *Store) BeginMultipart(ctx context.Context, key string, opts storage.PutOptions) (storage.Upload, error) {
	if err := storage.ValidateKey(key); err != nil {
		return storage.Upload{}, err
	}
	opts, err := opts.Normalize()
	if err != nil {
		return storage.Upload{}, err
	}
	if err = s.acquire(ctx); err != nil {
		return storage.Upload{}, err
	}
	defer s.mu.unlock()
	id := randomID()
	r := s.edited(key)
	r.Uploads[id] = session{Options: opts, Active: s.now().UTC()}
	if err = s.save(ctx, r); err != nil {
		return storage.Upload{}, err
	}
	s.sessions[id] = make(gate, 1)
	return storage.Upload{Key: key, ID: id}, nil
}

// reserve locks a live session without blocking unrelated stream operations.
func (s *Store) reserve(ctx context.Context, upload storage.Upload) (gate, session, error) {
	if err := storage.ValidateUpload(upload); err != nil {
		return nil, session{}, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, session{}, err
	}
	_, ok := s.records[upload.Key].Uploads[upload.ID]
	g := s.sessions[upload.ID]
	s.mu.unlock()
	if !ok {
		return nil, session{}, storage.ErrUploadNotFound
	}
	if err := g.lock(ctx); err != nil {
		return nil, session{}, err
	}
	if err := s.acquire(ctx); err != nil {
		g.unlock()
		return nil, session{}, err
	}
	u, ok := s.records[upload.Key].Uploads[upload.ID]
	s.mu.unlock()
	if !ok {
		g.unlock()
		return nil, session{}, storage.ErrUploadNotFound
	}
	return g, u, nil
}

// putPart stages the body and atomically updates its part descriptor and last activity.
func (s *Store) putPart(ctx context.Context, upload storage.Upload, number int, body io.Reader) (string, error) {
	g, u, err := s.reserve(ctx, upload)
	if err != nil {
		return "", err
	}
	defer g.unlock()
	etag, n, err := s.putData(ctx, body)
	if err != nil {
		return "", err
	}
	if err = s.acquire(ctx); err != nil {
		s.discard(etag)
		return "", err
	}
	defer s.mu.unlock()
	old := u.Parts[number]
	u.Parts = maps.Clone(u.Parts)
	if u.Parts == nil {
		u.Parts = make(map[int]storage.PartInfo)
	}
	u.Parts[number] = storage.PartInfo{Number: number, Size: n, ETag: etag}
	u.Active = s.now().UTC()
	r := s.edited(upload.Key)
	r.Uploads[upload.ID] = u
	if err = s.save(ctx, r); err != nil {
		s.discard(etag)
		return "", err
	}
	if old.ETag != "" {
		s.discard(old.ETag)
	}
	return etag, nil
}

// assemble streams validated, reserved parts through a single destination descriptor.
func (s *Store) assemble(ctx context.Context, u session, parts []storage.CompletedPart) (string, int64, error) {
	for i, p := range parts {
		info, ok := u.Parts[p.Number]
		if !ok || info.ETag != p.ETag || (i < len(parts)-1 && info.Size < storage.MinPartSize) {
			return "", 0, storage.ErrInvalidPart
		}
	}
	return s.stage(ctx, func(w io.Writer) (int64, error) {
		var total int64
		for _, p := range parts {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			f, err := s.root.Open(dataPath(p.ETag))
			if err != nil {
				return 0, fmt.Errorf("open part %d: %w", p.Number, err)
			}
			n, err := io.Copy(w, contextReader{ctx, f})
			closeErr := f.Close()
			if err != nil {
				return 0, err
			}
			if closeErr != nil {
				return 0, closeErr
			}
			if n != u.Parts[p.Number].Size {
				return 0, io.ErrUnexpectedEOF
			}
			total += n
		}
		return total, nil
	})
}

// CompleteMultipart publishes the object and ends its session in the same manifest change.
func (s *Store) CompleteMultipart(ctx context.Context, upload storage.Upload, parts []storage.CompletedPart) (storage.ObjectInfo, error) {
	if err := storage.ValidateCompletedParts(parts); err != nil {
		return storage.ObjectInfo{}, err
	}
	g, u, err := s.reserve(ctx, upload)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	defer g.unlock()
	etag, n, err := s.assemble(ctx, u, parts)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	if err = s.acquire(ctx); err != nil {
		s.discard(etag)
		return storage.ObjectInfo{}, err
	}
	defer s.mu.unlock()
	r := s.edited(upload.Key)
	delete(r.Uploads, upload.ID)
	info, err := s.publish(ctx, r, upload.Key, u.Options, etag, n)
	if err == nil {
		s.forget(upload.ID, u)
	}
	return info, err
}

// forget reclaims part files after the session's removal has committed.
func (s *Store) forget(id string, u session) {
	delete(s.sessions, id)
	for _, p := range u.Parts {
		s.discard(p.ETag)
	}
}

// end removes a session under the store gate, retaining any committed object.
func (s *Store) end(ctx context.Context, upload storage.Upload, u session) error {
	r := s.edited(upload.Key)
	delete(r.Uploads, upload.ID)
	if err := s.save(ctx, r); err != nil {
		return err
	}
	s.forget(upload.ID, u)
	return nil
}

// AbortMultipart waits for outstanding writes and idempotently discards an upload.
func (s *Store) AbortMultipart(ctx context.Context, upload storage.Upload) error {
	g, u, err := s.reserve(ctx, upload)
	if errors.Is(err, storage.ErrUploadNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer g.unlock()
	if err = s.acquire(ctx); err != nil {
		return err
	}
	defer s.mu.unlock()
	return s.end(ctx, upload, u)
}

// PruneMultipart removes sessions idle since before the cutoff, skipping active transfers.
func (s *Store) PruneMultipart(ctx context.Context, before time.Time) (int, error) {
	if err := s.acquire(ctx); err != nil {
		return 0, err
	}
	defer s.mu.unlock()
	count := 0
	for key, r := range s.records {
		for id, u := range r.Uploads {
			if err := ctx.Err(); err != nil {
				return count, err
			}
			if !u.Active.Before(before) {
				continue
			}
			g := s.sessions[id]
			select {
			case g <- struct{}{}:
				err := s.end(ctx, storage.Upload{Key: key, ID: id}, u)
				g.unlock()
				if err != nil {
					return count, err
				}
				count++
			default:
			}
		}
	}
	return count, ctx.Err()
}
