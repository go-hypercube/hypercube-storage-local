package local

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"strings"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
)

// record is the atomic publication unit for a key, including completion of its uploads.
type record struct {
	// Key is the logical name represented by the manifest hash.
	Key string
	// Object describes a committed immutable generation, when present.
	Object *storage.ObjectInfo `json:",omitempty"`
	// Uploads contains resumable sessions, indexed by their random identifiers.
	Uploads map[string]session `json:",omitempty"`
}

// session persists one upload's options, activity and accepted part generations.
type session struct {
	// Options are fixed at initiation.
	Options storage.PutOptions
	// Active is the last accepted write or initiation time.
	Active time.Time
	// Parts maps part numbers to immutable generation descriptors.
	Parts map[int]storage.PartInfo `json:",omitempty"`
}

// manifestPath hashes keys so nesting and platform path restrictions are immaterial.
func manifestPath(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "manifests/" + hex.EncodeToString(sum[:])
}

// dataPath translates a quoted local generation ETag to its immutable file.
func dataPath(etag string) string { return "data/" + strings.Trim(etag, `"`) }

// edited returns a private copy of the manifest's upload index under the store gate.
func (s *Store) edited(key string) record {
	r := s.records[key]
	r.Key = key
	r.Uploads = maps.Clone(r.Uploads)
	if r.Uploads == nil {
		r.Uploads = make(map[string]session)
	}
	return r
}

// save publishes one complete manifest under the store gate, then updates its index.
func (s *Store) save(ctx context.Context, r record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path := manifestPath(r.Key)
	if r.Object == nil && len(r.Uploads) == 0 {
		if err := s.root.Remove(path); err != nil {
			return fmt.Errorf("remove manifest: %w", err)
		}
		delete(s.records, r.Key)
		return nil
	}
	bytes, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("encode manifest: %w", err)
	}
	tmp := "pending/" + randomID()
	if err = s.root.WriteFile(tmp, bytes, 0o600); err != nil {
		_ = s.root.Remove(tmp)
		return fmt.Errorf("stage manifest: %w", err)
	}
	defer func() { _ = s.root.Remove(tmp) }()
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = s.root.Rename(tmp, path); err != nil {
		return fmt.Errorf("publish manifest: %w", err)
	}
	s.records[r.Key] = r
	return nil
}

// restore rebuilds indexes before collecting generations left by interrupted operations.
func (s *Store) restore() error {
	for _, dir := range []string{"manifests", "data", "pending"} {
		if err := s.root.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		info, err := s.root.Lstat(dir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("invalid managed directory %s", dir)
		}
	}
	if err := s.loadPageKey(); err != nil {
		return err
	}
	entries, err := fs.ReadDir(s.root.FS(), "manifests")
	if err != nil {
		return err
	}
	live := map[string]bool{}
	for _, entry := range entries {
		path := "manifests/" + entry.Name()
		if !entry.Type().IsRegular() {
			return fmt.Errorf("invalid manifest file %s", path)
		}
		data, err := s.root.ReadFile(path)
		if err != nil {
			return err
		}
		var r record
		if err = json.Unmarshal(data, &r); err != nil {
			return fmt.Errorf("decode %s: %w", path, err)
		}
		if err = storage.ValidateKey(r.Key); err != nil || path != manifestPath(r.Key) {
			return fmt.Errorf("invalid manifest %s", path)
		}
		if r.Object == nil && len(r.Uploads) == 0 {
			return fmt.Errorf("empty manifest %s", path)
		}
		if r.Object != nil {
			if r.Object.Key != r.Key {
				return fmt.Errorf("mismatched object in %s", path)
			}
			if err = s.retain(live, r.Object.ETag, r.Object.Size); err != nil {
				return fmt.Errorf("object in %s: %w", path, err)
			}
		}
		for id, u := range r.Uploads {
			if _, duplicate := s.sessions[id]; duplicate {
				return fmt.Errorf("duplicate session in %s", path)
			}
			s.sessions[id] = make(gate, 1)
			for number, p := range u.Parts {
				if number != p.Number || storage.ValidatePartNumber(number) != nil || p.Size > storage.MaxPartSize {
					return fmt.Errorf("invalid part in %s", path)
				}
				if err = s.retain(live, p.ETag, p.Size); err != nil {
					return fmt.Errorf("part in %s: %w", path, err)
				}
			}
		}
		s.records[r.Key] = r
	}
	for _, dir := range []string{"pending", "data"} {
		entries, err = fs.ReadDir(s.root.FS(), dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			path := dir + "/" + entry.Name()
			if !live[path] {
				if err = s.root.Remove(path); err != nil {
					return fmt.Errorf("remove unused %s: %w", path, err)
				}
			}
		}
	}
	return nil
}

// retain validates each immutable file before orphan collection is allowed to run.
func (s *Store) retain(live map[string]bool, etag string, size int64) error {
	if len(etag) != 34 || etag[0] != '"' || etag[len(etag)-1] != '"' {
		return fmt.Errorf("invalid generation identifier")
	}
	if _, err := hex.DecodeString(etag[1 : len(etag)-1]); err != nil {
		return fmt.Errorf("invalid generation identifier: %w", err)
	}
	path := dataPath(etag)
	if live[path] {
		return fmt.Errorf("duplicate reference to %s", path)
	}
	info, err := s.root.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return fmt.Errorf("inconsistent generation %s", path)
	}
	live[path] = true
	return nil
}

// loadPageKey preserves the store identity used by continuation tokens across restarts.
func (s *Store) loadPageKey() error {
	const name = "pagination-key"
	var key []byte
	info, err := s.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		key = make([]byte, 32)
		rand.Read(key)
		tmp := "pending/" + randomID()
		if err = s.root.WriteFile(tmp, key, 0o600); err != nil {
			return err
		}
		if err = s.root.Rename(tmp, name); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		if !info.Mode().IsRegular() || info.Size() != 32 {
			return fmt.Errorf("invalid pagination key file")
		}
		f, err := s.root.Open(name)
		if err != nil {
			return err
		}
		key, err = io.ReadAll(io.LimitReader(f, 33))
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	if len(key) != 32 {
		return fmt.Errorf("invalid pagination key")
	}
	s.pageKey = key
	return nil
}

// discard reclaims an unreferenced file. Startup retries interrupted or failed cleanup.
func (s *Store) discard(etag string) { _ = s.root.Remove(dataPath(etag)) }

// newData exclusively creates an unpublished immutable generation.
func (s *Store) newData() (*os.File, string, error) {
	etag := `"` + randomID() + `"`
	f, err := s.root.OpenFile(dataPath(etag), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, "", fmt.Errorf("create generation: %w", err)
	}
	return f, etag, nil
}
