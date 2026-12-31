package local

import (
	"crypto/hmac"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"github.com/go-hypercube/go-hypercube/storage"
)

// Handler returns the handler to mount at the configured public endpoint.
func (s *Store) Handler() (http.Handler, error) {
	s.mu <- struct{}{}
	defer s.mu.unlock()
	if s.closed {
		return nil, storage.ErrClosed
	}
	if s.signing == nil {
		return nil, storage.ErrSigningUnavailable
	}
	return http.HandlerFunc(s.transfer), nil
}

// verify checks scope, method, expiry and required HTTP headers before exposing a grant.
func (s *Store) verify(r *http.Request) (grant, bool) {
	cfg := s.signing
	if r.URL.EscapedPath() != cfg.base.EscapedPath() {
		return grant{}, false
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q) != 2 || len(q["grant"]) != 1 || len(q["sig"]) != 1 {
		return grant{}, false
	}
	payload := q.Get("grant")
	data, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return grant{}, false
	}
	var g grant
	if err = json.Unmarshal(data, &g); err != nil || g.Method != r.Method || !s.now().Before(g.Expires) {
		return grant{}, false
	}
	key := cfg.key
	if cfg.keys.Valid() {
		var ok bool
		key, ok = cfg.keys.Key(g.KeyID)
		if !ok {
			return grant{}, false
		}
	} else if g.KeyID != "" {
		return grant{}, false
	}
	if !hmac.Equal([]byte(q.Get("sig")), []byte(seal(key, cfg.base.String(), payload))) {
		return grant{}, false
	}
	for name, want := range g.headers() {
		got := r.Header.Values(name)
		if len(got) != 1 || got[0] != want[0] {
			return grant{}, false
		}
	}
	return g, true
}

// transfer verifies each request once on entry and serves its granted operation.
func (s *Store) transfer(w http.ResponseWriter, r *http.Request) {
	g, ok := s.verify(r)
	if !ok {
		http.Error(w, "invalid or expired grant", http.StatusForbidden)
		return
	}
	if g.Method == http.MethodGet {
		stream, err := s.open(r.Context(), g.Key)
		if err != nil {
			transferError(w, err)
			return
		}
		defer func() { _ = stream.Close() }()
		w.Header().Set("Content-Type", stream.info.ContentType)
		w.Header().Set("ETag", stream.info.ETag)
		http.ServeContent(w, r, g.Key, stream.info.LastModified, stream)
		return
	}
	if r.ContentLength > s.signing.limit {
		transferError(w, &http.MaxBytesError{Limit: s.signing.limit})
		return
	}
	body := http.MaxBytesReader(w, r.Body, s.signing.limit)
	defer func() { _ = body.Close() }()
	var etag string
	var err error
	if g.Upload != "" {
		etag, err = s.putPart(r.Context(), storage.Upload{ID: g.Upload, Key: g.Key}, g.Part, body)
	} else {
		var info storage.ObjectInfo
		info, err = s.Put(r.Context(), g.Key, body, *g.Attributes)
		etag = info.ETag
	}
	if err != nil {
		transferError(w, err)
		return
	}
	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusNoContent)
}

// transferError returns a public HTTP error without exposing managed paths or credentials.
func transferError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		status = http.StatusRequestEntityTooLarge
	case errors.Is(err, storage.ErrNotFound), errors.Is(err, storage.ErrUploadNotFound):
		status = http.StatusNotFound
	case errors.Is(err, storage.ErrClosed):
		status = http.StatusServiceUnavailable
	}
	http.Error(w, http.StatusText(status), status)
}
