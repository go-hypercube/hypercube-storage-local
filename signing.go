package local

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/go-hypercube/go-hypercube/appkey"

	"github.com/go-hypercube/go-hypercube/storage"
)

// signer stores the immutable grant authority and handler limits.
type signer struct {
	// base is the canonical public endpoint including the exact handler path.
	base url.URL
	// keys selects purpose-derived active and retained grant keys.
	keys appkey.Set
	// key authenticates standalone grants when keys is absent.
	key []byte
	// limit bounds disk consumption per signed upload.
	limit int64
}

// grant identifies a single reusable signed operation.
type grant struct {
	// KeyID identifies the authenticated grant signing key.
	KeyID string `json:",omitempty"`
	// Method binds the HTTP verb.
	Method string
	// Key identifies the object.
	Key string
	// Upload identifies a multipart session when present.
	Upload string `json:",omitempty"`
	// Part is the target part number of a multipart grant.
	Part int `json:",omitempty"`
	// Attributes fixes signed PUT headers and stored user metadata.
	Attributes *storage.PutOptions `json:",omitempty"`
	// Expires is the exclusive UTC deadline.
	Expires time.Time
}

// newSigner validates the fixed public endpoint and detaches secret material.
func newSigner(o *SigningOptions) (*signer, error) {
	if o == nil {
		return nil, nil
	}
	u, err := url.Parse(o.BaseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.ForceQuery || u.RawQuery != "" || strings.Contains(o.BaseURL, "#") || u.RawPath != "" {
		return nil, fmt.Errorf("%w: invalid signing endpoint", storage.ErrInvalidOptions)
	}
	if u.Path == "" {
		u.Path = "/"
	}
	if strings.Contains(u.Path, "//") || path.Clean(u.Path) != strings.TrimSuffix(u.Path, "/") && u.Path != "/" {
		return nil, fmt.Errorf("%w: signing endpoint path must be canonical", storage.ErrInvalidOptions)
	}
	if ((!o.Keys.Valid() && len(o.SigningKey) < 32) || (o.Keys.Valid() && len(o.SigningKey) != 0)) || o.MaxUploadBytes < 0 || o.MaxUploadBytes > storage.MaxPartSize {
		return nil, fmt.Errorf("%w: signing key or upload limit", storage.ErrInvalidOptions)
	}
	limit := o.MaxUploadBytes
	if limit == 0 {
		limit = storage.MaxPartSize
	}
	return &signer{base: *u, keys: o.Keys, key: bytes.Clone(o.SigningKey), limit: limit}, nil
}

// headers encodes metadata into one ASCII header to preserve printable metadata values.
func (g grant) headers() http.Header {
	h := make(http.Header)
	if g.Attributes != nil {
		h.Set("Content-Type", strings.TrimSpace(g.Attributes.ContentType))
		if len(g.Attributes.Metadata) > 0 {
			data, _ := json.Marshal(g.Attributes.Metadata)
			h.Set("X-Hypercube-Metadata", base64.RawURLEncoding.EncodeToString(data))
		}
	}
	return h
}

// sign validates the grant and issues a URL rooted at the configured public endpoint.
func (s *Store) sign(ctx context.Context, g grant, expiry time.Duration) (storage.SignedRequest, error) {
	if err := storage.ValidateKey(g.Key); err != nil {
		return storage.SignedRequest{}, err
	}
	if err := storage.ValidateExpiry(expiry); err != nil {
		return storage.SignedRequest{}, err
	}
	if err := s.acquire(ctx); err != nil {
		return storage.SignedRequest{}, err
	}
	defer s.mu.unlock()
	if s.signing == nil {
		return storage.SignedRequest{}, storage.ErrSigningUnavailable
	}
	if g.Upload != "" {
		if _, ok := s.records[g.Key].Uploads[g.Upload]; !ok {
			return storage.SignedRequest{}, storage.ErrUploadNotFound
		}
	}
	key := s.signing.key
	if s.signing.keys.Valid() {
		g.KeyID = s.signing.keys.ActiveID()
		key, _ = s.signing.keys.Key(g.KeyID)
	}
	g.Expires = s.now().UTC().Add(expiry)
	data, err := json.Marshal(g)
	if err != nil {
		return storage.SignedRequest{}, fmt.Errorf("encode grant: %w", err)
	}
	payload := base64.RawURLEncoding.EncodeToString(data)
	u := s.signing.base
	u.RawQuery = url.Values{"grant": {payload}, "sig": {seal(key, u.String(), payload)}}.Encode()
	return storage.SignedRequest{URL: u.String(), Method: g.Method, Headers: g.headers(), ExpiresAt: g.Expires}, nil
}

// SignGet grants a reusable GET, including HTTP range requests.
func (s *Store) SignGet(ctx context.Context, key string, o storage.GetSignOptions) (storage.SignedRequest, error) {
	return s.sign(ctx, grant{Method: http.MethodGet, Key: key}, o.Expiry)
}

// SignPut grants a reusable bounded PUT with immutable content attributes.
func (s *Store) SignPut(ctx context.Context, key string, o storage.PutSignOptions) (storage.SignedRequest, error) {
	opts, err := o.Normalize()
	if err != nil {
		return storage.SignedRequest{}, err
	}
	return s.sign(ctx, grant{Method: http.MethodPut, Key: key, Attributes: &opts}, o.Expiry)
}

// SignPart grants a bounded PUT of one numbered part in a live upload.
func (s *Store) SignPart(ctx context.Context, u storage.Upload, n int, o storage.PartSignOptions) (storage.SignedRequest, error) {
	if err := storage.ValidateUpload(u); err != nil {
		return storage.SignedRequest{}, err
	}
	if err := storage.ValidatePartNumber(n); err != nil {
		return storage.SignedRequest{}, err
	}
	return s.sign(ctx, grant{Method: http.MethodPut, Key: u.Key, Upload: u.ID, Part: n}, o.Expiry)
}
