package local

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"slices"
	"strconv"
	"strings"

	"github.com/go-hypercube/go-hypercube/storage"
)

// seal authenticates a text payload within a distinct operation scope.
func seal(secret []byte, scope, payload string) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(scope + "\x00" + payload))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// cursor signs the last returned entry for a particular listing.
func (s *Store) cursor(scope, last string) string {
	data := base64.RawURLEncoding.EncodeToString([]byte(last))
	return data + "." + seal(s.pageKey, scope, data)
}

// after recovers an authenticated continuation within the same store and listing.
func (s *Store) after(scope, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	data, sig, ok := strings.Cut(token, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(seal(s.pageKey, scope, data))) {
		return "", storage.ErrInvalidOptions
	}
	plain, err := base64.RawURLEncoding.DecodeString(data)
	if err != nil {
		return "", storage.ErrInvalidOptions
	}
	return string(plain), nil
}

// List returns the next page of committed objects in ascending key order.
func (s *Store) List(ctx context.Context, o storage.ListOptions) (storage.ObjectPage, error) {
	o, err := o.Normalize()
	if err != nil {
		return storage.ObjectPage{}, err
	}
	scope := "objects/" + o.Prefix
	after, err := s.after(scope, o.Token)
	if err != nil {
		return storage.ObjectPage{}, err
	}
	if err = s.acquire(ctx); err != nil {
		return storage.ObjectPage{}, err
	}
	defer s.mu.unlock()
	var keys []string
	for k, r := range s.records {
		if err = ctx.Err(); err != nil {
			return storage.ObjectPage{}, err
		}
		if r.Object != nil && k > after && strings.HasPrefix(k, o.Prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	var page storage.ObjectPage
	if len(keys) > o.Limit {
		keys = keys[:o.Limit]
		page.NextToken = s.cursor(scope, keys[len(keys)-1])
	}
	for _, k := range keys {
		i := s.records[k].Object
		page.Objects = append(page.Objects, storage.ObjectSummary{Key: k, Size: i.Size, LastModified: i.LastModified, ETag: i.ETag})
	}
	return page, ctx.Err()
}

// ListParts returns accepted parts in ascending order without extending retention.
func (s *Store) ListParts(ctx context.Context, upload storage.Upload, o storage.PartListOptions) (storage.PartPage, error) {
	o, err := o.Normalize()
	if err != nil {
		return storage.PartPage{}, err
	}
	if err = storage.ValidateUpload(upload); err != nil {
		return storage.PartPage{}, err
	}
	scope := "parts/" + upload.ID
	after, err := s.after(scope, o.Token)
	if err != nil {
		return storage.PartPage{}, err
	}
	start := 0
	if after != "" {
		start, err = strconv.Atoi(after)
		if err != nil {
			return storage.PartPage{}, storage.ErrInvalidOptions
		}
	}
	if err = s.acquire(ctx); err != nil {
		return storage.PartPage{}, err
	}
	defer s.mu.unlock()
	u, ok := s.records[upload.Key].Uploads[upload.ID]
	if !ok {
		return storage.PartPage{}, storage.ErrUploadNotFound
	}
	var numbers []int
	for n := range u.Parts {
		if n > start {
			numbers = append(numbers, n)
		}
	}
	slices.Sort(numbers)
	var page storage.PartPage
	if len(numbers) > o.Limit {
		numbers = numbers[:o.Limit]
		page.NextToken = s.cursor(scope, strconv.Itoa(numbers[len(numbers)-1]))
	}
	for _, n := range numbers {
		page.Parts = append(page.Parts, u.Parts[n])
	}
	return page, ctx.Err()
}
