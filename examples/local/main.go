// Command local demonstrates signed transfers on an ephemeral loopback endpoint.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
	local "github.com/go-hypercube/hypercube-storage-local"
)

// main runs the example with a finite lifetime.
func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

// run owns a temporary store, HTTP listener, server goroutine and its clients.
func run(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "hypercube-storage-local-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()
	key := make([]byte, 32)
	rand.Read(key)
	disk, err := local.New(local.Options{Root: dir, Signing: &local.SigningOptions{
		BaseURL: "http://" + listener.Addr().String() + "/transfers", SigningKey: key, MaxUploadBytes: 1 << 20,
	}})
	if err != nil {
		return err
	}
	defer func() { _ = disk.Close() }()
	handler, err := disk.Handler()
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/transfers", cors(handler))
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 10 * time.Second}
	exited := make(chan error, 1)
	go func() { exited <- server.Serve(listener) }()
	transferErr := exercise(ctx, disk)
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	stopErr := server.Shutdown(shutdown)
	if stopErr != nil {
		_ = server.Close()
	}
	serveErr := <-exited
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(transferErr, stopErr, serveErr)
}

// cors allows the example's frontend origin to upload parts and read their ETags.
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		if r.Header.Get("Origin") == "https://app.example.com" {
			w.Header().Set("Access-Control-Allow-Origin", "https://app.example.com")
			w.Header().Set("Access-Control-Allow-Methods", "GET, PUT")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Hypercube-Metadata, Range")
			w.Header().Set("Access-Control-Expose-Headers", "ETag")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// exercise uploads data, fetches a range and checks the signed HTTP results.
func exercise(ctx context.Context, disk *local.Store) error {
	object := "demo/note.txt"
	grant, err := disk.SignPut(ctx, object, storage.PutSignOptions{Expiry: time.Minute, PutOptions: storage.PutOptions{ContentType: "text/plain"}})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, grant.Method, grant.URL, bytes.NewBufferString("hello storage"))
	if err != nil {
		return err
	}
	request.Header = grant.Headers.Clone()
	client := &http.Client{Timeout: 10 * time.Second}
	put, err := client.Do(request)
	if err != nil {
		return errors.New("signed upload transport failure")
	}
	defer func() { _ = put.Body.Close() }()
	if put.StatusCode != http.StatusNoContent {
		return fmt.Errorf("upload returned HTTP %d", put.StatusCode)
	}
	grant, err = disk.SignGet(ctx, object, storage.GetSignOptions{Expiry: time.Minute})
	if err != nil {
		return err
	}
	request, err = http.NewRequestWithContext(ctx, grant.Method, grant.URL, nil)
	if err != nil {
		return err
	}
	request.Header = grant.Headers.Clone()
	request.Header.Set("Range", "bytes=0-4")
	get, err := client.Do(request)
	if err != nil {
		return errors.New("signed download transport failure")
	}
	defer func() { _ = get.Body.Close() }()
	if get.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("range returned HTTP %d", get.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(get.Body, 6))
	if err != nil {
		return err
	}
	if string(body) != "hello" {
		return errors.New("unexpected range content")
	}
	fmt.Println(string(body))
	return nil
}
