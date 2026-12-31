# Local object storage for Hypercube

Use a dedicated directory on a local filesystem with atomic rename. Use exactly one open Store instance per directory, owned by one process. The store supports concurrent requests and isolates logical keys from filesystem names, so `a` and `a/b` can coexist.

```go
disk, err := local.New(local.Options{
    Root: "/var/lib/myapp/files",
    Signing: &local.SigningOptions{
        BaseURL: "https://files.example.com/transfers",
        Keys: grantKeys, // appKeys.Derive("storage-grants")
        MaxUploadBytes: 64 << 20,
    },
})
```

Check the constructor error, then pass the disk to the application's typed storage manager. Omit `Signing` for an object store used exclusively through Go. Derive `grantKeys` from the application master keyring using `appKeys.Derive("storage-grants")`. New grants identify the active key; previous derived keys keep unexpired grants valid during rotation. Retain old master keys until their grants expire. Standalone users may supply `SigningKey` instead of `Keys`; never set both.

Mount the result of `disk.Handler()` at the exact configured path. Configure the public scheme and host in `BaseURL`. Forward that path and query intact through proxies. Use HTTPS for public traffic and keep grant URLs out of logs. Send all returned headers when using a grant. The default signed PUT and part size limit is 5 GiB. Set a smaller application limit as needed. Configure HTTP read, write and header timeouts for the largest permitted transfer.

The host owns authentication, authorization, signing routes and multipart ownership. For browser access from another origin, allow the specific frontend origin, GET and PUT, and the Content-Type, X-Hypercube-Metadata and Range headers in the host's CORS middleware. Expose ETag so the browser can submit the part validators at completion. The [runnable example](./examples/local/main.go) serves a transfer endpoint with these settings, sends a signed PUT and verifies a range GET.

```sh
go run ./examples/local
```

Each object key has one manifest containing its published version and unfinished multipart sessions. Data and parts use immutable generation files. A successful manifest rename publishes a write and, for multipart completion, ends its session in the same step. Existing readers keep their opened files. The driver rebuilds its index and reclaims orphan files when reopening after process interruption. The index and sorted listing candidates use memory proportional to the number of keys and accepted parts. Keep the managed filesystem private to the owner.

Persist multipart upload references in the application. Schedule `disk.PruneMultipart(ctx, before)` to expire sessions by last accepted activity. It skips active transfers. The driver starts no background workers. Drain handlers, close response readers and finish storage operations before calling `disk.Close()`. A stream backed by a blocking caller-owned reader must arrange its own cancellation.

Run `make fmt`, `make test`, `make lint` and `go test -race ./...` for local verification.

Keep this module beside a `go-hypercube` checkout for development, as required by
its local `go.mod` replacement. Pin a released framework version before publishing.
