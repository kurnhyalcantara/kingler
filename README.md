# kingler

**English** | [Bahasa Indonesia](README_ID.md)

A centralized Go module providing the shared platform initializers and
cross-cutting utilities used by all backend microservices (the `temtem`
microservice template is the reference consumer). This is a **library** — not a
runnable service — consumed as a Go module dependency.

```bash
go get github.com/kurnhyalcantara/kingler
```

## Packages

Everything lives under a single top-level `pkg/` folder.

| Package | Description |
|---------|-------------|
| `pkg/platform/postgres` | PostgreSQL connection pool (pgx) |
| `pkg/platform/redis` | Redis client (go-redis) |
| `pkg/platform/jwt` | HS256 access-token signing & verification |
| `pkg/platform/logger` | Structured slog logger with OTel trace correlation |
| `pkg/platform/telemetry` | OpenTelemetry tracing + Prometheus metrics |
| `pkg/platform/grpc` | gRPC server, outbound clients & registry, service runner (gRPC and/or HTTP); grpc-gateway mux (deprecated) |
| `pkg/platform/kafka` | Kafka client (franz-go, OTel-instrumented) and at-least-once consume loop |
| `pkg/platform/outbox` | Transactional outbox: `Insert` in your tx, `Relay` publishes to Kafka |
| `pkg/platform/inbox` | Idempotent consumers via a `processed_events` table |
| `pkg/platform/validator` | Struct validation (go-playground/validator) |
| `pkg/apperror` | Transport-agnostic application error model, with optional business code (`WithBiz`) and client data (`WithData`) |
| `pkg/errcatalog` | Resolves a response code (business error code or the success code `00`) to a user-facing title/description (`Catalog`; in-memory `Static`, database-backed `NewSQL`) |
| `pkg/ctxutil` | Typed request-scoped context values (identity, request id) |
| `pkg/pagination` | Limit/offset normalization for list endpoints |
| `pkg/constants` | Shared header names and auth scheme constants |
| `pkg/middleware` | gRPC unary server/client interceptors; grpc-gateway options (deprecated) |
| `pkg/httpapi` | REST delivery: chi router, HTTP middleware, response contract renderer, caller allowlist |

## Configuration: defaults + a single Config struct

Platform initializers take **one `Config` struct** per package. Zero-valued
fields fall back to sensible defaults, so the **consumer only sets what it needs
to override**. kingler does not load configuration itself — each service keeps
its own config loading and passes plain values in. This keeps the module free of
any single service's config shape.

Most initializers (`postgres`, `redis`, `logger`, `telemetry`) take a
`*Config`: defaults are filled in on the struct you pass, and passing `nil`
panics. `jwt.NewTokenManager`, `kafka.New` and `outbox.NewRelay` still take
a `Config` by value.

```go
import (
    "github.com/kurnhyalcantara/kingler/pkg/platform/postgres"
    "github.com/kurnhyalcantara/kingler/pkg/platform/redis"
    "github.com/kurnhyalcantara/kingler/pkg/platform/jwt"
    "github.com/kurnhyalcantara/kingler/pkg/platform/logger"
    "github.com/kurnhyalcantara/kingler/pkg/platform/telemetry"
)

// Postgres — DSN is required.
pool, err := postgres.New(ctx, &postgres.Config{
    DSN:      cfg.Postgres.DSN(),
    MaxConns: 20, // override the default of 10
})

// Redis
rdb, err := redis.New(ctx, &redis.Config{
    Addr:     cfg.Redis.Addr,
    Password: cfg.Redis.Password,
})

// JWT — Secret is required.
tokens := jwt.NewTokenManager(jwt.Config{
    Secret:    cfg.JWT.Secret,
    Issuer:    "my-service",
    AccessTTL: 15 * time.Minute,
})

// Logger
log := logger.New(&logger.Config{
    Level:   "info",
    Format:  "json",
    Name:    "my-service",
    Version: "v1.2.3",
    Env:     "production",
})

// Telemetry
tel, err := telemetry.New(ctx, &telemetry.Config{
    Name:         "my-service",
    Version:      "v1.2.3",
    Env:          "production",
    Enabled:      true,
    OTLPEndpoint: "localhost:4317",
})
defer tel.Shutdown(ctx)
```

### REST server: chi + OpenAPI

`pkg/httpapi` serves REST directly with a chi router, without grpc-gateway or
a gRPC hop. Handlers are the strict server that oapi-codegen generates from
the OpenAPI contract; `httpapi.Renderer` renders the response contract.

```go
import "github.com/kurnhyalcantara/kingler/pkg/httpapi"

rend := httpapi.Renderer{
    Catalog:        catalog,                              // errcatalog.Catalog
    TypeBaseURL:    "https://auth.bank.com/errors/",
    HTTPOverride:   map[string]int{"ERR-RATE-001": 429},  // keep a real status for these
    BadRequestCode: "ERR-REQUEST-003",                    // undecodable body or parameters
}
router := httpapi.NewRouter(httpapi.RouterConfig{
    Renderer: rend,
    Logger:   log,
    Tracing:  true,
    Callers:  httpapi.CallerConfig{Allowed: cfg.RESTCallers}, // SPIFFE IDs allowed on the REST port
})

// oapi-codegen strict server (types and interface generated from openapi.yaml)
strict := api.NewStrictHandlerWithOptions(impl, nil, api.StrictHTTPServerOptions{
    RequestErrorHandlerFunc:  rend.RequestError, // malformed body
    ResponseErrorHandlerFunc: rend.Error,        // errors returned by impl
})
api.HandlerWithOptions(strict, api.ChiServerOptions{
    BaseRouter:       router,
    ErrorHandlerFunc: rend.RequestError, // malformed path/query parameters
})

// routes that need a bearer access token
router.Group(func(r chi.Router) {
    r.Use(httpapi.Authenticate(tokens, rend, nil))
    // ...
})
```

- `NewRouter` installs, outermost first: `RequestID`, `Tracing` (optional),
  `Logging`, `Envelope`, `Recovery`, `CallerAllowlist` (when `Callers.Allowed`
  is set). Unrouted requests render as system errors with 404/405.
- **Success:** a handler answers with `{"data": ...}`, the shape the contract
  declares. `Envelope` adds `code`/`code_client` (`00`), `title`/`detail` from
  the catalog, `"data": {}` when there is no payload, and forces HTTP 200 (a
  handler answering 204 also becomes the envelope).
- **Errors:** return an `*apperror.Error` from the handler. The renderer
  writes the RFC 7807 document with the same rules as the gRPC path:
  business codes with `BusinessStatus` (200) unless overridden, `Mask`,
  `WithData` fields under `data`, and anything else as `ERR-SYSTEM-001` with
  the category's real status, without leaking the message.
- **Catalog scope:** the catalog `type` is `"METHOD /route/pattern"` (for
  example `POST /api/v1/auth/login`); override with `Renderer.Feature`.
- **Caller allowlist:** `CallerAllowlist` reads the mTLS peer's SPIFFE ID from
  `X-Forwarded-Client-Cert` and rejects anyone else with HTTP 403 and
  `ERR-ACCESS-001`, including requests without the header. Configure the
  sidecar with `forwardClientCertDetails: SANITIZE_SET`, and use the same list
  that generates the port's Istio `AuthorizationPolicy`.

### gRPC server + middleware

```go
import (
    kgrpc "github.com/kurnhyalcantara/kingler/pkg/platform/grpc"
    "github.com/kurnhyalcantara/kingler/pkg/middleware"
)

srv, health := kgrpc.NewServer(
    middleware.Recovery(log),
    middleware.RequestID(),
    middleware.Logging(log),
    middleware.Auth(tokens, protectedMethods),
    middleware.AppError(),
)
```

Run a gRPC server only for what needs gRPC: service-to-service RPCs and
streaming. Public APIs are REST (see above).

### Business errors: usecase → interceptor → gateway

> The grpc-gateway parts below (`GatewayOptions`, `NewGatewayMux`,
> `NewLoopbackClient`) are deprecated. `httpapi.Renderer` applies the same
> rules to REST without grpc-gateway. The gRPC parts (`AppError`,
> `ErrorInfo`) stay as they are.

Usecases return `*apperror.Error` tagged with a business code and the code the
client app should see. `middleware.AppError()` maps the category to a gRPC code
and attaches the business code as an `errdetails.ErrorInfo`; the gateway error
handler reads it back and renders an RFC 7807 problem document (without the
optional `status` member): `type`, `title`, `detail`, `instance`, plus `code`,
`code_client`, `trace_id`, and the `WithData` fields under `data` (omitted when
there are none).

```go
// usecase: no transport imports needed
return apperror.Unauthenticated("invalid credentials").
    WithBiz("ERR-LOGIN-001", clientBack)

// composition root
catalog, err := errcatalog.NewSQL(&errcatalog.SQLConfig{DB: sqlDB}) // the service's own *sql.DB
mux := kgrpc.NewGatewayMux(middleware.GatewayOptions(middleware.GatewayConfig{
    Catalog:        catalog,
    TypeBaseURL:    "https://auth.bank.com/errors/",
    HTTPOverride:   map[string]int{"ERR-RATE-001": 429}, // keep a real status for these
    Mask:           map[string]string{"ERR-ACCT-INACTIVE": "ERR-LOGIN-001"},
    BadRequestCode: "ERR-REQUEST-003",                   // malformed body rejected by the gateway
})...)
```

```json
{
  "type": "https://auth.bank.com/errors/ERR-LOGIN-001",
  "title": "Login gagal",
  "detail": "Kredensial tidak valid",
  "instance": "/api/v1/auth/login",
  "code": "ERR-LOGIN-001",
  "code_client": "02",
  "trace_id": "a3f9b2c1...",
  "data": { "lockout_type": "TEMPORARY" }
}
```

- Errors with a business code render with `BusinessStatus` (default `200`).
  Errors without one are **system errors**: they render `SystemCode` (default
  `ERR-SYSTEM-001`, with `SystemClientCode`) and keep the HTTP status derived
  from the gRPC code, so 5xx stays 5xx. `code_client` defaults to the code.
- `trace_id` is the active OpenTelemetry trace id, else the `x-request-id`
  header; it is omitted when neither exists.
- Register REST handlers over a **gRPC connection** (`RegisterXxxHandler(ctx,
  mux, conn)`, e.g. `NewLoopbackClient`), not `RegisterXxxHandlerServer`:
  the in-process variant skips the interceptor chain, so `AppError` would not run.
- Put `AppError()` last (innermost) in the chain so `Logging` still sees the
  original error.
- `Mask` hides the original code from clients; log it before it is masked.

### Errors from other services

Install `middleware.ClientAppError()` on connections to other services. It
turns every error of an outbound call into an `*apperror.Error`
(`middleware.UpstreamError` does the same for a single error):

- an upstream **business error** keeps its business code, client code and
  `WithData` fields, and its category follows the gRPC code;
- anything else (`Unavailable`, `DeadlineExceeded`, an upstream system error)
  becomes `apperror.Internal`, with the original error kept as the cause for
  logs.

```go
authConn, err := kgrpc.NewClient(kgrpc.ClientConfig{
    Target:      cfg.AuthTarget,
    DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(middleware.ClientAppError())},
})

// outbound adapter
resp, err := c.api.GetSessionContext(ctx, req)
if err != nil {
    if appErr, ok := errors.AsType[*apperror.Error](err); ok && appErr.BizCode == "ERR-SESSION-002" {
        return nil, domain.ErrSessionExpired // map to a code of your own...
    }
    return nil, err // ...or forward the upstream code to your clients as is
}
```

- Returning the converted error forwards the upstream code on purpose; map
  codes your clients should not see. Either way your own `AppError` re-scopes
  the catalog lookup to your RPC, not the upstream's.
- Never install it on the gateway's loopback connection (`NewLoopbackClient`):
  the gateway needs the raw status.
- Only the error path is covered. Success carries no response code over gRPC:
  `err == nil` means success.

### Success envelope

> Deprecated together with `GatewayOptions`; on REST, `httpapi.Envelope`
> renders the same envelope.

The same `GatewayOptions` wrap every successful REST response. The RPC
response message goes under `data` (`{}` for an empty message such as
`google.protobuf.Empty`), and `title`/`detail` come from the catalog for the
success code, scoped to the RPC's feature like error lookups:

```json
{
  "code": "00",
  "code_client": "00",
  "title": "Berhasil",
  "detail": "Permintaan berhasil diproses.",
  "data": { "access_token": "eyJ...", "expires_in": "900" }
}
```

- `SuccessCode` (default `00`) and `SuccessClientCode` (default: the same as
  `SuccessCode`) set the codes. Without a catalog, `title` is the code and
  `detail` is empty.
- Proto response messages hold only the payload; they do not carry `code` or
  `code_client`. gRPC callers receive the bare message.
- Server-streaming routes get one envelope per message.

#### Response code catalog from the database

`errcatalog.NewSQL` resolves title/description from the service's own database
through an already-connected `*sql.DB` (for a pgx pool, `stdlib.OpenDBFromPool`).
Table names are a convention shared by every service and feature:

1. `rc_feature`, by `rc` **and** `type` (the feature; the gateway passes the
   gRPC full method, or whatever `GatewayConfig.FeatureType` maps it to);
2. otherwise `rc_general`, by `rc` only (put the success code `00` here);
3. otherwise a default message, so lookup never fails.

```sql
CREATE TABLE rc_general (
    rc          VARCHAR(64)  PRIMARY KEY,
    title       VARCHAR(255) NOT NULL,
    description TEXT         NOT NULL
);

CREATE TABLE rc_feature (
    rc          VARCHAR(64)  NOT NULL,
    type        VARCHAR(255) NOT NULL,
    title       VARCHAR(255) NOT NULL,
    description TEXT         NOT NULL,
    PRIMARY KEY (rc, type)
);
```

Results (including "not found") are cached in memory for `CacheTTL` (default
10 minutes, negative disables); a failing query is logged, treated as "not
found" for that step, and never cached. Use `PlaceholderQuestion` for MySQL.

### Outbound clients + service runner

Dial other services with `NewClient` (insecure by default, optional TLS), or
manage a set of named connections with a `Clients` registry. `Run` owns the
listeners and graceful shutdown so the composition root stays small — register
your services on the server, then hand it to the runner.

Addresses and ports are plain values supplied by the consumer from its own
configuration.

```go
import (
    "context"

    kgrpc "github.com/kurnhyalcantara/kingler/pkg/platform/grpc"
)

// Connect to other services. Targets are per-environment.
// Connections dial lazily.
clients, err := kgrpc.NewClients(kgrpc.ClientsConfig{
    "auth": {Target: cfg.AuthTarget}, // insecure (trusted mesh)
    // "orders": {Target: ..., TLS: tlsConf},        // TLS across networks
})
// authConn := clients.Get("auth")

srv, _ := kgrpc.NewServer(/* interceptors */)
// pb.RegisterMyServiceServer(srv, impl)

// Serve gRPC and/or HTTP, trap SIGINT/SIGTERM, shut down gracefully, then
// release resources via OnShutdown. Blocks until the process is stopped.
// GRPCServer is optional: leave it nil when the service exposes no gRPC.
err = kgrpc.Run(context.Background(), kgrpc.RunnerConfig{
    GRPCServer:  srv,
    GRPCAddr:    ":50051",
    HTTPHandler: router, // httpapi.NewRouter
    HTTPAddr:    ":8081",
    OnShutdown: []func(context.Context) error{
        clients.Close,
        tel.Shutdown,
    },
})
```

### Kafka events: outbox + inbox

Never produce domain events directly after a DB commit (dual write). Write them
to the `outbox` table **in the same transaction**, and let the relay publish
them. Delivery is at-least-once, so consumers de-duplicate with `inbox`.

Apply `outbox.Schema` (producer side) and `inbox.Schema` (consumer side) through
your service's migration tool; kingler never runs migrations.

```go
import (
    "github.com/jackc/pgx/v5"
    "github.com/twmb/franz-go/pkg/kgo"

    "github.com/kurnhyalcantara/kingler/pkg/platform/inbox"
    "github.com/kurnhyalcantara/kingler/pkg/platform/kafka"
    "github.com/kurnhyalcantara/kingler/pkg/platform/outbox"
)

// Producer side: business write + event, atomically.
err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
    if _, err := tx.Exec(ctx, `INSERT INTO orders ...`); err != nil {
        return err
    }
    return outbox.Insert(ctx, tx, outbox.Event{
        Topic: "order.created", Key: order.ID, Payload: payload,
    })
})

// Relay: one active leader per database (advisory lock), others stand by.
kc, err := kafka.New(ctx, kafka.Config{Brokers: cfg.Kafka.Brokers, ClientID: "orders"})
relay, err := outbox.NewRelay(outbox.RelayConfig{Pool: pool, Client: kc})

// Consumer side: commit offsets only after handling; skip duplicates.
cc, err := kafka.NewConsumer(ctx, kafka.ConsumerConfig{
    Kafka: kafka.Config{Brokers: cfg.Kafka.Brokers}, Group: "billing", Topics: []string{"order.created"},
})
consume := func(ctx context.Context) error {
    return kafka.Consume(ctx, cc, kafka.ConsumeConfig{
        Handler: func(ctx context.Context, rec *kgo.Record) error {
            id, err := inbox.EventID(rec)
            if err != nil {
                return err
            }
            _, err = inbox.Process(ctx, pool, "billing.order-created", id, func(tx pgx.Tx) error {
                _, err := tx.Exec(ctx, `INSERT INTO invoices ...`)
                return err
            })
            return err
        },
    })
}

// Both run as workers with the server's lifecycle.
err = kgrpc.Run(ctx, kgrpc.RunnerConfig{
    // ...
    Workers:    []func(context.Context) error{relay.Run, consume},
    OnShutdown: []func(context.Context) error{kafka.Closer(kc), kafka.Closer(cc), tel.Shutdown},
})
```

The trace context flows request → outbox row → Kafka headers → consumer, and the
relay exports `outbox.published`, `outbox.publish_errors` and
`outbox.oldest_unsent_age` (alert on the last) through the telemetry `/metrics`
endpoint.

## Requirements

- Go 1.26+

## Development

```bash
go build ./...      # build all packages
go test ./...       # run all tests
go test -race ./... # with the race detector

# outbox/inbox integration tests need PostgreSQL (skipped otherwise)
KINGLER_TEST_POSTGRES_DSN=postgres://postgres:x@localhost:5432/postgres?sslmode=disable go test ./pkg/platform/outbox/
go vet ./...        # static checks
go mod tidy         # tidy dependencies
```

## License

MIT
