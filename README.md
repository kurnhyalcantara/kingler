# kingler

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
| `pkg/platform/grpc` | gRPC server, grpc-gateway mux, outbound clients & registry, service runner |
| `pkg/platform/service` | Canonical catalog of platform service names and standard ports |
| `pkg/platform/validator` | Struct validation (go-playground/validator) |
| `pkg/apperror` | Transport-agnostic application error model |
| `pkg/ctxutil` | Typed request-scoped context values (identity, request id) |
| `pkg/pagination` | Limit/offset normalization for list endpoints |
| `pkg/constants` | Shared header names and auth scheme constants |
| `pkg/middleware` | gRPC unary interceptors + gateway options |

## Configuration: defaults + functional options

Platform initializers ship sensible defaults that the **consumer overrides via
functional options**. kingler does not load configuration itself — each service
keeps its own config loading and passes plain values in. This keeps the module
free of any single service's config shape.

```go
import (
    "github.com/kurnhyalcantara/kingler/pkg/platform/postgres"
    "github.com/kurnhyalcantara/kingler/pkg/platform/redis"
    "github.com/kurnhyalcantara/kingler/pkg/platform/jwt"
    "github.com/kurnhyalcantara/kingler/pkg/platform/logger"
    "github.com/kurnhyalcantara/kingler/pkg/platform/telemetry"
)

// Postgres — WithDSN is required.
pool, err := postgres.New(ctx,
    postgres.WithDSN(cfg.Postgres.DSN()),
    postgres.WithMaxConns(20), // override the default of 10
)

// Redis
rdb, err := redis.New(ctx,
    redis.WithAddr(cfg.Redis.Addr),
    redis.WithPassword(cfg.Redis.Password),
)

// JWT — WithSecret is required.
tokens := jwt.NewTokenManager(
    jwt.WithSecret(cfg.JWT.Secret),
    jwt.WithIssuer("my-service"),
    jwt.WithAccessTTL(15*time.Minute),
)

// Logger
log := logger.New(
    logger.WithLevel("info"),
    logger.WithFormat("json"),
    logger.WithService("my-service", "v1.2.3", "production"),
)

// Telemetry
tel, err := telemetry.New(ctx,
    telemetry.WithService("my-service", "v1.2.3", "production"),
    telemetry.WithEnabled(true),
    telemetry.WithOTLPEndpoint("localhost:4317"),
)
defer tel.Shutdown(ctx)
```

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

mux := kgrpc.NewGatewayMux(middleware.GatewayOptions()...)
```

### Outbound clients + service runner

Dial other services with `NewClient` (insecure by default, optional TLS), or
manage a set of named connections with a `Clients` registry. `Run` owns the
listeners and graceful shutdown so the composition root stays small — register
your services on the server, then hand it to the runner.

Service names and ports come from the shared `pkg/platform/service` catalog —
the single source of truth both sides import, so a service's bind port and every
caller's dial port cannot drift apart. Only the host is environment-specific and
supplied by the consumer.

```go
import (
    "context"

    kgrpc "github.com/kurnhyalcantara/kingler/pkg/platform/grpc"
    "github.com/kurnhyalcantara/kingler/pkg/platform/service"
)

auth := service.Registry[service.Auth]

// Connect to other services. Host is per-environment; port is from the catalog.
// Connections dial lazily.
clients, err := kgrpc.NewClients(kgrpc.ClientsConfig{
    string(service.Auth): {Target: auth.GRPCTarget(cfg.AuthHost)}, // insecure (trusted mesh)
    // string(service.Orders): {Target: ..., TLS: tlsConf},        // TLS across networks
})
// authConn := clients.Get(string(service.Auth))

srv, _ := kgrpc.NewServer(/* interceptors */)
// pb.RegisterMyServiceServer(srv, impl)

// Serve gRPC + gateway, trap SIGINT/SIGTERM, shut down gracefully, then
// release resources via OnShutdown. Blocks until the process is stopped.
err = kgrpc.Run(context.Background(), kgrpc.RunnerConfig{
    GRPCServer:     srv,
    GRPCAddr:       auth.GRPCListenAddr(), // ":50051" from the catalog
    GatewayHandler: mux,
    HTTPAddr:       auth.HTTPListenAddr(), // ":8081" from the catalog
    OnShutdown: []func(context.Context) error{
        clients.Close,
        tel.Shutdown,
    },
})
```

## Requirements

- Go 1.26+

## Development

```bash
go build ./...      # build all packages
go test ./...       # run all tests
go test -race ./... # with the race detector
go vet ./...        # static checks
go mod tidy         # tidy dependencies
```

## License

MIT
