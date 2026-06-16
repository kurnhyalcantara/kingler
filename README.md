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
| `pkg/platform/grpc` | gRPC server, grpc-gateway mux, loopback client |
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
