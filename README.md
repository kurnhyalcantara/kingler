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
| `pkg/platform/kafka` | Kafka client (franz-go, OTel-instrumented) and at-least-once consume loop |
| `pkg/platform/outbox` | Transactional outbox: `Insert` in your tx, `Relay` publishes to Kafka |
| `pkg/platform/inbox` | Idempotent consumers via a `processed_events` table |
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
