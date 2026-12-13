# kingler

[English](README.md) | **Bahasa Indonesia**

Modul Go terpusat yang menyediakan inisialisasi platform bersama dan utilitas
lintas-fungsi (cross-cutting) yang dipakai seluruh microservice backend (template
microservice `temtem` adalah konsumen acuannya). Ini adalah **library**, bukan
service yang bisa dijalankan, dan dipakai sebagai dependensi Go module.

```bash
go get github.com/kurnhyalcantara/kingler
```

## Package

Semuanya berada di satu folder `pkg/` tingkat atas.

| Package | Deskripsi |
|---------|-----------|
| `pkg/platform/postgres` | Connection pool PostgreSQL (pgx) |
| `pkg/platform/redis` | Klien Redis (go-redis) |
| `pkg/platform/jwt` | Penandatanganan & verifikasi access token HS256 |
| `pkg/platform/logger` | Logger slog terstruktur dengan korelasi trace OTel |
| `pkg/platform/telemetry` | Tracing OpenTelemetry + metrik Prometheus |
| `pkg/platform/grpc` | Server gRPC, mux grpc-gateway, klien keluar & registry, service runner |
| `pkg/platform/kafka` | Klien Kafka (franz-go, ter-instrumentasi OTel) dan consume loop at-least-once |
| `pkg/platform/outbox` | Transactional outbox: `Insert` di transaksimu, `Relay` menerbitkan ke Kafka |
| `pkg/platform/inbox` | Consumer idempoten lewat tabel `processed_events` |
| `pkg/platform/validator` | Validasi struct (go-playground/validator) |
| `pkg/apperror` | Model error aplikasi yang netral terhadap transport, dengan business code opsional (`WithBiz`) dan data untuk klien (`WithData`) |
| `pkg/errcatalog` | Menerjemahkan business code menjadi judul/deskripsi untuk pengguna (`Catalog`; `Static` di memori, `NewSQL` berbasis database) |
| `pkg/ctxutil` | Nilai context bertipe yang terikat request (identitas, request id) |
| `pkg/pagination` | Normalisasi limit/offset untuk endpoint list |
| `pkg/constants` | Nama header dan konstanta skema autentikasi bersama |
| `pkg/middleware` | Interceptor unary gRPC + opsi gateway |

## Konfigurasi: default + satu struct Config

Inisialisasi platform menerima **satu struct `Config`** per package. Field
yang bernilai nol memakai default yang masuk akal, sehingga **konsumen hanya
mengisi yang perlu ditimpa**. kingler tidak memuat konfigurasi sendiri: setiap
service mengelola pemuatan konfigurasinya masing-masing dan meneruskan nilai
biasa. Dengan begitu modul ini tidak terikat pada bentuk konfigurasi service
tertentu.

Sebagian besar inisialisasi (`postgres`, `redis`, `logger`, `telemetry`)
menerima `*Config`: default diisi langsung pada struct yang kamu berikan, dan
memberikan `nil` akan panic. `jwt.NewTokenManager`, `kafka.New` dan
`outbox.NewRelay` masih menerima `Config` sebagai nilai.

```go
import (
    "github.com/kurnhyalcantara/kingler/pkg/platform/postgres"
    "github.com/kurnhyalcantara/kingler/pkg/platform/redis"
    "github.com/kurnhyalcantara/kingler/pkg/platform/jwt"
    "github.com/kurnhyalcantara/kingler/pkg/platform/logger"
    "github.com/kurnhyalcantara/kingler/pkg/platform/telemetry"
)

// Postgres — DSN wajib diisi.
pool, err := postgres.New(ctx, &postgres.Config{
    DSN:      cfg.Postgres.DSN(),
    MaxConns: 20, // menimpa default 10
})

// Redis
rdb, err := redis.New(ctx, &redis.Config{
    Addr:     cfg.Redis.Addr,
    Password: cfg.Redis.Password,
})

// JWT — Secret wajib diisi.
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

### Server gRPC + middleware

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

### Error bisnis: usecase → interceptor → gateway

Usecase mengembalikan `*apperror.Error` yang diberi business code dan kode yang
harus dilihat aplikasi klien. `middleware.AppError()` memetakan kategorinya ke
kode gRPC dan melampirkan business code sebagai `errdetails.ErrorInfo`; error
handler gateway membacanya kembali lalu merender dokumen problem RFC 7807 (tanpa
member opsional `status`): `type`, `title`, `detail`, `instance`, ditambah
`code`, `code_client`, `trace_id`, dan field `WithData` apa pun.

```go
// usecase: tidak perlu import transport
return apperror.Unauthenticated("invalid credentials").
    WithBiz("ERR-LOGIN-001", clientBack)

// composition root
catalog, err := errcatalog.NewSQL(&errcatalog.SQLConfig{DB: sqlDB}) // *sql.DB milik service sendiri
mux := kgrpc.NewGatewayMux(middleware.GatewayOptions(middleware.GatewayConfig{
    Catalog:        catalog,
    TypeBaseURL:    "https://auth.bank.com/errors/",
    HTTPOverride:   map[string]int{"ERR-RATE-001": 429}, // pertahankan status asli untuk kode ini
    Mask:           map[string]string{"ERR-ACCT-INACTIVE": "ERR-LOGIN-001"},
    BadRequestCode: "ERR-REQUEST-003",                   // body cacat yang ditolak gateway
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
  "trace_id": "a3f9b2c1..."
}
```

- Error yang punya business code dirender dengan `BusinessStatus` (default
  `200`). Error tanpa business code adalah **error sistem**: dirender dengan
  `SystemCode` (default `ERR-SYSTEM-001`, beserta `SystemClientCode`) dan tetap
  memakai status HTTP turunan dari kode gRPC, sehingga 5xx tetap 5xx.
  `code_client` secara default sama dengan `code`.
- `trace_id` adalah trace id OpenTelemetry yang aktif, atau header
  `x-request-id` bila tidak ada; field ini dihilangkan bila keduanya tidak ada.
- Daftarkan handler REST lewat **koneksi gRPC** (`RegisterXxxHandler(ctx, mux,
  conn)`, mis. `NewLoopbackClient`), bukan `RegisterXxxHandlerServer`: varian
  in-process melewati rantai interceptor, sehingga `AppError` tidak berjalan.
- Taruh `AppError()` paling akhir (paling dalam) di rantai agar `Logging` tetap
  melihat error aslinya.
- `Mask` menyembunyikan kode asli dari klien; catat ke log sebelum di-mask.

#### Katalog error dari database

`errcatalog.NewSQL` mencari judul/deskripsi dari database milik service sendiri
lewat `*sql.DB` yang sudah terhubung (untuk pgx pool, gunakan
`stdlib.OpenDBFromPool`). Nama tabel adalah konvensi yang dipakai bersama oleh
setiap service dan fitur:

1. `error_feature`, berdasarkan `rc` **dan** `type` (fiturnya; gateway
   mengirimkan full method gRPC, atau hasil pemetaan `GatewayConfig.FeatureType`);
2. jika tidak ada, `error_general`, berdasarkan `rc` saja;
3. jika tidak ada, pesan default, sehingga pencarian tidak pernah gagal.

```sql
CREATE TABLE error_general (
    rc          VARCHAR(64)  PRIMARY KEY,
    title       VARCHAR(255) NOT NULL,
    description TEXT         NOT NULL
);

CREATE TABLE error_feature (
    rc          VARCHAR(64)  NOT NULL,
    type        VARCHAR(255) NOT NULL,
    title       VARCHAR(255) NOT NULL,
    description TEXT         NOT NULL,
    PRIMARY KEY (rc, type)
);
```

Hasil (termasuk "tidak ditemukan") di-cache di memori selama `CacheTTL` (default
10 menit, nilai negatif menonaktifkan); query yang gagal dicatat ke log,
diperlakukan sebagai "tidak ditemukan" untuk langkah itu, dan tidak pernah
di-cache. Gunakan `PlaceholderQuestion` untuk MySQL.

### Klien keluar + service runner

Hubungi service lain dengan `NewClient` (default insecure, TLS opsional), atau
kelola sekumpulan koneksi bernama dengan registry `Clients`. `Run` mengurus
listener dan graceful shutdown agar composition root tetap ringkas: daftarkan
service-mu di server, lalu serahkan ke runner.

Alamat dan port adalah nilai biasa yang diberikan konsumen dari konfigurasinya
sendiri.

```go
import (
    "context"

    kgrpc "github.com/kurnhyalcantara/kingler/pkg/platform/grpc"
)

// Hubungkan ke service lain. Target berbeda per environment.
// Koneksi di-dial secara lazy.
clients, err := kgrpc.NewClients(kgrpc.ClientsConfig{
    "auth": {Target: cfg.AuthTarget}, // insecure (mesh tepercaya)
    // "orders": {Target: ..., TLS: tlsConf},        // TLS antar jaringan
})
// authConn := clients.Get("auth")

srv, _ := kgrpc.NewServer(/* interceptors */)
// pb.RegisterMyServiceServer(srv, impl)

// Layani gRPC + gateway, tangkap SIGINT/SIGTERM, shutdown dengan graceful, lalu
// lepaskan resource lewat OnShutdown. Memblokir sampai proses dihentikan.
err = kgrpc.Run(context.Background(), kgrpc.RunnerConfig{
    GRPCServer:     srv,
    GRPCAddr:       ":50051",
    GatewayHandler: mux,
    HTTPAddr:       ":8081",
    OnShutdown: []func(context.Context) error{
        clients.Close,
        tel.Shutdown,
    },
})
```

### Event Kafka: outbox + inbox

Jangan pernah mengirim event domain langsung setelah commit DB (dual write).
Tulis ke tabel `outbox` **di transaksi yang sama**, dan biarkan relay yang
menerbitkannya. Pengirimannya at-least-once, jadi consumer melakukan
de-duplikasi dengan `inbox`.

Terapkan `outbox.Schema` (sisi producer) dan `inbox.Schema` (sisi consumer)
lewat tool migrasi service-mu; kingler tidak pernah menjalankan migrasi.

```go
import (
    "github.com/jackc/pgx/v5"
    "github.com/twmb/franz-go/pkg/kgo"

    "github.com/kurnhyalcantara/kingler/pkg/platform/inbox"
    "github.com/kurnhyalcantara/kingler/pkg/platform/kafka"
    "github.com/kurnhyalcantara/kingler/pkg/platform/outbox"
)

// Sisi producer: penulisan bisnis + event, secara atomik.
err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
    if _, err := tx.Exec(ctx, `INSERT INTO orders ...`); err != nil {
        return err
    }
    return outbox.Insert(ctx, tx, outbox.Event{
        Topic: "order.created", Key: order.ID, Payload: payload,
    })
})

// Relay: satu leader aktif per database (advisory lock), sisanya standby.
kc, err := kafka.New(ctx, kafka.Config{Brokers: cfg.Kafka.Brokers, ClientID: "orders"})
relay, err := outbox.NewRelay(outbox.RelayConfig{Pool: pool, Client: kc})

// Sisi consumer: commit offset hanya setelah selesai diproses; lewati duplikat.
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

// Keduanya berjalan sebagai worker dengan siklus hidup server.
err = kgrpc.Run(ctx, kgrpc.RunnerConfig{
    // ...
    Workers:    []func(context.Context) error{relay.Run, consume},
    OnShutdown: []func(context.Context) error{kafka.Closer(kc), kafka.Closer(cc), tel.Shutdown},
})
```

Trace context mengalir dari request → baris outbox → header Kafka → consumer,
dan relay mengekspor `outbox.published`, `outbox.publish_errors`, dan
`outbox.oldest_unsent_age` (pasang alert pada yang terakhir) lewat endpoint
`/metrics` telemetry.

## Kebutuhan

- Go 1.26+

## Pengembangan

```bash
go build ./...      # build semua package
go test ./...       # jalankan semua test
go test -race ./... # dengan race detector

# test integrasi outbox/inbox membutuhkan PostgreSQL (dilewati bila tidak ada)
KINGLER_TEST_POSTGRES_DSN=postgres://postgres:x@localhost:5432/postgres?sslmode=disable go test ./pkg/platform/outbox/
go vet ./...        # pemeriksaan statis
go mod tidy         # rapikan dependensi
```

## Lisensi

MIT
