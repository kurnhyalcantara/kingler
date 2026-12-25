# kingler

Pustaka platform bersama untuk service backend cash management. Service cukup
mengimpor paket di sini dan mengisi config-nya, tanpa menulis ulang setup
platform.

## Paket

| Paket | Isi |
|---|---|
| `pkg/apperror` | Error berkode bisnis (`code`, `code_client`, data tambahan) |
| `pkg/authuser` | Konteks pengguna dari `X-Authenticated-User` |
| `pkg/errcatalog` | `title` dan `detail` dari `rc_feature` dan `rc_general`, di-cache di Redis |
| `pkg/httpapi` | Router chi, middleware, dan envelope respons REST |
| `pkg/validator` | Validasi struct lewat tag `validate`, menghasilkan `ERR-REQUEST-003` |
| `pkg/platform/logger` | `slog` dengan `trace_id` dan `span_id` |
| `pkg/platform/telemetry` | Trace dan metrik OpenTelemetry |
| `pkg/platform/postgres` | Connection pool PostgreSQL |
| `pkg/platform/redis` | Client Redis |
| `pkg/platform/grpcserver` | Server gRPC beserta interceptor dan batas stream |
| `pkg/platform/grpcclient` | Koneksi gRPC ke service lain |

Setiap `Config` memakai nilai default untuk field opsional yang kosong. Aturan
yang diimplementasikan ada di dokumen Konvensi Platform.

## Pemakaian lokal

Module ini belum dipublikasikan. Service memakainya dari folder sebelah:

```
replace github.com/kurnhyalcantara/kingler => ../kingler
```

## Perintah

`make test`, `make lint`, dan `make tidy`.

## Aturan

kingler tidak boleh mengimpor kode milik service.
