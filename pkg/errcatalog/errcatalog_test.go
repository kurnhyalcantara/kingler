package errcatalog

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

const (
	feature = "POST /api/v1/example"
	key     = "temtem:errcatalog"
)

func setup(t *testing.T) (db *sql.DB, mock sqlmock.Sqlmock, server *miniredis.Miniredis) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		err := mock.ExpectationsWereMet()
		if err != nil {
			t.Error(err)
		}
		_ = db.Close()
	})
	server = miniredis.RunT(t)
	return
}

func instance(t *testing.T, db *sql.DB, addr, service string) *Catalog {
	t.Helper()
	rds := goredis.NewClient(&goredis.Options{Addr: addr, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rds.Close() })
	return New(db, rds, service, Config{}, slog.New(slog.DiscardHandler))
}

func rows(values ...string) *sqlmock.Rows {
	r := sqlmock.NewRows([]string{"title", "description"})
	if len(values) == 2 {
		r.AddRow(values[0], values[1])
	}
	return r
}

func wantTitle(t *testing.T, c *Catalog, rc, feature, title string) {
	t.Helper()
	got := c.Resolve(t.Context(), rc, feature)
	if got.Title != title {
		t.Errorf("Resolve(%q, %q) = %+v, want title %q", rc, feature, got, title)
	}
}

func TestInstancesShareTheCache(t *testing.T) {
	db, mock, server := setup(t)
	mock.ExpectQuery(featureQuery).WithArgs("ERR-X-001", feature).WillReturnRows(rows("T", "D"))
	wantTitle(t, instance(t, db, server.Addr(), "temtem"), "ERR-X-001", feature, "T")
	wantTitle(t, instance(t, db, server.Addr(), "temtem"), "ERR-X-001", feature, "T")
}

func TestDeletingTheKeyRefreshesEveryInstance(t *testing.T) {
	db, mock, server := setup(t)
	a, b := instance(t, db, server.Addr(), "temtem"), instance(t, db, server.Addr(), "temtem")
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("Old", "D"))
	wantTitle(t, a, "00", "", "Old")
	wantTitle(t, b, "00", "", "Old")

	server.Del(key)
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("New", "D"))
	wantTitle(t, a, "00", "", "New")
	wantTitle(t, b, "00", "", "New")
}

func TestServicesDoNotShareTheCache(t *testing.T) {
	db, mock, server := setup(t)
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("A", "D"))
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("B", "D"))
	wantTitle(t, instance(t, db, server.Addr(), "temtem"), "00", "", "A")
	wantTitle(t, instance(t, db, server.Addr(), "identity"), "00", "", "B")
}

func TestFallsBackToGeneralAndCachesTheMiss(t *testing.T) {
	db, mock, server := setup(t)
	c := instance(t, db, server.Addr(), "temtem")
	mock.ExpectQuery(featureQuery).WithArgs("ERR-X-001", feature).WillReturnRows(rows())
	mock.ExpectQuery(generalQuery).WithArgs("ERR-X-001").WillReturnRows(rows("General", "D"))
	wantTitle(t, c, "ERR-X-001", feature, "General")
	wantTitle(t, c, "ERR-X-001", feature, "General")
}

func TestFixedFallback(t *testing.T) {
	db, mock, server := setup(t)
	c := instance(t, db, server.Addr(), "temtem")
	mock.ExpectQuery(generalQuery).WithArgs("ERR-X-001").WillReturnRows(rows())
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows())
	wantTitle(t, c, "ERR-X-001", "", fallbackError.Title)
	wantTitle(t, c, "00", "", fallbackSuccess.Title)
}

func TestQueryFailureIsNotCached(t *testing.T) {
	db, mock, server := setup(t)
	c := instance(t, db, server.Addr(), "temtem")
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnError(errors.New("connection refused"))
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("OK", "D"))
	wantTitle(t, c, "00", "", fallbackSuccess.Title)
	wantTitle(t, c, "00", "", "OK")
}

func TestCacheExpiresEvenWhenNewEntriesKeepArriving(t *testing.T) {
	db, mock, server := setup(t)
	c := instance(t, db, server.Addr(), "temtem")
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("Old", "D"))
	mock.ExpectQuery(generalQuery).WithArgs("ERR-X-001").WillReturnRows(rows("X", "D"))
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("New", "D"))
	wantTitle(t, c, "00", "", "Old")
	server.FastForward(6 * time.Minute)
	wantTitle(t, c, "ERR-X-001", "", "X")
	server.FastForward(5 * time.Minute)
	wantTitle(t, c, "00", "", "New")
}

func TestCorruptEntryIsReplaced(t *testing.T) {
	db, mock, server := setup(t)
	c := instance(t, db, server.Addr(), "temtem")
	server.HSet(key, "00", "not json")
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("OK", "D"))
	wantTitle(t, c, "00", "", "OK")
	wantTitle(t, c, "00", "", "OK")
}

func TestResolvesAfterRequestIsCancelled(t *testing.T) {
	db, mock, server := setup(t)
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("OK", "D"))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got := instance(t, db, server.Addr(), "temtem").Resolve(ctx, "00", "")
	if got.Title != "OK" {
		t.Errorf("got %+v", got)
	}
}

func TestReadsTheDatabaseWhenRedisIsDown(t *testing.T) {
	db, mock, server := setup(t)
	c := instance(t, db, server.Addr(), "temtem")
	server.Close()
	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("OK", "D"))
	wantTitle(t, c, "00", "", "OK")
}

func TestHangingRedisDelaysTheResponseOnlyBriefly(t *testing.T) {
	db, mock, _ := setup(t)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	mock.ExpectQuery(generalQuery).WithArgs("00").WillReturnRows(rows("OK", "D"))
	start := time.Now()
	wantTitle(t, instance(t, db, ln.Addr().String(), "temtem"), "00", "", "OK")
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("took %s, want about CacheTimeout (200ms)", elapsed)
	}
}
