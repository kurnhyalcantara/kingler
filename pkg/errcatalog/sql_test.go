package errcatalog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// --- minimal in-memory database/sql driver -------------------------------

type queryResult struct {
	rows [][]driver.Value // each row: title, description
	err  error
}

type fakeDB struct {
	handler func(query string, args []driver.NamedValue) queryResult
	queries []string
}

type fakeConnector struct{ db *fakeDB }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return &fakeConn{db: c.db}, nil }
func (c fakeConnector) Driver() driver.Driver                        { return nil }

type fakeConn struct{ db *fakeDB }

func (*fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (*fakeConn) Close() error                        { return nil }
func (*fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }

func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.queries = append(c.db.queries, query)
	res := c.db.handler(query, args)
	if res.err != nil {
		return nil, res.err
	}
	return &fakeRows{rows: res.rows}, nil
}

type fakeRows struct {
	rows [][]driver.Value
	i    int
}

func (*fakeRows) Columns() []string { return []string{"title", "description"} }
func (*fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

func newFake(t *testing.T, h func(query string, args []driver.NamedValue) queryResult) (*sql.DB, *fakeDB) {
	t.Helper()
	f := &fakeDB{handler: h}
	db := sql.OpenDB(fakeConnector{db: f})
	t.Cleanup(func() { _ = db.Close() })
	return db, f
}

// tables answers feature/general queries from fixed rows.
func tables(feature, general map[string][]driver.Value) func(string, []driver.NamedValue) queryResult {
	return func(q string, args []driver.NamedValue) queryResult {
		switch {
		case strings.Contains(q, TableFeature):
			if row, ok := feature[args[0].Value.(string)+"|"+args[1].Value.(string)]; ok {
				return queryResult{rows: [][]driver.Value{row}}
			}
		case strings.Contains(q, TableGeneral):
			if row, ok := general[args[0].Value.(string)]; ok {
				return queryResult{rows: [][]driver.Value{row}}
			}
		}
		return queryResult{}
	}
}

// --- tests ----------------------------------------------------------------

func TestNewSQLRequiresDB(t *testing.T) {
	if _, err := NewSQL(&SQLConfig{}); err == nil {
		t.Fatal("expected error without DB")
	}
	if _, err := NewSQL(nil); err == nil {
		t.Fatal("expected error for nil config")
	}
}

func TestSQLFeatureWinsOverGeneral(t *testing.T) {
	db, _ := newFake(t, tables(
		map[string][]driver.Value{"E1|login": {"feature title", "feature desc"}},
		map[string][]driver.Value{"E1": {"general title", "general desc"}},
	))
	cat, _ := NewSQL(&SQLConfig{DB: db})

	if got := cat.Lookup(context.Background(), "login", "E1"); got != (Message{"feature title", "feature desc"}) {
		t.Fatalf("got %+v", got)
	}
}

func TestSQLFallsBackToGeneralWhenFeatureMissing(t *testing.T) {
	db, f := newFake(t, tables(nil, map[string][]driver.Value{"E1": {"general title", "general desc"}}))
	cat, _ := NewSQL(&SQLConfig{DB: db})

	if got := cat.Lookup(context.Background(), "login", "E1"); got != (Message{"general title", "general desc"}) {
		t.Fatalf("got %+v", got)
	}
	if len(f.queries) != 2 {
		t.Fatalf("expected feature then general query, got %v", f.queries)
	}
}

func TestSQLEmptyFeatureSkipsFeatureTable(t *testing.T) {
	db, f := newFake(t, tables(nil, map[string][]driver.Value{"E1": {"general title", "general desc"}}))
	cat, _ := NewSQL(&SQLConfig{DB: db})

	cat.Lookup(context.Background(), "", "E1")

	if len(f.queries) != 1 || !strings.Contains(f.queries[0], TableGeneral) {
		t.Fatalf("queries = %v", f.queries)
	}
}

func TestSQLUnknownCodeUsesDefault(t *testing.T) {
	db, _ := newFake(t, tables(nil, nil))

	got := mustCat(t, &SQLConfig{DB: db}).Lookup(context.Background(), "login", "ERR-X")
	if got.Title == "" || !strings.Contains(got.Desc, "ERR-X") {
		t.Fatalf("built-in default expected, got %+v", got)
	}

	got = mustCat(t, &SQLConfig{DB: db, Default: Message{Title: "oops", Desc: "later"}}).Lookup(context.Background(), "login", "ERR-X")
	if got != (Message{"oops", "later"}) {
		t.Fatalf("custom default expected, got %+v", got)
	}
}

func TestSQLEmptyColumnsAreFilledFromDefault(t *testing.T) {
	db, _ := newFake(t, tables(nil, map[string][]driver.Value{"E1": {"only title", nil}}))
	cat := mustCat(t, &SQLConfig{DB: db, Default: Message{Title: "t", Desc: "default desc"}})

	if got := cat.Lookup(context.Background(), "", "E1"); got != (Message{"only title", "default desc"}) {
		t.Fatalf("got %+v", got)
	}
}

func TestSQLCachesResultsIncludingNotFound(t *testing.T) {
	db, f := newFake(t, tables(nil, map[string][]driver.Value{"E1": {"t", "d"}}))
	cat := mustCat(t, &SQLConfig{DB: db})
	ctx := context.Background()

	cat.Lookup(ctx, "", "E1")
	cat.Lookup(ctx, "", "E1")
	cat.Lookup(ctx, "", "MISSING")
	cat.Lookup(ctx, "", "MISSING")

	if len(f.queries) != 2 {
		t.Fatalf("expected 2 queries (one per distinct code), got %d", len(f.queries))
	}
}

func TestSQLCacheExpires(t *testing.T) {
	db, f := newFake(t, tables(nil, map[string][]driver.Value{"E1": {"t", "d"}}))
	cat := mustCat(t, &SQLConfig{DB: db, CacheTTL: time.Minute}).(*sqlCatalog)
	now := time.Unix(1000, 0)
	cat.now = func() time.Time { return now }
	ctx := context.Background()

	cat.Lookup(ctx, "", "E1")
	now = now.Add(30 * time.Second)
	cat.Lookup(ctx, "", "E1")
	now = now.Add(31 * time.Second)
	cat.Lookup(ctx, "", "E1")

	if len(f.queries) != 2 {
		t.Fatalf("expected a re-query after expiry, got %d queries", len(f.queries))
	}
}

func TestSQLCacheDisabled(t *testing.T) {
	db, f := newFake(t, tables(nil, map[string][]driver.Value{"E1": {"t", "d"}}))
	cat := mustCat(t, &SQLConfig{DB: db, CacheTTL: -1})

	cat.Lookup(context.Background(), "", "E1")
	cat.Lookup(context.Background(), "", "E1")

	if len(f.queries) != 2 {
		t.Fatalf("expected no caching, got %d queries", len(f.queries))
	}
}

func TestSQLQueryErrorFallsThroughAndIsNotCached(t *testing.T) {
	failing := true
	db, f := newFake(t, func(q string, args []driver.NamedValue) queryResult {
		if failing {
			return queryResult{err: errors.New("connection lost")}
		}
		return queryResult{rows: [][]driver.Value{{"t", "d"}}}
	})
	cat := mustCat(t, &SQLConfig{DB: db})
	ctx := context.Background()

	if got := cat.Lookup(ctx, "login", "E1"); !strings.Contains(got.Desc, "E1") {
		t.Fatalf("default expected on failure, got %+v", got)
	}
	failing = false
	if got := cat.Lookup(ctx, "login", "E1"); got != (Message{"t", "d"}) {
		t.Fatalf("failure must not be cached, got %+v (queries=%d)", got, len(f.queries))
	}
}

func TestSQLPlaceholderStyles(t *testing.T) {
	db, f := newFake(t, tables(nil, nil))

	mustCat(t, &SQLConfig{DB: db}).Lookup(context.Background(), "login", "E1")
	if !strings.Contains(f.queries[0], "rc = $1 AND type = $2") {
		t.Fatalf("dollar style expected: %q", f.queries[0])
	}

	f.queries = nil
	mustCat(t, &SQLConfig{DB: db, Placeholder: PlaceholderQuestion}).Lookup(context.Background(), "login", "E1")
	if !strings.Contains(f.queries[0], "rc = ? AND type = ?") {
		t.Fatalf("question style expected: %q", f.queries[0])
	}
}

func mustCat(t *testing.T, cfg *SQLConfig) Catalog {
	t.Helper()
	cat, err := NewSQL(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return cat
}
