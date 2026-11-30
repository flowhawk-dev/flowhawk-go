package flowhawk

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func spanAttr(s tracetest.SpanStub, key string) string {
	for _, a := range s.Attributes {
		if string(a.Key) == key {
			return a.Value.Emit()
		}
	}
	return ""
}

func useProvider(t *testing.T, service string) *tracetest.InMemoryExporter {
	tp, exp := provider(service, func() *stepInstruments { return nil })
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return exp
}

func TestMiddlewareNamesSpanByServeMuxRouteAndRecordsPanics(t *testing.T) {
	withConfig(t, mustConfig(t, ""))
	exp := useProvider(t, "web")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("POST api.example.com/pay", func(w http.ResponseWriter, r *http.Request) { panic(errors.New("card declined")) })
	h := Middleware(mux)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/orders/42", nil))
	func() {
		defer func() {
			if v := recover(); v == nil || v.(error).Error() != "card declined" {
				t.Errorf("the panic must carry on unchanged, got %v", v)
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "http://api.example.com/pay", nil))
	}()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/nowhere", nil))
	s := exp.GetSpans()
	if len(s) != 3 {
		t.Fatalf("%d spans", len(s))
	}
	if s[0].Name != "GET /orders/{id}" || spanAttr(s[0], "http.route") != "/orders/{id}" {
		t.Errorf("route span %q %q", s[0].Name, spanAttr(s[0], "http.route"))
	}
	// What is exported: one exception event, the one with the stack (the SDK's own copy without it is left out).
	evs := finalize(s[1].Snapshot(), nil, Decision{Keep: true, SampleRate: 1}).Events()
	if s[1].Name != "POST /pay" || s[1].Status.Code != codes.Error || len(evs) != 1 {
		t.Fatalf("panic span %q %v %v", s[1].Name, s[1].Status, evs)
	}
	ev := map[string]string{}
	for _, a := range evs[0].Attributes {
		ev[string(a.Key)] = a.Value.Emit()
	}
	if evs[0].Name != "exception" || ev["exception.type"] != "*errors.errorString" || ev["exception.message"] != "card declined" ||
		!strings.Contains(ev["exception.stacktrace"], "TestMiddlewareNamesSpanByServeMuxRouteAndRecordsPanics") {
		t.Errorf("exception event %v", ev)
	}
	// No route matched (404): the span keeps the method name and gets no route.
	if s[2].Name != "GET" || spanAttr(s[2], "http.route") != "" {
		t.Errorf("unmatched %q", s[2].Name)
	}
}

func TestSetRouteForOtherRouters(t *testing.T) {
	exp := useProvider(t, "web")
	h := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetRoute(r.Context(), "/users/:id") // what a chi, gin or echo middleware passes
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("DELETE", "/users/7", nil))
	if s := exp.GetSpans()[0]; s.Name != "DELETE /users/:id" || spanAttr(s, "http.route") != "/users/:id" {
		t.Errorf("%q", s.Name)
	}
}

func TestRouteOfPattern(t *testing.T) {
	for p, want := range map[string]string{"GET /orders/{id}": "/orders/{id}", "/static/": "/static/", "api.example.com/x": "/x", "POST  example.com/a/{b...}": "/a/{b...}", "": ""} {
		if got := routeOfPattern(p); got != want {
			t.Errorf("%q: %q, want %q", p, got, want)
		}
	}
}

func TestWithStepRecordsAPanicAndCarriesOn(t *testing.T) {
	exp := useProvider(t, "jobs")
	func() {
		defer func() { _ = recover() }()
		_ = WithStep(context.Background(), "payouts", "run-batch", func(ctx context.Context) error { panic("bank down") })
	}()
	s := exp.GetSpans()[0]
	evs := finalize(s.Snapshot(), nil, Decision{Keep: true, SampleRate: 1}).Events()
	if s.Status.Code != codes.Error || len(evs) != 1 || evs[0].Name != "exception" || eventAttr(evs[0], "exception.stacktrace") == "" {
		t.Errorf("%v %v", s.Status, evs)
	}
}

func TestErrorLogsCarryTheExceptionAndTheCallStack(t *testing.T) {
	setApplied("", nil)
	rec := &recordHandler{}
	log := slog.New(policyHandler{rec})
	err := errors.New("timeout talking to stripe")
	log.Error("charge failed", "err", err, "order", "o-1")
	log.Info("retrying", "err", err)
	a := recAttrs(rec.recs[0])
	if a["exception.type"] != "*errors.errorString" || a["exception.message"] != "timeout talking to stripe" ||
		!strings.Contains(a["exception.stacktrace"], "TestErrorLogsCarryTheExceptionAndTheCallStack") ||
		strings.Contains(a["exception.stacktrace"], "log/slog.") || a["order"] != "o-1" {
		t.Errorf("error record %v", a)
	}
	if _, ok := recAttrs(rec.recs[1])["exception.type"]; ok {
		t.Error("info records don't become issues")
	}
}

func TestParseConsoleLine(t *testing.T) {
	cases := []struct {
		prefix, line, msg string
		level             slog.Level
	}{
		{"", "2026/11/18 21:00:00 server started on :8080\n", "server started on :8080", slog.LevelInfo},
		{"", "2026/11/18 21:00:00 ERROR payment failed order=o-1", "payment failed order=o-1", slog.LevelError},
		{"", "WARN slow query", "slow query", slog.LevelWarn},
		{"[api] ", "[api] 2026/11/18 21:00:00.123456 listening", "[api] listening", slog.LevelInfo},
		{"", "http: panic serving 10.0.0.1:1234: boom", "http: panic serving 10.0.0.1:1234: boom", slog.LevelInfo},
	}
	for _, c := range cases {
		level, msg := parseConsoleLine(c.prefix, c.line)
		if level != c.level || msg != c.msg {
			t.Errorf("%q: %v %q", c.line, level, msg)
		}
	}
}

func TestConsoleLogsAreTeedAndStillWrittenWhereTheyWent(t *testing.T) {
	setApplied("", nil)
	var out bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(prevOut); log.SetFlags(prevFlags) })
	rec := &recordHandler{}
	console.Lock()
	console.prev = log.Writer()
	log.SetOutput(io.MultiWriter(console.prev, consoleWriter{policyHandler{rec}}))
	console.on = true
	console.Unlock()
	log.Printf("order %s placed", "o-1")
	slog.Error("charge failed", "order", "o-2") // slog's default handler writes through the log package
	stopConsoleLogs()
	log.Print("after stop")
	if !strings.Contains(out.String(), "order o-1 placed") || !strings.Contains(out.String(), "after stop") {
		t.Errorf("app output changed: %q", out.String())
	}
	if len(rec.recs) != 2 {
		t.Fatalf("%d records", len(rec.recs))
	}
	if r := rec.recs[0]; r.Message != "order o-1 placed" || r.Level != slog.LevelInfo || recAttrs(r)["log.source"] != "console" {
		t.Errorf("first %v %q %v", r.Level, r.Message, recAttrs(r))
	}
	if r := rec.recs[1]; r.Message != "charge failed order=o-2" || r.Level != slog.LevelError {
		t.Errorf("second %v %q", r.Level, r.Message)
	}
}

// fakeDB is a database/sql driver that records the SQL it receives.
type fakeDB struct {
	mu   sync.Mutex
	sent []string
}

type fakeConn struct{ db *fakeDB }

func (d *fakeDB) Open(string) (driver.Conn, error) { return fakeConn{d}, nil }
func (c fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}
func (c fakeConn) Close() error              { return nil }
func (c fakeConn) Begin() (driver.Tx, error) { return nil, errors.New("not supported") }
func (c fakeConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.sent = append(c.db.sent, q)
	if strings.Contains(q, "broken") {
		return nil, errors.New("syntax error")
	}
	return driver.RowsAffected(1), nil
}

func TestOpenDBTracesQueriesAndTagsThemWithTheFlow(t *testing.T) {
	SetSQLComments(true, "orders")
	t.Cleanup(func() { sqlComments.Store(nil) })
	withConfig(t, mustConfig(t, ""))
	exp := useProvider(t, "orders")
	fd := &fakeDB{}
	sql.Register("flowhawk-fake", fd)
	db, err := OpenDB("flowhawk-fake", "postgres://db.internal:5432/shop")
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := otel.Tracer("t").Start(context.Background(), "handler")
	span.SetAttributes(attribute.String(AttrFlow, "checkout"))
	_ = WithStep(context.Background(), "checkout", "place-order", func(ctx context.Context) error {
		_, err := db.ExecContext(ctx, "INSERT INTO orders VALUES (1)")
		_, _ = db.ExecContext(ctx, "UPDATE broken")
		return err
	})
	_, _ = db.ExecContext(ctx, "DELETE FROM carts")
	span.End()
	if !strings.HasPrefix(fd.sent[0], "INSERT INTO orders VALUES (1) /*flow='checkout',service='orders',step='place-order'") {
		t.Errorf("tagged query %q", fd.sent[0])
	}
	if fd.sent[2] != "DELETE FROM carts" {
		t.Errorf("outside a flow the query stays as it is: %q", fd.sent[2])
	}
	var ins, bad tracetest.SpanStub
	for _, s := range exp.GetSpans() {
		switch s.Name {
		case "INSERT":
			ins = s
		case "UPDATE":
			bad = s
		}
	}
	if spanAttr(ins, "db.system.name") != "other_sql" || spanAttr(ins, "db.query.text") != "INSERT INTO orders VALUES (1)" ||
		spanAttr(ins, AttrFlow) != "checkout" || !strings.HasPrefix(spanAttr(ins, "code.file.path"), "depth_test.go") {
		t.Errorf("query span %v", ins.Attributes)
	}
	if bad.Status.Code != codes.Error {
		t.Errorf("failed query %v", bad.Status)
	}
	if dbSystem("pgx") != "postgresql" || dbSystem("mysql") != "mysql" || dbSystem("sqlite3") != "sqlite" {
		t.Error("db systems")
	}
}
