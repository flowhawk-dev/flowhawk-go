package flowhawk

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"time"

	"github.com/XSAM/otelsql"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Databases through database/sql: OpenDB is sql.Open with a span for every query (db.system.name,
// db.query.text, errors), the code location that sent it, and the SQL comment tags (flow, step, service, and the
// traceparent on sampled traces) added to the query, so TagSQL isn't needed:
//
//	db, err := flowhawk.OpenDB("pgx", os.Getenv("DATABASE_URL"))   // or "postgres", "mysql", "sqlite3", "sqlserver"
//
// WrapConnector does the same for sql.OpenDB(connector). pgx's own pool (pgxpool) takes a tracer instead
// (github.com/exaring/otelpgx); go-redis has redisotel; both report into the SDK's providers.

// otelsqlScope is otelsql's tracer name.
const otelsqlScope = "github.com/XSAM/otelsql"

// OpenDB opens a traced database/sql pool. Extra otelsql options are applied after the SDK's.
func OpenDB(driverName, dsn string, opts ...otelsql.Option) (*sql.DB, error) {
	return otelsql.Open(driverName, dsn, dbOptions(dbSystem(driverName), dsn, opts)...)
}

// WrapConnector traces a database/sql connector: sql.OpenDB(flowhawk.WrapConnector(c, "postgresql")).
// system is the db.system.name value (postgresql, mysql, sqlite, microsoft.sql_server, ...).
func WrapConnector(c driver.Connector, system string, opts ...otelsql.Option) *sql.DB {
	return otelsql.OpenDB(c, dbOptions(system, "", opts)...)
}

func dbOptions(system, dsn string, extra []otelsql.Option) []otelsql.Option {
	attrs := []attribute.KeyValue{}
	if system != "" {
		// Both names: db.system.name is the stable one, db.system what older readers look for.
		attrs = append(attrs, attribute.String("db.system.name", system), attribute.String("db.system", system))
	}
	if dsn != "" {
		attrs = append(attrs, otelsql.AttributesFromDSN(dsn)...)
	}
	opts := []otelsql.Option{
		otelsql.WithAttributes(attrs...),
		otelsql.WithSpanNameFormatter(dbSpanName),
		otelsql.WithSpanOptions(otelsql.SpanOptions{
			// Pool housekeeping and row iteration are noise next to the query itself.
			OmitConnResetSession: true,
			OmitConnectorConnect: true,
			OmitRows:             true,
			DisableErrSkip:       true,
		}),
		otelsql.WithSQLCommenter(true),
		otelsql.WithTextMapPropagator(sqlCommentPropagator{}),
	}
	return append(opts, extra...)
}

// dbSystem maps common database/sql driver names to db.system.name.
func dbSystem(driverName string) string {
	switch strings.ToLower(driverName) {
	case "postgres", "pgx", "pgx/v5", "pq", "cloudsqlpostgres":
		return "postgresql"
	case "mysql":
		return "mysql"
	case "sqlite", "sqlite3", "libsql":
		return "sqlite"
	case "sqlserver", "mssql", "azuresql":
		return "microsoft.sql_server"
	case "clickhouse":
		return "clickhouse"
	case "oracle", "godror", "oci8":
		return "oracle.db"
	case "snowflake":
		return "snowflake"
	case "duckdb":
		return "duckdb"
	}
	return "other_sql"
}

// dbSpanName names a query span by its operation ("SELECT", "INSERT", ...), as OpenTelemetry's database
// conventions do when there is no summary; other calls keep otelsql's name (sql.tx.commit, ...).
func dbSpanName(_ context.Context, method otelsql.Method, query string) string {
	if query != "" {
		q := strings.TrimLeft(query, " \t\r\n(")
		if i := strings.IndexAny(q, " \t\r\n(;"); i > 0 {
			q = q[:i]
		}
		if q != "" && len(q) <= 20 {
			return strings.ToUpper(q)
		}
	}
	return string(method)
}

// sqlCommentPropagator gives otelsql's SQL commenter the same tags as TagSQL.
type sqlCommentPropagator struct{}

func (sqlCommentPropagator) Inject(ctx context.Context, c propagation.TextMapCarrier) {
	st := sqlComments.Load()
	if st == nil || !st.on {
		return
	}
	fs, inFlow := FlowOf(ctx)
	var tags [][2]string
	if inFlow {
		tags = append(tags, [2]string{"flow", fs.Flow})
	}
	if st.service != "" {
		tags = append(tags, [2]string{"service", st.service})
	}
	if inFlow {
		tags = append(tags, [2]string{"step", fs.Step})
	}
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() && TraceHash(sc.TraceID()) < current().RateFor(fs.Flow, time.Now()) {
		tags = append(tags, [2]string{"traceparent", fmt.Sprintf("00-%s-%s-%02x", sc.TraceID(), sc.SpanID(), byte(sc.TraceFlags())&1)})
	}
	if !inFlow && len(tags) < 2 {
		return // only the service name: not worth changing the query text (as SQLComment)
	}
	for _, t := range tags {
		c.Set(t[0], t[1])
	}
}

func (sqlCommentPropagator) Extract(ctx context.Context, _ propagation.TextMapCarrier) context.Context {
	return ctx
}

func (sqlCommentPropagator) Fields() []string { return nil }
