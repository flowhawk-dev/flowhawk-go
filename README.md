# Flowhawk Go SDK

The OpenTelemetry Go SDK plus business-flow tagging, policy-driven tail sampling, redaction, LLM spans and remote control. It behaves like `@flowhawk/sdk-node` and `flowhawk-sdk` (Python). Go 1.26 or later.

```bash
go get github.com/flowhawk-dev/flowhawk-go
```

Docs: [flowhawk.dev/docs/sending-data](https://flowhawk.dev/docs/sending-data).

## Where it sends

On the hosted service, set these where the service runs. The key is a **Services** key from Settings > API keys.

```
FLOWHAWK_API_KEY=<ingest key>
FLOWHAWK_CONTROL_URL=https://api.flowhawk.dev
OTEL_EXPORTER_OTLP_ENDPOINT=https://ingest.flowhawk.dev
FLOWHAWK_ENVIRONMENT=production
```

Without the two addresses the SDK sends to a Flowhawk on this machine (`http://localhost:4000` and `http://localhost:4318`). Set `FLOWHAWK_ENVIRONMENT` where the service runs in production: flow health, flow alerts and the watcher count `production` and `prod` only, and an SDK with no environment reports `development`.

```go
import flowhawk "github.com/flowhawk-dev/flowhawk-go"

func main() {
	shutdown, err := flowhawk.Init(flowhawk.Options{Service: "payments"}) // APIKey defaults to FLOWHAWK_API_KEY
	if err != nil {
		log.Fatal(err)
	}
	defer shutdown(context.Background())

	client := &http.Client{Transport: flowhawk.Transport(nil)} // carries the flow to the next service
	log := flowhawk.Logger()                                     // log/slog, filtered by the flow's policy

	mux := http.NewServeMux()
	mux.HandleFunc("POST /checkout", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		flowhawk.Count(ctx, "orders.placed", 1, flowhawk.Labels{"plan": "team"})
		log.InfoContext(ctx, "order placed")

		ctx, call := flowhawk.TraceLLM(ctx, flowhawk.LLMRequest{System: "anthropic", Model: "claude-haiku-5-5", Input: prompt})
		// ... call the model ...
		call.Record(flowhawk.LLMResult{Output: text, InputTokens: in, OutputTokens: out})
		call.End(err)
	})
	http.ListenAndServe(":8080", flowhawk.Middleware(mux))
}
```

Background jobs that no route matches: `flowhawk.WithStep(ctx, "payouts", "run-batch", func(ctx context.Context) error { ... })`.

Who a request is for: `flowhawk.SetCustomer(ctx, account.ID)` (an id, not an email). Their page then lists the request, and issues count them. An error you handled yourself: `flowhawk.RecordError(ctx, err)` makes it an issue and counts the request as failed.

## What is traced

- **HTTP servers.** `flowhawk.Middleware(h)` names each request's span after its route (`GET /orders/{id}`, with `http.route`), read from Go's `ServeMux` patterns. With chi, gin or echo, call `flowhawk.SetRoute(ctx, route)` from a middleware (`chi.RouteContext(r.Context()).RoutePattern()`, `c.FullPath()`, `c.Path()`). A panic in a handler is recorded on the span with its stack, so it shows in Issues, and then carries on as it would without the SDK; `WithStep` does the same.
- **Crashes.** A panic nothing recovers, in any goroutine, or a fatal runtime error (concurrent map writes, out of memory) is sent as a FATAL log with its stack, so it shows in Issues. Go runs no code in a crashing program, so `Init` starts a small monitor (your binary run again with `FLOWHAWK_CRASH_MONITOR` set; keep `Init` first in `main`) that receives the runtime's crash report and sends it. As process 1 in a container the report is written to `FLOWHAWK_CRASH_DIR` (default the temp dir) and sent at the next start. The crash still goes to stderr with the same exit code. `Options{NoCrashReports: true}` or `FLOWHAWK_CRASH_REPORTS=off` turns it off; it is off in tests.
- **HTTP clients.** `flowhawk.Transport(nil)`.
- **Databases.** `flowhawk.OpenDB("pgx", dsn)` instead of `sql.Open` (any `database/sql` driver: pgx, lib/pq, MySQL, SQLite, SQL Server, ClickHouse): a span per query with `db.system.name`, `db.query.text` and the line that sent it, and the SQL comment tags added to the query, so `TagSQL` isn't needed. `flowhawk.WrapConnector(c, "postgresql")` for `sql.OpenDB`. For pgx's own pool use `github.com/exaring/otelpgx`, for Redis go-redis's `redisotel`, for MongoDB `otelmongo`: they report into the SDK.
- **gRPC.** `grpc.NewServer(flowhawk.GRPCServer())` and `grpc.NewClient(addr, flowhawk.GRPCClient(), ...)`: spans named by method, with `rpc.method`, and the flow carried to the next service.
- **Queues.** Any OpenTelemetry instrumentation (Kafka through `otelsarama` or franz-go's `kotel`, NATS, SQS through `otelaws`) works unchanged; a consumer span starts a step like a request does.
- **Logs.** `flowhawk.Logger()` or `flowhawk.Handler(next)` for `log/slog`. Lines written through the standard `log` package (and `slog` while its default handler is in place) still go where they went and are also sent, at the level `slog`'s format names; `Options.NoConsoleLogs` or `FLOWHAWK_CONSOLE_LOGS=off` stops that. A warn or error that carries an `error` value (`log.ErrorContext(ctx, "charge failed", "err", err)`) gets the exception type, message and the stack of the call that logged it, so it shows in Issues.

Init sets the global OpenTelemetry tracer, meter and logger providers and the propagator, so any OpenTelemetry instrumentation library (database drivers, gRPC, messaging) works unchanged and its spans are tagged and sampled too.

Tests: `go test ./...` (Go 1.26).
