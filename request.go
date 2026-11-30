// Naming the customer and recording a handled error on the request that is running.
package flowhawk

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// AttrCustomer is the attribute SetCustomer writes.
const AttrCustomer = "user.id"

// requests holds, per trace, the span that stands for the request in this process: its entry span when it has one,
// else the first span this process started for the trace (a server request, a consumer, a job). SetCustomer and
// RecordError write there, because that is the span the customer page and the flow's failure count read. Same in
// every SDK.
var requests = struct {
	sync.Mutex
	spans map[trace.TraceID]sdktrace.ReadWriteSpan
}{spans: map[trace.TraceID]sdktrace.ReadWriteSpan{}}

func rememberRequest(s sdktrace.ReadWriteSpan, entry bool) {
	if p := s.Parent(); entry || !p.IsValid() || p.IsRemote() {
		requests.Lock()
		requests.spans[s.SpanContext().TraceID()] = s
		requests.Unlock()
	}
}

func forgetRequest(s sdktrace.ReadOnlySpan) {
	sc := s.SpanContext()
	requests.Lock()
	if held, ok := requests.spans[sc.TraceID()]; ok && held.SpanContext().SpanID() == sc.SpanID() {
		delete(requests.spans, sc.TraceID())
	}
	requests.Unlock()
}

// requestSpan is the span that stands for the request running in ctx, or the active span when this process started
// none; nil outside a recording span.
func requestSpan(ctx context.Context) trace.Span {
	active := trace.SpanFromContext(ctx)
	sc := active.SpanContext()
	if !sc.IsValid() {
		return nil
	}
	requests.Lock()
	held, ok := requests.spans[sc.TraceID()]
	requests.Unlock()
	if ok && held.IsRecording() {
		return held
	}
	if !active.IsRecording() {
		return nil
	}
	return active
}

// SetCustomer names the customer the running request is for (a user, an account, a tenant: whatever your app calls
// one), as user.id on the request's span. Their page then lists this request, and an issue counts them among the
// people it hit. Send an id, not an email address or a name. It reports false when no request is running or the id
// is empty.
func SetCustomer(ctx context.Context, id string) bool {
	id = strings.TrimSpace(id)
	span := requestSpan(ctx)
	if span == nil || id == "" {
		return false
	}
	span.SetAttributes(attribute.String(AttrCustomer, id))
	if active := trace.SpanFromContext(ctx); active.IsRecording() && active.SpanContext().SpanID() != span.SpanContext().SpanID() {
		active.SetAttributes(attribute.String(AttrCustomer, id))
	}
	return true
}

// RecordError records an error your code handled (so nothing returned it to the server) on the running request: it
// becomes an issue with its stack trace, and the request counts as failed. It reports false when no request is
// running or err is nil.
func RecordError(ctx context.Context, err error) bool {
	span := requestSpan(ctx)
	if span == nil || err == nil {
		return false
	}
	span.RecordError(err, trace.WithStackTrace(true))
	span.SetStatus(codes.Error, fmt.Sprint(err))
	return true
}
