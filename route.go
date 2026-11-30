package flowhawk

import (
	"context"
	"fmt"
	"net/http"
	"runtime/debug"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Middleware traces incoming HTTP requests (otelhttp), so they can be matched to business steps. Once the router
// has picked a handler, the span is named after the route ("GET /orders/{id}") and carries http.route: Go's
// ServeMux patterns are read automatically, other routers call SetRoute. A panic is recorded on the span as an
// exception with its stack, the span is marked as an error, and the panic carries on to the server as before.
func Middleware(h http.Handler) http.Handler {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		defer func() {
			// ServeMux sets r.Pattern on this request once it has matched a route.
			if route := routeOfPattern(r.Pattern); route != "" {
				nameByRoute(span, r.Method, route)
			}
		}()
		defer recordPanic(span)
		h.ServeHTTP(w, r)
	})
	return otelhttp.NewHandler(inner, "http.server", otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
		// Called again after the handler when ServeMux matched a pattern.
		if route := routeOfPattern(r.Pattern); route != "" {
			return r.Method + " " + route
		}
		return r.Method
	}))
}

// SetRoute names the request's server span after its route template, for routers other than ServeMux:
//
//	chi:  flowhawk.SetRoute(r.Context(), chi.RouteContext(r.Context()).RoutePattern())  (in a middleware, after next)
//	gin:  flowhawk.SetRoute(c.Request.Context(), c.FullPath())
//	echo: flowhawk.SetRoute(c.Request().Context(), c.Path())
func SetRoute(ctx context.Context, route string) {
	if route == "" {
		return
	}
	span := trace.SpanFromContext(ctx)
	method := ""
	if ro, ok := span.(interface{ Attributes() []attribute.KeyValue }); ok {
		method = attrString(ro.Attributes(), "http.request.method", "http.method")
	}
	nameByRoute(span, method, route)
}

func nameByRoute(span trace.Span, method, route string) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(attribute.String("http.route", route))
	if method != "" {
		span.SetName(method + " " + route)
	} else {
		span.SetName(route)
	}
}

// routeOfPattern is the path part of a ServeMux pattern ("[METHOD ][HOST]/path"): "GET api.example.com/orders/{id}"
// gives "/orders/{id}".
func routeOfPattern(p string) string {
	if i := strings.IndexByte(p, ' '); i >= 0 {
		p = strings.TrimLeft(p[i+1:], " \t")
	}
	if i := strings.IndexByte(p, '/'); i > 0 {
		p = p[i:]
	}
	if !strings.HasPrefix(p, "/") {
		return ""
	}
	return p
}

// recordPanic, deferred, records a panic on the span as an exception (type, message and the goroutine's stack)
// and marks it as an error, then panics again with the same value, so the program behaves as without the SDK.
func recordPanic(span trace.Span) {
	v := recover()
	if v == nil {
		return
	}
	if span.IsRecording() {
		msg := fmt.Sprint(v)
		typ := fmt.Sprintf("%T", v)
		if err, ok := v.(error); ok {
			msg = err.Error()
		}
		span.AddEvent("exception", trace.WithAttributes(
			attribute.String("exception.type", typ),
			attribute.String("exception.message", msg),
			attribute.String("exception.stacktrace", "panic: "+msg+"\n\n"+string(debug.Stack())),
		))
		span.SetStatus(codes.Error, msg)
	}
	panic(v)
}
