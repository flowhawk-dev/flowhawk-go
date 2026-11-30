package flowhawk

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func TestSetCustomerAndRecordErrorReachTheRequestSpanFromAChild(t *testing.T) {
	withConfig(t, mustConfig(t, ""))
	tp, exp := provider("web", func() *stepInstruments { return nil })
	tr := tp.Tracer("t")
	// Outside a request there is nothing to name.
	if SetCustomer(context.Background(), "u1") || RecordError(context.Background(), errors.New("x")) {
		t.Fatal("no request is running")
	}
	ctx, root := tr.Start(context.Background(), "POST", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("http.method", "POST"), attribute.String("http.target", "/checkout")))
	ctx, child := tr.Start(ctx, "handler")
	if SetCustomer(ctx, "  ") {
		t.Fatal("an empty id names nobody")
	}
	if !SetCustomer(ctx, " 42 ") || !RecordError(ctx, errors.New("card declined")) {
		t.Fatal("a request is running")
	}
	if RecordError(ctx, nil) {
		t.Fatal("nil is not an error")
	}
	child.End()
	root.End()
	for _, s := range exp.GetSpans() {
		if got := attrMap(s.Attributes)[AttrCustomer]; got != "42" {
			t.Fatalf("%s: user.id = %q", s.Name, got)
		}
		if s.Name != "POST" {
			continue
		}
		if attrMap(s.Attributes)[AttrEntry] != "true" || s.Status.Code != codes.Error || s.Status.Description != "card declined" {
			t.Fatalf("request span: %+v %+v", s.Attributes, s.Status)
		}
		if len(s.Events) != 1 || attrMap(s.Events[0].Attributes)["exception.message"] != "card declined" {
			t.Fatalf("events: %+v", s.Events)
		}
	}
	// The request ended: its span is no longer held.
	if len(requests.spans) != 0 {
		t.Fatalf("held %d spans", len(requests.spans))
	}
}
