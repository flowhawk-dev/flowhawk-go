package flowhawk

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
)

// App logs and errors in logs, the Go side of the Node SDK's console capture:
//   - Lines written through the standard log package (log.Printf, and slog.Info and friends while slog's default
//     handler is in place) are still written where they went, and also sent to Flowhawk with scope "console" and
//     log.source=console, at the level slog's default format names (INFO, WARN, ERROR), else INFO.
//     Options.NoConsoleLogs or FLOWHAWK_CONSOLE_LOGS=off turns it off.
//   - A warn or error record that carries an error value gets exception.type, exception.message and
//     exception.stacktrace (the stack of the call that logged it; Go errors carry none), so it shows in Issues.

func firstError(r slog.Record) error {
	var found error
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Resolve().Any().(error); ok && err != nil {
			found = err
			return false
		}
		return true
	})
	return found
}

func exceptionAttrs(err error, stack string) []slog.Attr {
	return []slog.Attr{
		slog.String("exception.type", fmt.Sprintf("%T", err)),
		slog.String("exception.message", err.Error()),
		slog.String("exception.stacktrace", stack),
	}
}

// callerStack renders the stack of the call that logged, in the format of a Go panic, leaving out the slog, log and
// SDK frames in between.
func callerStack() string {
	pcs := make([]uintptr, 64)
	n := runtime.Callers(2, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	var b strings.Builder
	b.WriteString("goroutine [running]:\n")
	for {
		f, more := frames.Next()
		if !internalFrame(f.Function) {
			fmt.Fprintf(&b, "%s(...)\n\t%s:%d\n", f.Function, f.File, f.Line)
		}
		if !more {
			break
		}
	}
	return b.String()
}

func internalFrame(fn string) bool {
	if strings.Contains(fn, ".Test") {
		return false // this package's own tests
	}
	for _, p := range []string{"log/slog.", "log.", "runtime.", "github.com/flowhawk-dev/flowhawk-go.", "go.opentelemetry.io/"} {
		if strings.HasPrefix(fn, p) {
			return true
		}
	}
	return false
}

var (
	reLogDate  = regexp.MustCompile(`^(\d{4}/\d{2}/\d{2} )?(\d{2}:\d{2}:\d{2}(\.\d+)? )?`)
	reLogLevel = regexp.MustCompile(`^(DEBUG|INFO|WARN|ERROR)(\+\d+)? `)
)

var consoleLevels = map[string]slog.Level{"DEBUG": slog.LevelDebug, "INFO": slog.LevelInfo, "WARN": slog.LevelWarn, "ERROR": slog.LevelError}

// parseConsoleLine splits a line of the standard log package into its level and message, dropping the log
// package's date and time (the record has its own) but keeping any prefix the app set.
func parseConsoleLine(prefix, line string) (slog.Level, string) {
	line = strings.TrimRight(line, "\r\n")
	msg := strings.TrimPrefix(line, prefix)
	msg = reLogDate.ReplaceAllString(msg, "")
	level := slog.LevelInfo
	if m := reLogLevel.FindStringSubmatch(msg); m != nil {
		level = consoleLevels[m[1]]
		msg = msg[len(m[0]):]
	}
	if prefix != "" && strings.HasPrefix(line, prefix) {
		msg = prefix + msg
	}
	return level, msg
}

// consoleWriter receives what the log package writes, one call per line.
type consoleWriter struct {
	h slog.Handler
}

func (c consoleWriter) Write(p []byte) (int, error) {
	for _, line := range bytes.Split(bytes.TrimRight(p, "\n"), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		level, msg := parseConsoleLine(log.Prefix(), string(line))
		ctx := context.Background()
		if !c.h.Enabled(ctx, level) {
			continue
		}
		r := slog.NewRecord(time.Now(), level, msg, 0)
		r.AddAttrs(slog.String("log.source", "console"))
		_ = c.h.Handle(ctx, r)
	}
	return len(p), nil
}

var console struct {
	sync.Mutex
	on   bool
	prev io.Writer
}

func consoleHandler() slog.Handler {
	return policyHandler{otelslog.NewHandler("console")}
}

// startConsoleLogs tees the standard log package's output to Flowhawk.
func startConsoleLogs() {
	console.Lock()
	defer console.Unlock()
	if console.on {
		return
	}
	// OpenTelemetry reports export errors through the log package by default; send them straight to stderr, or
	// a failing export would be logged, captured and exported again.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { fmt.Fprintf(os.Stderr, "[flowhawk-sdk] %v\n", err) }))
	console.prev = log.Writer()
	log.SetOutput(io.MultiWriter(console.prev, consoleWriter{consoleHandler()}))
	console.on = true
}

func stopConsoleLogs() {
	console.Lock()
	defer console.Unlock()
	if !console.on {
		return
	}
	log.SetOutput(console.prev)
	console.on, console.prev = false, nil
}
