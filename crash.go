package flowhawk

// A panic nothing recovered, in any goroutine, and a fatal runtime error (concurrent map writes, out of memory) end
// a Go program without any hook running in it. The runtime can still write the crash report to a file of our
// choosing (runtime/debug.SetCrashOutput, Go 1.23), so Init sends it as a FATAL log with exception.type,
// exception.message, exception.stacktrace and error.mechanism, like the uncaught-exception logs of the other SDKs:
//
//   - Normally Init starts a small monitor: the same executable, run again with FLOWHAWK_CRASH_MONITOR set, whose
//     Init call waits for the crash report on its stdin and sends it when the app exits. This is the pattern the
//     SetCrashOutput docs describe; it is why Init should be the first thing in main.
//   - As process 1 (the app is the container's entry point) a monitor would be killed with the app, so the report
//     goes to a file in FLOWHAWK_CRASH_DIR (default the temp dir) and is sent the next time the app starts in that
//     container (a restart policy, or a volume mounted there).
//
// The crash still goes to stderr and the exit code doesn't change. Off in tests, with Options.NoCrashReports or
// FLOWHAWK_CRASH_REPORTS=off.

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

const crashChildEnv = "FLOWHAWK_CRASH_MONITOR"

// crashMonitor holds the started monitor so it isn't collected; nil when none runs.
var crashMonitor *exec.Cmd

func crashReportsOn(o Options) bool {
	switch os.Getenv("FLOWHAWK_CRASH_REPORTS") {
	case "off":
		return false
	case "on":
		return !o.NoCrashReports
	}
	// A test binary run again would run the tests again.
	return !o.NoCrashReports && !testing.Testing()
}

func crashFile(o Options) string {
	dir := os.Getenv("FLOWHAWK_CRASH_DIR")
	if dir == "" {
		dir = os.TempDir()
	}
	name := strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' || r == ':' || r == ' ' {
			return '_'
		}
		return r
	}, o.Service)
	return filepath.Join(dir, "flowhawk-crash-"+name+".txt")
}

func startCrashReports(o Options) {
	if os.Getpid() == 1 || os.Getenv("FLOWHAWK_CRASH_MODE") == "file" {
		f, err := os.OpenFile(crashFile(o), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return
		}
		_ = debug.SetCrashOutput(f, debug.CrashOptions{})
		_ = f.Close() // SetCrashOutput keeps its own copy
		return
	}
	exe, err := os.Executable()
	if err != nil {
		return
	}
	r, w, err := os.Pipe()
	if err != nil {
		return
	}
	cmd := exec.Command(exe, os.Args[1:]...)
	cmd.Env = append(os.Environ(), crashChildEnv+"=1")
	cmd.Stdin = r
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		return
	}
	_ = r.Close()
	if err := debug.SetCrashOutput(w, debug.CrashOptions{}); err != nil {
		_ = w.Close()
		_ = cmd.Process.Kill()
		return
	}
	_ = w.Close()
	crashMonitor = cmd
	// The monitor exits when this process does; reap it so it never lingers as a zombie of ours.
	go func() { _ = cmd.Wait() }()
}

// runCrashMonitor is Init in the monitor process: wait for the app to exit, send its crash report if it crashed.
func runCrashMonitor(o Options) {
	// Ctrl-C and SIGTERM are meant for the app; the monitor ends when the app's end closes its stdin.
	signal.Ignore(os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	report, _ := io.ReadAll(os.Stdin)
	if len(bytes.TrimSpace(report)) > 0 {
		sendCrash(o, string(report), false)
	}
	os.Exit(0)
}

// takePendingCrash reads and removes the report a crash before this start left in the crash file.
func takePendingCrash(o Options) string {
	path := crashFile(o)
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	_ = os.Remove(path)
	return string(bytes.TrimSpace(b))
}

var crashHead = regexp.MustCompile(`(?m)^(panic|fatal error): (.*)$`)

// parseCrash splits the runtime's crash report into exception.type and exception.message.
func parseCrash(report string) (typ, message string) {
	m := crashHead.FindStringSubmatch(report)
	if m == nil {
		return "fatal error", strings.TrimSpace(strings.SplitN(report, "\n", 2)[0])
	}
	return m[1], strings.TrimSuffix(strings.TrimSpace(m[2]), " [recovered]")
}

func crashRecord(report string, previousRun bool) otellog.Record {
	typ, message := parseCrash(report)
	var r otellog.Record
	r.SetTimestamp(time.Now())
	r.SetSeverity(otellog.SeverityFatal)
	r.SetSeverityText("FATAL")
	r.SetBody(attribute.StringValue("Uncaught " + typ + ": " + message))
	attrs := []attribute.KeyValue{
		attribute.String("exception.type", typ),
		attribute.String("exception.message", message),
		attribute.String("exception.stacktrace", strings.TrimSpace(report)),
		attribute.String("error.mechanism", "uncaught exception"),
	}
	if previousRun {
		attrs = append(attrs, attribute.Bool("flowhawk.crash.previous_run", true))
	}
	r.AddAttributes(attrs...)
	return r
}

func sendCrash(o Options, report string, previousRun bool) {
	res, err := newResource(o)
	if err != nil {
		return
	}
	exp, err := newLogExporter(o)
	if err != nil {
		return
	}
	lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp)))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lp.Logger("flowhawk-sdk").Emit(ctx, crashRecord(report, previousRun))
	_ = lp.Shutdown(ctx)
}
