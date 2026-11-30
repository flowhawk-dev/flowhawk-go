package flowhawk

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// The app the crash tests run: the test binary run again with FLOWHAWK_TEST_CRASH_APP set. It starts the SDK and
// panics in a goroutine nothing recovers in.
func TestCrashApp(t *testing.T) {
	if os.Getenv("FLOWHAWK_TEST_CRASH_APP") == "" {
		t.Skip("run by TestAPanicInAnyGoroutineIsSentAsAFatalLog")
	}
	_, _ = Init(Options{Service: "crashy"})
	done := make(chan struct{})
	go func() {
		panic("ledger out of balance")
	}()
	<-done
}

type otlpSink struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (s *otlpSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/logs" {
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.bodies = append(s.bodies, b)
		s.mu.Unlock()
	}
	w.WriteHeader(http.StatusOK)
}

func (s *otlpSink) waitFor(t *testing.T, parts ...string) []byte {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		for _, b := range s.bodies {
			all := true
			for _, p := range parts {
				all = all && bytes.Contains(b, []byte(p))
			}
			if all {
				s.mu.Unlock()
				return b
			}
		}
		s.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no log with %q reached the endpoint", parts)
	return nil
}

func runCrashApp(t *testing.T, url string, env ...string) (string, int) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashApp$")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Env = append(os.Environ(), append([]string{
		"FLOWHAWK_TEST_CRASH_APP=1", "FLOWHAWK_CRASH_REPORTS=on", "OTEL_EXPORTER_OTLP_ENDPOINT=" + url,
		"FLOWHAWK_CONTROL_URL=" + url, "FLOWHAWK_CONSOLE_LOGS=off",
	}, env...)...)
	_ = cmd.Run()
	return stderr.String(), cmd.ProcessState.ExitCode()
}

func TestAPanicInAnyGoroutineIsSentAsAFatalLog(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a process")
	}
	sink := &otlpSink{}
	srv := httptest.NewServer(sink)
	defer srv.Close()
	stderr, code := runCrashApp(t, srv.URL)
	// The crash is not swallowed: the report still goes to stderr and the exit code is the runtime's.
	if code != 2 || !strings.Contains(stderr, "panic: ledger out of balance") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
	b := sink.waitFor(t, "ledger out of balance", "uncaught exception", "crash_test.go", "crashy")
	if !bytes.Contains(b, []byte("FATAL")) {
		t.Fatal("not a FATAL record")
	}
}

func TestAsProcessOneTheCrashIsSentAtTheNextStart(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a process")
	}
	sink := &otlpSink{}
	srv := httptest.NewServer(sink)
	defer srv.Close()
	dir := t.TempDir()
	_, code := runCrashApp(t, srv.URL, "FLOWHAWK_CRASH_MODE=file", "FLOWHAWK_CRASH_DIR="+dir)
	if code != 2 {
		t.Fatalf("exit %d", code)
	}
	b, err := os.ReadFile(filepath.Join(dir, "flowhawk-crash-crashy.txt"))
	if err != nil || !bytes.Contains(b, []byte("panic: ledger out of balance")) {
		t.Fatalf("crash file: %v %q", err, b)
	}
	// The next start sends it once and removes the file.
	o := Options{Service: "crashy", Endpoint: srv.URL}
	t.Setenv("FLOWHAWK_CRASH_DIR", dir)
	report := takePendingCrash(o)
	sendCrash(o, report, true)
	sink.waitFor(t, "ledger out of balance", "flowhawk.crash.previous_run")
	if takePendingCrash(o) != "" {
		t.Fatal("the report would be sent twice")
	}
}

func TestParseCrash(t *testing.T) {
	cases := []struct{ report, typ, msg string }{
		{"panic: boom\n\ngoroutine 7 [running]:\nmain.main()", "panic", "boom"},
		{"panic: first [recovered]\n\tpanic: second", "panic", "first"},
		{"fatal error: concurrent map writes\n\ngoroutine 1", "fatal error", "concurrent map writes"},
		{"runtime: out of memory\nfatal error: out of memory", "fatal error", "out of memory"},
		{"something else", "fatal error", "something else"},
	}
	for _, c := range cases {
		typ, msg := parseCrash(c.report)
		if typ != c.typ || msg != c.msg {
			t.Errorf("%q: got %q %q", c.report, typ, msg)
		}
	}
	r := crashRecord("panic: boom\n\ngoroutine 1", false)
	if r.Severity() != 21 || r.Body().AsString() != "Uncaught panic: boom" {
		t.Errorf("record %v %q", r.Severity(), r.Body().AsString())
	}
}

func TestCrashReportsAreOffInTestsAndBySwitch(t *testing.T) {
	if crashReportsOn(Options{}) {
		t.Error("on in a test binary")
	}
	t.Setenv("FLOWHAWK_CRASH_REPORTS", "on")
	if !crashReportsOn(Options{}) || crashReportsOn(Options{NoCrashReports: true}) {
		t.Error("switch ignored")
	}
}
