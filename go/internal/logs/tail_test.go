package logs_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/exios66/mapreduce-reloaded/go/internal/logs"
)

// A tail keeps what goes through its logger, which still reaches the one it
// was made from, without that one's own attributes.
func TestTail(t *testing.T) {
	var b bytes.Buffer
	base, err := logs.New("text", "info", &b)
	if err != nil {
		t.Fatal(err)
	}
	tail := &logs.Tail{Max: 200}
	if tail.String() != "" {
		t.Fatalf("starts with %q", tail)
	}
	log := tail.Logger(base.With("job", "job-1"))
	log.WithGroup("g").With("a", 1).Warn("two words", "b", "x y")
	log.Debug("quiet")
	if got := b.String(); !strings.Contains(got, `level=WARN msg="two words" job=job-1 g.a=1 g.b="x y"`) || strings.Contains(got, "quiet") {
		t.Errorf("logged %q", got)
	}
	if got := tail.String(); !regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z WARN two words g\.a=1 g\.b="x y"\n$`).MatchString(got) {
		t.Errorf("tail %q", got)
	}
	if log.Enabled(context.Background(), slog.LevelDebug) {
		t.Error("the tail wants what the log drops")
	}
	for range 100 {
		log.Info("line")
	}
	log.Info("last\nof it")
	if got := tail.String(); len(got) > 200 || !strings.HasPrefix(got, "20") || !strings.HasSuffix(got, " INFO line\n"+got[strings.LastIndex(got, "\n2")+1:]) || !strings.HasSuffix(got, "last\nof it\n") {
		t.Errorf("full tail %q", got)
	}
	log.Info(strings.Repeat("é", 200))
	if got := tail.String(); len(got) == 0 || len(got) > 200 || !strings.HasSuffix(got, "é\n") {
		t.Errorf("tail of one long line: %d bytes, %q", len(got), got)
	}
	// Bytes that are not text would make the report unsendable.
	log.Info("caf\xe9 au lait")
	if got := tail.String(); !strings.HasSuffix(got, "INFO caf\uFFFD au lait\n") {
		t.Errorf("tail of invalid UTF-8 %q", got)
	}
}

// A long record does not take up memory once it is cut.
func TestTailLetsGoOfLongRecords(t *testing.T) {
	heap := func() uint64 {
		var m runtime.MemStats
		runtime.GC()
		runtime.GC() // empties the pools too
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	tail := &logs.Tail{Max: 200}
	log := tail.Logger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	before := heap()
	log.Info(strings.Repeat("x", 16<<20))
	if after := heap(); after > before+8<<20 {
		t.Errorf("holds %d bytes", after-before)
	}
	runtime.KeepAlive(tail)
}
