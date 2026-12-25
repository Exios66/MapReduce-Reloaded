package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/internal/udfhost"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// A Python job file gives the same output and counters as the Go one and the
// compiled-in program (#38).
func TestRunLocalPythonJobFile(t *testing.T) {
	const corpus = "../../../testdata/corpus/*.txt"
	py := python(t)
	t.Setenv("PYTHONPATH", repo+"/python")
	want, wantCounts := t.TempDir(), new(strings.Builder)
	if err := run([]string{"run", "-local", "-m", "3", "-r", "4", "wordcount", want + "/o", corpus}, io.Discard, wantCounts); err != nil {
		t.Fatal(err)
	}
	named := filepath.Join(t.TempDir(), "words") // -udf says what the name does not
	src, err := os.ReadFile("../../../examples/wordcount.py")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(named, src, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"../../../examples/wordcount.py"}, {"-udf", "python", named}} {
		out, counts := filepath.Join(t.TempDir(), "o"), new(strings.Builder)
		all := append(append([]string{"run", "-local", "-python", py, "-m", "3", "-r", "4"}, args...), out, corpus)
		if err := run(all, io.Discard, counts); err != nil {
			t.Fatal(err)
		}
		compareParts(t, parts(t, out), parts(t, want+"/o"))
		if counts.String() != wantCounts.String() {
			t.Errorf("counters:\n%s\nwant:\n%s", counts, wantCounts)
		}
	}
	err = run([]string{"run", "-local", "-python", "/no/such/python", "../../../examples/wordcount.py", t.TempDir(), corpus}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "/no/such/python") {
		t.Errorf("without a Python: %v", err)
	}
}

// pairs is records written "key=value".
type pairs struct {
	all []string
	i   int
}

func (p *pairs) Next() bool    { p.i++; return p.i <= len(p.all) }
func (p *pairs) Key() []byte   { k, _, _ := strings.Cut(p.all[p.i-1], "="); return []byte(k) }
func (p *pairs) Value() []byte { _, v, _ := strings.Cut(p.all[p.i-1], "="); return []byte(v) }
func (p *pairs) Err() error    { return nil }

var _ extsort.Records = (*pairs)(nil)

// hostContext is what a host's user code reaches, on the worker's side.
type hostContext struct {
	api.Context
	seen int64
	side strings.Builder
}

func (c *hostContext) Task() api.TaskID                     { return api.TaskID{Kind: api.MapTask} }
func (c *hostContext) Input() string                        { return "in.txt" }
func (c *hostContext) Count(_ string, n int64)              { c.seen += n }
func (c *hostContext) Logger() *slog.Logger                 { return slog.New(slog.DiscardHandler) }
func (c *hostContext) SideOutput(string) (io.Writer, error) { return &c.side, nil }

// The Python host answers the Go worker's calls as the Go host does, which
// the tests of internal/udfhost cover: many batches, a call inside a call,
// and a crash that names its record.
func TestPythonHost(t *testing.T) {
	py := python(t)
	t.Setenv("PYTHONPATH", repo+"/python")
	cmd := udfhost.Command("python", py)
	if err := udfhost.Check(cmd); err != nil {
		t.Fatal(err)
	}
	job := &pb.JobSpec{Program: "wc.py", ProgramLanguage: "python", UseCombiner: true, NumReduceTasks: 1, ProgramSource: `
from mapreduce_reloaded.api import Program, mapper, reducer

@mapper
def m(ctx, k, v):
    ctx.count("seen")
    ctx.side_output("side").write(v)
    for w in v.split():
        yield w, b"%d" % (1 // (w != b"bad"))

@reducer
def r(ctx, k, vs):
    yield k, b"%d" % sum(map(int, vs))

program = Program(m, r, combiner=r)
`}
	tc := &hostContext{}
	h, err := udfhost.Open(context.Background(), udfhost.Program(job, cmd), tc)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	in := &pairs{}
	for i := range 20000 {
		in.all = append(in.all, fmt.Sprintf("%d=a b", i))
	}
	all := func(uint64) bool { return false }
	n, combined := 0, ""
	err = h.Call(udfhost.Map, in, all, func(_ uint32, k, _ []byte) error {
		if n++; n%10000 != 0 {
			return nil
		}
		key := string(k)
		return h.Call(udfhost.Combine, &pairs{all: []string{key + "=1", key + "=2"}}, all, func(_ uint32, k, v []byte) error {
			combined += string(k) + string(v) + " "
			return nil
		})
	})
	if err != nil || n != 40000 || combined != "b3 b3 b3 b3 " || tc.seen != 20000 || tc.side.Len() != 60000 {
		t.Errorf("%v: %d pairs, combined %q, counted %d, %d bytes", err, n, combined, tc.seen, tc.side.Len())
	}
	var f *udfhost.Failure
	err = h.Call(udfhost.Map, &pairs{all: []string{"0=a", "1=a", "2=bad"}}, all, func(uint32, []byte, []byte) error { return nil })
	if !errors.As(err, &f) || f.Record == nil || *f.Record != 2 || !strings.Contains(err.Error(), "ZeroDivisionError") {
		t.Errorf("got %v", err)
	}
}
