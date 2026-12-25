// Tests that run whole jobs. They are outside package jobfile, which package
// local imports by way of udfhost.
package jobfile_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/exios66/mapreduce-reloaded/go/internal/jobfile"
	"github.com/exios66/mapreduce-reloaded/go/internal/local"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

const corpus = "../../../testdata/corpus"

// The example job file, and E5's version of it without the compiled
// helpers, give the compiled wordcount's expected output, byte for byte,
// with and without the combiner.
func TestExampleMatchesGolden(t *testing.T) {
	for _, file := range []string{jobfile.Example, jobfile.Naive} {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		p := jobfile.MustLoad(t, string(src))
		if p.Combiner == nil {
			t.Fatalf("%s: Combine was not loaded", file)
		}
		noCombiner := p
		noCombiner.Combiner = nil
		for name, prog := range map[string]api.Program{"combiner": p, "no-combiner": noCombiner} {
			name = filepath.Base(file) + ", " + name
			out := t.TempDir()
			spec := api.JobSpec{Program: prog, Inputs: []string{filepath.Join(corpus, "*.txt")}, Output: out, R: 4}
			if _, err := local.Run(spec, t.TempDir()); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			want, err := filepath.Glob(filepath.Join(corpus, "expected", "*"))
			if err != nil {
				t.Fatal(err)
			}
			if len(want) == 0 {
				t.Fatal("no golden files found")
			}
			for _, w := range want {
				a, errA := os.ReadFile(w)
				b, errB := os.ReadFile(filepath.Join(out, filepath.Base(w)))
				if errA != nil || errB != nil || string(a) != string(b) {
					t.Errorf("%s: %s differs from the expected output", name, filepath.Base(w))
				}
			}
		}
	}
}

// A panic in the job's Map is returned as an error, not a crash, so the
// worker's bad-record handling (§4.6) sees it like a compiled program's.
func TestMapPanic(t *testing.T) {
	p := jobfile.MustLoad(t, strings.Replace(jobfile.Minimal, "{ return out.Emit(value, key) }", "{ panic(\"boom\") }", 1))
	out := t.TempDir()
	spec := api.JobSpec{Program: p, Inputs: []string{filepath.Join(corpus, "raven.txt")}, Output: out, R: 1}
	if _, err := local.Run(spec, t.TempDir()); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("got %v, want the panic's message", err)
	}
}

// Reduce panics from interpreted code must reach the existing bad-record
// handling, as Map panics do, instead of crashing the worker process.
func TestReducePanic(t *testing.T) {
	p := jobfile.MustLoad(t, strings.Replace(jobfile.Minimal, "return out.Emit(key, nil)", `panic("reduce boom")`, 1))
	spec := api.JobSpec{
		Program: p, Inputs: []string{filepath.Join(corpus, "raven.txt")}, Output: t.TempDir(), R: 1,
	}
	if _, err := local.Run(spec, t.TempDir()); err == nil || !strings.Contains(err.Error(), "reduce boom") {
		t.Fatalf("got %v, want the Reduce panic's message", err)
	}
}
