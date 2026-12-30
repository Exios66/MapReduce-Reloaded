package task

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/internal/formats"
	"github.com/exios66/mapreduce-reloaded/go/internal/jobfile"
	"github.com/exios66/mapreduce-reloaded/go/internal/udfhost"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// TestMain lets the test binary act as the host of a job file (ADR 0029).
func TestMain(m *testing.M) {
	if os.Getenv("TASK_TEST_HOST") != "" {
		os.Exit(udfhost.Main(os.Args[1:]))
	}
	os.Exit(m.Run())
}

// hostedJob is a word count that uses everything a job file can: its own
// partitioner, a combiner, counters and side files.
const hostedJob = `package job

import (
	"fmt"
	"strconv"

	"mapreduce/api"
)

func Map(ctx api.Context, key, value []byte, out api.Emitter) error {
	ctx.Count("lines", 1)
	for _, w := range api.Words(value) {
		if string(w) == "poison" {
			panic("poison")
		}
		if err := out.Emit(w, []byte("1")); err != nil {
			return err
		}
	}
	return nil
}

func Reduce(ctx api.Context, key []byte, values func(yield func([]byte) bool), out api.Emitter) error {
	n := 0
	values(func(v []byte) bool {
		x, _ := strconv.Atoi(string(v))
		n += x
		return true
	})
	f, err := ctx.SideOutput("keys-" + strconv.Itoa(int(ctx.Task().Index)))
	if err != nil {
		return err
	}
	fmt.Fprintf(f, "%s\n", key)
	if string(key) == "bad" {
		panic("bad key")
	}
	return out.Emit(key, []byte(strconv.Itoa(n)))
}

var Combine = api.Sum

func Partition(key []byte, r uint32) uint32 { return uint32(len(key)) % r }
`

// TestHostedAttemptsMatch runs the same tasks with the job file's functions
// in this process and in a host: files, counters and skipped records must be
// the same. The input is big enough for the combiner to run in the middle of
// a map call.
func TestHostedAttemptsMatch(t *testing.T) {
	t.Setenv("TASK_TEST_HOST", "1")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	native, err := jobfile.Load(hostedJob)
	if err != nil {
		t.Fatal(err)
	}
	const r = 40 // so that each partition's sort buffer is small
	job := &pb.JobSpec{Program: "job.go", ProgramSource: hostedJob, UseCombiner: true, NumReduceTasks: r}
	in := filepath.Join(t.TempDir(), "in.txt")
	var text bytes.Buffer
	for i := range 60000 {
		fmt.Fprintf(&text, "w%d %s common words here\n", i%50, strings.Repeat("x", i%r))
		if i == 7 {
			text.WriteString("a poison line\nand a bad key\n")
		}
	}
	if err := os.WriteFile(in, text.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	run := func(p api.Program) (files map[string]string, counts map[string]int64) {
		out, dir := t.TempDir(), t.TempDir()
		spec := api.JobSpec{Program: p, Inputs: []string{in}, Output: out, R: r}
		if err := Setup(context.Background(), out, ""); err != nil {
			t.Fatal(err)
		}
		split := formats.Split{Path: in, End: int64(text.Len())}
		id := api.TaskID{Kind: api.MapTask}
		_, _, err := Map(context.Background(), spec, id, split, dir, nil, slog.Default())
		var crash *CrashError
		if !errors.As(err, &crash) || crash.Record != 8 || !strings.Contains(err.Error(), "poison") {
			t.Fatalf("the bad line: %v", err)
		}
		_, counts, err = Map(context.Background(), spec, id, split, dir, []uint64{8}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		reduce := func(r uint32, skip []uint64) (map[string]int64, error) {
			sources, done, err := OpenSources([]string{MapOutput(dir, 0, int(r))})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = done() }()
			return Reduce(context.Background(), spec, api.TaskID{Kind: api.ReduceTask, Index: r}, sources, skip, slog.Default())
		}
		for i := range uint32(r) {
			c, err := reduce(i, nil)
			if i == 3 {
				if !errors.As(err, &crash) || !strings.Contains(err.Error(), "bad key") {
					t.Fatalf("the bad key: %v", err)
				}
				c, err = reduce(i, []uint64{crash.Record})
			}
			if err != nil {
				t.Fatal(i, err)
			}
			for name, n := range c {
				counts[name] += n
			}
		}
		if err := Cleanup(context.Background(), out); err != nil {
			t.Fatal(err)
		}
		files = map[string]string{}
		names, _ := filepath.Glob(filepath.Join(out, "*"))
		for _, name := range names {
			b, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			files[filepath.Base(name)] = string(b)
		}
		return files, counts
	}
	wantFiles, wantCounts := run(native)
	files, counts := run(udfhost.Program(job, []string{exe}))
	if !maps.Equal(counts, wantCounts) {
		t.Errorf("counters:\n got %v\nwant %v", counts, wantCounts)
	}
	for name, want := range wantFiles {
		if files[name] != want {
			t.Errorf("%s:\n got %.300q\nwant %.300q", name, files[name], want)
		}
	}
	if len(files) != len(wantFiles) || len(files) < 2*r-1 { // no key goes to partition 0
		t.Errorf("the %d files differ from the %d of the same job run here", len(files), len(wantFiles))
	}
	if counts["skipped.records"] != 2 || counts["combine.output.records"] <= 100 {
		t.Errorf("the test does not test enough: %v", counts)
	}
}

func TestHostedJobFileThatDoesNotLoad(t *testing.T) {
	t.Setenv("TASK_TEST_HOST", "1")
	exe, _ := os.Executable()
	spec := api.JobSpec{Program: udfhost.Program(&pb.JobSpec{Program: "x.go", ProgramSource: "package job"}, []string{exe}), Output: t.TempDir(), R: 1}
	if err := Setup(context.Background(), spec.Output, ""); err != nil {
		t.Fatal(err)
	}
	_, _, merr := Map(context.Background(), spec, api.TaskID{Kind: api.MapTask}, formats.Split{Path: "hosted_test.go"}, t.TempDir(), nil, slog.Default())
	_, rerr := Reduce(context.Background(), spec, api.TaskID{Kind: api.ReduceTask}, []extsort.Records{}, nil, slog.Default())
	for _, err := range []error{merr, rerr} {
		var f *udfhost.Failure
		if !errors.As(err, &f) || !f.Fatal {
			t.Errorf("got %v", err)
		}
	}
}

// A host reads its input in batches, so progress waits until the job's
// functions have gone through a batch, not until the worker has read it.
func TestHostedProgressIsOfWhatWasMapped(t *testing.T) {
	t.Setenv("TASK_TEST_HOST", "1")
	exe, _ := os.Executable()
	path := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(path, []byte("poison\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spec := api.JobSpec{Program: udfhost.Program(&pb.JobSpec{Program: "x.go", ProgramSource: hostedJob, NumReduceTasks: 1}, []string{exe}), R: 1}
	var got []float64
	ctx := WithProgress(context.Background(), func(f float64) { got = append(got, f) })
	attempt := func(skip ...uint64) error {
		_, _, err := Map(ctx, spec, api.TaskID{Kind: api.MapTask}, formats.Split{Path: path, End: 7}, t.TempDir(), skip, slog.Default())
		return err
	}
	var crash *CrashError
	if err := attempt(); !errors.As(err, &crash) || len(got) != 0 {
		t.Errorf("a map that crashed on its only record: %v, progress %v; want none", err, got)
	}
	if err := attempt(0); err != nil || len(got) == 0 || got[len(got)-1] != 1 {
		t.Errorf("a whole split: %v, progress %v; want 1 last", err, got)
	}
}

// A host may take a while to exit once the functions are done. An attempt
// cancelled in that time commits nothing.
func TestCancelWhileTheHostExits(t *testing.T) {
	t.Setenv("TASK_TEST_HOST", "1")
	exe, _ := os.Executable()
	dir := t.TempDir()
	path := filepath.Join(dir, "in.txt")
	if err := os.WriteFile(path, []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []api.TaskKind{api.MapTask, api.ReduceTask} {
		done, out := filepath.Join(dir, fmt.Sprint("done-", kind)), filepath.Join(dir, fmt.Sprint("out-", kind))
		cmd := []string{"sh", "-c", `"$0"; touch "$1"; exec sleep 20`, exe, done}
		spec := api.JobSpec{Program: udfhost.Program(&pb.JobSpec{Program: "x.go", ProgramSource: hostedJob, NumReduceTasks: 1}, cmd), Output: out, R: 1}
		if err := Setup(context.Background(), out, ""); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			defer cancel()
			for range 2000 {
				if _, err := os.Stat(done); err == nil {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		var err error
		if id := (api.TaskID{Kind: kind}); kind == api.MapTask {
			_, _, err = Map(ctx, spec, id, formats.Split{Path: path, End: 2}, out, nil, slog.Default())
		} else {
			_, err = Reduce(ctx, spec, id, []extsort.Records{}, nil, slog.Default())
		}
		cancel()
		files, _ := filepath.Glob(filepath.Join(out, "[^_]*"))
		if !errors.Is(err, context.Canceled) || len(files) > 0 {
			t.Errorf("%v: got %v, and committed %v", kind, err, files)
		}
	}
}
