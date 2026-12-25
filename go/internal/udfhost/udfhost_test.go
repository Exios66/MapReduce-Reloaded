package udfhost

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/internal/logs"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// TestMain lets the test binary act as a host, so that the tests run the
// worker's side against a real process.
func TestMain(m *testing.M) {
	if os.Getenv("UDFHOST_TEST_HOST") != "" {
		if os.Getenv("UDFHOST_TEST_FLUSH") != "" {
			flushBytes = 1
		}
		if os.Getenv("UDFHOST_TEST_PAIR") != "" {
			maxPair = testPair
		}
		os.Exit(Main(os.Args[1:]))
	}
	os.Exit(m.Run())
}

// testPair is maxPair in a test that sets UDFHOST_TEST_PAIR.
const testPair = 1 << 20

const words = `package job

import (
	"strconv"

	"mapreduce/api"
)

func Map(ctx api.Context, key, value []byte, out api.Emitter) error {
	for _, w := range api.Words(value) {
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
	return out.Emit(key, []byte(strconv.Itoa(n)))
}

var Combine = Reduce
`

// testContext is the api.Context of the worker's side of an attempt.
type testContext struct {
	counts map[string]int64
	side   map[string]*bytes.Buffer
	log    *slog.Logger
	logged *bytes.Buffer
	params map[string]string
	task   api.TaskID
	input  string
}

func newTestContext() *testContext {
	c := &testContext{counts: map[string]int64{}, side: map[string]*bytes.Buffer{}, logged: &bytes.Buffer{}, input: "/in/a.txt", task: api.TaskID{Kind: api.MapTask, Index: 3, Attempt: 1}}
	c.log = slog.New(slog.NewTextHandler(c.logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return c
}

func (c *testContext) Task() api.TaskID         { return c.task }
func (c *testContext) Param(name string) string { return c.params[name] }
func (c *testContext) Input() string            { return c.input }
func (c *testContext) Count(n string, d int64)  { c.counts[n] += d }
func (c *testContext) Logger() *slog.Logger     { return c.log }
func (c *testContext) SideOutput(name string) (io.Writer, error) {
	switch name {
	case "full":
		return nil, errors.New("disk full")
	case "filled":
		return fullDisk{}, nil
	}
	if c.side[name] == nil {
		c.side[name] = &bytes.Buffer{}
	}
	return c.side[name], nil
}

// fullDisk is a side file that cannot be written.
type fullDisk struct{}

func (fullDisk) Write([]byte) (int, error) { return 0, errors.New("disk full") }

// open starts a host for job in a process of its own, which cmd runs if set.
func open(t *testing.T, ctx context.Context, tc api.Context, job *pb.JobSpec, cmd ...string) (*Host, error) {
	t.Helper()
	t.Setenv("UDFHOST_TEST_HOST", "1")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if job.Program == "" {
		job.Program = "job.go"
	}
	job.NumReduceTasks = max(1, job.NumReduceTasks)
	h, err := Open(ctx, Program(job, append(cmd, exe)), tc)
	if h != nil {
		t.Cleanup(h.Close)
	}
	return h, err
}

func mustOpen(t *testing.T, tc api.Context, job *pb.JobSpec) *Host {
	t.Helper()
	h, err := open(t, context.Background(), tc, job)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// records are pairs written "key=value", in order.
type records struct {
	pairs []string
	i     int
	err   error
}

func (r *records) Next() bool    { r.i++; return r.i <= len(r.pairs) }
func (r *records) Key() []byte   { k, _, _ := strings.Cut(r.pairs[r.i-1], "="); return []byte(k) }
func (r *records) Value() []byte { _, v, _ := strings.Cut(r.pairs[r.i-1], "="); return []byte(v) }
func (r *records) Err() error    { return r.err }

func recs(pairs ...string) *records { return &records{pairs: pairs} }

// collect returns an emit function and the pairs it was given.
func collect() (func(uint32, []byte, []byte) error, *[]string) {
	got := &[]string{}
	return func(_ uint32, k, v []byte) error {
		*got = append(*got, string(k)+"="+string(v))
		return nil
	}, got
}

func TestMapCombineReduce(t *testing.T) {
	h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: words, UseCombiner: true})
	if !h.HasCombiner() {
		t.Error("no combiner")
	}
	for _, c := range []struct {
		fn   pb.UdfFunction
		in   *records
		want []string
	}{
		{Map, recs("0=a b", "4=a"), []string{"a=1", "b=1", "a=1"}},
		{Combine, recs("a=1", "a=1", "b=1"), []string{"a=2", "b=1"}},
		{Reduce, recs("a=2", "a=5", "c=6"), []string{"a=7", "c=6"}},
		{Reduce, recs(), []string{}},
	} {
		emit, got := collect()
		if err := h.Call(c.fn, c.in, nil, emit); err != nil {
			t.Fatal(c.fn, err)
		}
		if !slices.Equal(*got, c.want) {
			t.Errorf("%v: got %v, want %v", c.fn, *got, c.want)
		}
	}
}

func TestCombinerIsUsedOnlyIfTheJobAsks(t *testing.T) {
	if mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: words}).HasCombiner() {
		t.Error("has a combiner nobody asked for")
	}
}

// TestCallInsideACall runs the combiner while the mapper is half way through
// a record, as a full sort buffer does.
func TestCallInsideACall(t *testing.T) {
	defer func(n int) { flushBytes = n }(flushBytes)
	flushBytes = 1 // of what the worker sends; the host has its own
	t.Setenv("UDFHOST_TEST_FLUSH", "1")
	h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: words, UseCombiner: true})
	var got []string
	err := h.Call(Map, recs("0=a b", "4=c"), nil, func(_ uint32, k, v []byte) error {
		emit, combined := collect()
		if err := h.Call(Combine, recs(string(k)+"=1", string(k)+"=2"), nil, emit); err != nil {
			return err
		}
		got = append(got, *combined...)
		return nil
	})
	if want := []string{"a=3", "b=3", "c=3"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("got %v, %v; want %v", got, err, want)
	}
}

// TestBatches checks that groups and records keep their numbers and their
// values however the input is cut into messages, and that skipped ones are
// left out (§4.6).
func TestBatches(t *testing.T) {
	src := strings.ReplaceAll(words, "return out.Emit(key,", `if string(key) == "e" { panic("e") }
	return out.Emit(key,`)
	pairs := []string{"a=1", "a=2", "a=3", "b=1", "c=1", "c=1", "d=4", "e=1"}
	for _, size := range []int{1, 20, 40, 1 << 20} {
		defer func(n int) { flushBytes = n }(flushBytes)
		flushBytes = size
		h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: src})
		emit, got := collect()
		err := h.Call(Reduce, recs(pairs[:7]...), []uint64{1, 2}, emit)
		if want := []string{"a=6", "d=4"}; err != nil || !slices.Equal(*got, want) {
			t.Errorf("size %d: got %v, %v; want %v", size, *got, err, want)
		}
		var f *Failure
		if err := h.Call(Reduce, recs(pairs...), nil, emit); !errors.As(err, &f) || f.Record == nil || *f.Record != 4 {
			t.Errorf("size %d: got %v; want a crash on group 4", size, err)
		}
	}
}

func TestOwnPartitioner(t *testing.T) {
	src := words + "\nfunc Partition(key []byte, r uint32) uint32 { return r - 1 }\n"
	for _, c := range []struct {
		partitioner string
		want        uint32
	}{{"", 4}, {"hash", api.HashPartitioner.Partition([]byte("a"), 5)}} {
		h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: src, NumReduceTasks: 5, Partitioner: c.partitioner})
		err := h.Call(Map, recs("0=a"), nil, func(p uint32, _, _ []byte) error {
			if p != c.want {
				t.Errorf("%q: partition %d, want %d", c.partitioner, p, c.want)
			}
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	}
}

// TestPartitionOutOfRange checks that it is the record's error, as it is when
// the worker runs the job file itself.
func TestPartitionOutOfRange(t *testing.T) {
	src := words + "\nfunc Partition(key []byte, r uint32) uint32 { return r }\n"
	h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: src, NumReduceTasks: 5})
	emit, _ := collect()
	var f *Failure
	err := h.Call(Map, recs("0=", "1=a"), nil, emit)
	if !errors.As(err, &f) || f.Record == nil || *f.Record != 1 || !strings.Contains(f.Message, "the partitioner returned 5; there are 5 partitions") {
		t.Errorf("got %v", err)
	}
}

func TestContext(t *testing.T) {
	src := strings.Replace(words, `"strconv"`, `"fmt"
	"log/slog"
	"strconv"`, 1)
	src = strings.Replace(src, "for _, w", `ctx.Count("seen", 2)
	ctx.Logger().With("p", ctx.Param("p")).Warn("at", slog.String("key", string(key)))
	fmt.Println("printed", ctx.Input(), ctx.Task().Index)
	f, err := ctx.SideOutput("side")
	if err != nil {
		return err
	}
	if _, err := f.Write(value); err != nil {
		return err
	}
	if _, err := ctx.SideOutput("empty"); err != nil {
		return err
	}
	for _, w`, 1)
	tc := newTestContext()
	h := mustOpen(t, tc, &pb.JobSpec{ProgramSource: src, Params: map[string]string{"p": "q r"}})
	emit, _ := collect()
	if err := h.Call(Map, recs("0=x", "1=y"), nil, emit); err != nil {
		t.Fatal(err)
	}
	h.Close() // the end of standard error
	if tc.counts["seen"] != 4 {
		t.Errorf("counts %v", tc.counts)
	}
	if tc.side["side"].String() != "xy" || tc.side["empty"] == nil {
		t.Errorf("side files %v", tc.side)
	}
	for _, want := range []string{
		`level=WARN msg="at p=\"q r\" key=1"`, `msg="printed /in/a.txt 3" stream=stderr`,
	} {
		if !strings.Contains(tc.logged.String(), want) {
			t.Errorf("log has no %q:\n%s", want, tc.logged)
		}
	}
}

// TestReduceTask checks that user code sees the attempt it runs in.
func TestReduceTask(t *testing.T) {
	src := strings.Replace(words, "n := 0", `n := int(ctx.Task().Attempt)*100 + int(ctx.Task().Index)*10
	if ctx.Task().Kind == api.ReduceTask {
		n += 1000
	}`, 1)
	tc := newTestContext()
	tc.task = api.TaskID{Kind: api.ReduceTask, Index: 4, Attempt: 2}
	emit, got := collect()
	err := mustOpen(t, tc, &pb.JobSpec{ProgramSource: src}).Call(Reduce, recs("a=1"), nil, emit)
	if err != nil || !slices.Equal(*got, []string{"a=1241"}) {
		t.Errorf("%v, %v", *got, err)
	}
}

// TestStoppingEarly checks that a reducer that leaves values unread gets the
// next group whole.
func TestStoppingEarly(t *testing.T) {
	src := strings.Replace(words, "return true", "return false", 1)
	for _, flush := range []string{"", "1"} {
		t.Setenv("UDFHOST_TEST_FLUSH", flush)
		h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: src})
		emit, got := collect()
		err := h.Call(Reduce, recs("a=1", "a=2", "a=3", "b=4", "b=5", "c=6"), nil, emit)
		if want := []string{"a=1", "b=4", "c=6"}; err != nil || !slices.Equal(*got, want) {
			t.Errorf("got %v, %v; want %v", *got, err, want)
		}
	}
}

// TestReusedBuffer checks that a mapper may use its slices again.
func TestReusedBuffer(t *testing.T) {
	src := strings.Replace(words, "for _, w := range api.Words(value) {", `buf := make([]byte, 1)
	for _, w := range api.Words(value) {
		copy(buf, w)
		w = buf`, 1)
	h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: src})
	emit, got := collect()
	if err := h.Call(Map, recs("0=a b c"), nil, emit); err != nil || !slices.Equal(*got, []string{"a=1", "b=1", "c=1"}) {
		t.Errorf("%v, %v", *got, err)
	}
}

// TestCombinerCrashNamesNoRecord checks that no record is skipped for one: a
// combiner's groups are not the task's.
func TestCombinerCrashNamesNoRecord(t *testing.T) {
	src := strings.Replace(words, "n := 0", `panic("boom")
	n := 0`, 1)
	h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: src, UseCombiner: true})
	emit, _ := collect()
	var f *Failure
	if err := h.Call(Combine, recs("a=1"), nil, emit); !errors.As(err, &f) || f.Record != nil {
		t.Errorf("got %v", err)
	}
}

// processed counts how often it hears that its records were gone through.
type processed struct {
	*records
	n int
}

func (p *processed) Processed() { p.n++ }

func TestProcessed(t *testing.T) {
	defer func(n int) { flushBytes = n }(flushBytes)
	flushBytes = 1
	h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: words})
	in := &processed{records: recs("0=a", "1=b", "2=c")}
	emit, _ := collect()
	if err := h.Call(Map, in, nil, emit); err != nil || in.n < 3 {
		t.Errorf("heard %d times, %v; want one for each record", in.n, err)
	}
}

func TestLargeSideOutputIsSentAsItGrows(t *testing.T) {
	src := strings.Replace(words, "for _, w", `f, _ := ctx.SideOutput("side")
	for i := 0; i < 40; i++ {
		if _, err := f.Write(make([]byte, 64<<10)); err != nil {
			return err
		}
	}
	for _, w`, 1)
	tc := newTestContext()
	h := mustOpen(t, tc, &pb.JobSpec{ProgramSource: src})
	emit, got := collect()
	if err := h.Call(Map, recs("0=x"), nil, emit); err != nil || tc.side["side"].Len() != 40*64<<10 || len(*got) != 1 {
		t.Errorf("%v; %d bytes; %v", err, tc.side["side"].Len(), *got)
	}
}

// inMap returns the word count with code at the start of its map function.
func inMap(code string) string { return strings.Replace(words, "for _, w", code+"\n\tfor _, w", 1) }

// TestWhatOneRecordMaySend checks that user code can fail only its own
// attempt with too much data, and that only a pair has a limit.
func TestWhatOneRecordMaySend(t *testing.T) {
	defer func(n int) { maxPair = n }(maxPair)
	maxPair = testPair
	t.Setenv("UDFHOST_TEST_PAIR", "1")
	const big = 40 << 20 // more than a reply may then hold
	run := func(code string) (*testContext, error) {
		tc := newTestContext()
		h := mustOpen(t, tc, &pb.JobSpec{ProgramSource: strings.Replace(inMap(code), `"strconv"`, "\"strconv\"\n\t\"strings\"", 1) + "\nvar _ = strings.Repeat\n"})
		emit, _ := collect()
		return tc, h.Call(Map, recs("0=a"), nil, emit)
	}
	tc, err := run(fmt.Sprintf(`f, _ := ctx.SideOutput("side"); if _, err := f.Write(make([]byte, %d)); err != nil { return err }`, big))
	if err != nil || tc.side["side"].Len() != big {
		t.Errorf("a big write to a side file: %v", err)
	}
	if _, err = run(fmt.Sprintf(`ctx.Logger().Info(strings.Repeat("x", %d))`, big)); !errors.As(err, new(*Failure)) || !strings.Contains(err.Error(), "sent too much at once") {
		t.Errorf("a big log: %v", err)
	}
	if _, err = run(fmt.Sprintf(`ctx.Logger().Info(strings.Repeat("x", %d)); panic("boom")`, big)); err == nil || err.Error() != "panic: boom" {
		t.Errorf("a big log before a panic: %v", err)
	}
	// Too big a pair names no record, which would then be skipped and leave
	// the output without it. The mapper may ignore what Emit returns.
	var f *Failure
	if _, err := run(fmt.Sprintf(`out.Emit(key, make([]byte, %d))`, testPair)); !errors.As(err, &f) || f.Record != nil || !strings.Contains(f.Message, "the most is 1048576") {
		t.Errorf("a big pair: %v", err)
	}
	if _, err := run(fmt.Sprintf(`panic(strings.Repeat("x", %d))`, big)); !errors.As(err, &f) || f.Record == nil || !strings.Contains(f.Message, "panic: xxx") || len(f.Message) > maxFailure {
		t.Errorf("a big panic: %.200v", err)
	}
}

// TestAReplyHasALimit checks that the worker does not make room for whatever
// a host says that it will send, and does not wait for it.
func TestAReplyHasALimit(t *testing.T) {
	host := Program(&pb.JobSpec{Program: "x"}, []string{"sh", "-c", ready + `; printf '\177\0\0\0'; sleep 60`})
	h, err := Open(context.Background(), host, newTestContext())
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	emit, _ := collect()
	err = h.Call(Map, recs("0=a"), nil, emit)
	h.Close()
	if d := time.Since(began); err == nil || !strings.Contains(err.Error(), "a message of 2130706432 bytes") || d > 4*time.Second {
		t.Errorf("got %v after %v", err, d)
	}
}

func TestCounterNamesThatAreNotUTF8(t *testing.T) {
	tc := newTestContext()
	h := mustOpen(t, tc, &pb.JobSpec{ProgramSource: inMap(`ctx.Count("caf\xe9", 2)`)})
	emit, _ := collect()
	if err := h.Call(Map, recs("0="), nil, emit); err != nil || tc.counts["caf\uFFFD"] != 2 {
		t.Errorf("got %v, %v", tc.counts, err)
	}
}

// A path is bytes, and need not be UTF-8.
func TestInputIsPassedOnAsItIs(t *testing.T) {
	tc := newTestContext()
	tc.input = "/in/caf\xe9.txt"
	h := mustOpen(t, tc, &pb.JobSpec{ProgramSource: inMap(`out.Emit([]byte(ctx.Input()), nil)`)})
	emit, got := collect()
	if err := h.Call(Map, recs("0="), nil, emit); err != nil || !slices.Equal(*got, []string{tc.input + "="}) {
		t.Errorf("got %q, %v", *got, err)
	}
}

// TestLongLines checks that a line too long to log at once is logged whole,
// in parts that split no character.
func TestLongLines(t *testing.T) {
	for _, line := range []string{
		strings.Repeat("x", tailBytes-1) + "é and more",
		strings.Repeat("x", tailBytes-1) + "\rand more",
		strings.Repeat("€", tailBytes),
		strings.Repeat("\xff", 2*tailBytes+1),
	} {
		var got strings.Builder
		l := &lineLogger{log: slog.New(logs.Lines(func(context.Context, slog.Level) bool { return true }, func(_ time.Time, _ slog.Level, m string) {
			got.WriteString(strings.TrimSuffix(m, " stream=stderr"))
			if len(m) > 2*tailBytes || strings.HasPrefix(line, "€") && !utf8.ValidString(m) {
				t.Errorf("a part of %d bytes: %q", len(m), m)
			}
		}))}
		for i := range len(line) {
			_, _ = l.Write([]byte{line[i]})
		}
		_, _ = l.Write([]byte("\n"))
		if got.String() != line {
			t.Errorf("%.5q: got %d bytes, want %d", line, got.Len(), len(line))
		}
	}
}

func TestFailures(t *testing.T) {
	withFmt := func(src string) string {
		return strings.Replace(src, `"strconv"`, "\"errors\"\n\t\"os\"\n\t\"strconv\"", 1)
	}
	unused := "\nvar _ = errors.New\nvar _ = os.Exit\n"
	for _, c := range []struct {
		name, src, want string
		record          bool
	}{
		{"panic", inMap(`panic("boom")`), "panic: boom", true},
		{"error", withFmt(inMap(`return errors.New("no")`)) + unused, "no", false},
		// The interpreter turns this into a panic.
		{"exit", withFmt(inMap(`os.Exit(7)`)) + unused, "os.Exit(7)", true},
		{"side name", inMap(`if _, err := ctx.SideOutput("_x"); err != nil { return err }`), `bad side output name "_x"`, false},
	} {
		h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: c.src})
		emit, _ := collect()
		err := h.Call(Map, recs("0=a"), nil, emit)
		var f *Failure
		if err == nil || !strings.Contains(err.Error(), c.want) || c.record != (errors.As(err, &f) && f.Record != nil) {
			t.Errorf("%s: got %v", c.name, err)
		}
	}
	_, err := open(t, context.Background(), newTestContext(), &pb.JobSpec{ProgramSource: "package job"})
	var f *Failure
	if !errors.As(err, &f) || !f.Fatal || f.Error() != "job.go: job file: it has no Map" {
		t.Errorf("a bad job file: %v", err)
	}
	for _, key := range []string{"a", ""} {
		h := mustOpen(t, newTestContext(), &pb.JobSpec{ProgramSource: strings.Replace(words, "Emit(key,", "Emit([]byte(\"z\"),", 1), UseCombiner: true})
		emit, _ := collect()
		err := h.Call(Combine, recs(key+"=1"), nil, emit)
		if want := fmt.Sprintf("combiner emitted key \"z\" while combining %q", key); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a combiner that changes the key: %v", err)
		}
	}
}

// TestTheHostDies checks a crash that user code cannot report, such as one of
// the interpreter's own.
func TestTheHostDies(t *testing.T) {
	sh := func(script string) api.Program {
		return Program(&pb.JobSpec{Program: "x"}, []string{"sh", "-c", script})
	}
	h, err := Open(context.Background(), sh("head -c 1 >/dev/null; "+ready+`; echo last words >&2; exit 7`), newTestContext())
	if err != nil {
		t.Fatal(err)
	}
	emit, _ := collect()
	if err := h.Call(Map, recs("0=a"), nil, emit); err == nil || !strings.Contains(err.Error(), "exit status 7: last words") {
		t.Errorf("got %v", err)
	}
	if _, err := Open(context.Background(), sh("exit 0"), newTestContext()); err == nil || !strings.Contains(err.Error(), "ended early") {
		t.Errorf("a host that does nothing: %v", err)
	}
	if _, err := Open(context.Background(), sh(`printf '\0\0\0\0'; sleep 60`), newTestContext()); err == nil || !strings.Contains(err.Error(), "ready") {
		t.Errorf("a host that is not ready: %v", err)
	}
}

// ready is a shell command that says that the host is ready.
const ready = `printf '\0\0\0\2\72\0'`

// TestWorkerErrors checks that the worker's own errors come back as they are.
func TestWorkerErrors(t *testing.T) {
	oops := errors.New("oops")
	tc := newTestContext()
	emit, _ := collect()
	h := mustOpen(t, tc, &pb.JobSpec{ProgramSource: words})
	if err := h.Call(Map, &records{err: oops}, nil, emit); !errors.Is(err, oops) {
		t.Errorf("a bad input: %v", err)
	}
	h = mustOpen(t, tc, &pb.JobSpec{ProgramSource: words})
	if err := h.Call(Map, recs("0=a"), nil, func(uint32, []byte, []byte) error { return oops }); !errors.Is(err, oops) {
		t.Errorf("a bad output: %v", err)
	}
	for _, name := range []string{"full", "filled"} { // on opening it, and on writing
		src := strings.Replace(words, "for _, w", `ctx.SideOutput("`+name+`"); for _, w`, 1)
		h = mustOpen(t, tc, &pb.JobSpec{ProgramSource: src})
		if err := h.Call(Map, recs("0=a"), nil, emit); err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCancelEndsUserCode(t *testing.T) {
	src := strings.Replace(words, "for _, w", "for { }\n\tfor _, w", 1)
	for name, cmd := range map[string][]string{
		"alone": nil,
		// A process it started, e.g. by a fork, may hold its pipes open.
		"with a child": {"sh", "-c", `sleep 20 <&0 & exec "$0"`},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		h, err := open(t, ctx, newTestContext(), &pb.JobSpec{ProgramSource: src}, cmd...)
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(200*time.Millisecond, cancel)
		began := time.Now()
		emit, _ := collect()
		err = h.Call(Map, recs("0=a"), nil, emit)
		h.Close()
		if d := time.Since(began); !errors.Is(err, context.Canceled) || d > 10*time.Second {
			t.Errorf("%s: got %v after %v", name, err, d)
		}
	}
}

func TestCloseDoesNotWaitForStrayGoroutines(t *testing.T) {
	defer func(d time.Duration) { exitGrace = d }(exitGrace)
	exitGrace = 50 * time.Millisecond
	h, err := Open(context.Background(), Program(&pb.JobSpec{Program: "x"}, []string{"sh", "-c", ready + "; sleep 60"}), newTestContext())
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	h.Close()
	if d := time.Since(began); d > 10*time.Second {
		t.Errorf("Close took %v", d)
	}
}

func TestAProgramInThisProcessNeedsNoHost(t *testing.T) {
	p := api.Program{Mapper: api.MapFunc(func(api.Context, []byte, []byte, api.Emitter) error { return nil })}
	if h, err := Open(context.Background(), p, newTestContext()); h != nil || err != nil {
		t.Errorf("got %v, %v", h, err)
	}
}

func TestNoHostForTheLanguage(t *testing.T) {
	p := Program(&pb.JobSpec{Program: "wc.x"}, nil)
	_, err := Open(context.Background(), p, newTestContext())
	if err == nil || !strings.Contains(err.Error(), "wc.x is a job file in another language") {
		t.Errorf("Open: %v", err)
	}
	if err := errors.Join(p.Mapper.Map(nil, nil, nil, nil), p.Reducer.Reduce(nil, nil, nil, nil)); err == nil {
		t.Error("the functions run in this process")
	}
	if _, err = Open(context.Background(), Program(&pb.JobSpec{}, []string{"/no/such/host"}), newTestContext()); err == nil {
		t.Error("a missing host started")
	}
}

func TestCheck(t *testing.T) {
	t.Setenv("UDFHOST_TEST_HOST", "1")
	exe, _ := os.Executable()
	if err := Check([]string{exe}); err != nil {
		t.Error(err)
	}
	if err := Check([]string{"sh", "-c", "echo No module named x >&2; exit 1"}); err == nil || !strings.Contains(err.Error(), "No module named x") {
		t.Errorf("got %v", err)
	}
}

// serve runs the host on requests written in advance: the two sides take
// turns, so they are known.
func serve(reqs ...*pb.UdfRequest) ([]*pb.UdfReply, error) {
	var in, out bytes.Buffer
	for _, r := range reqs {
		if err := writeMessage(&in, r, maxRequest); err != nil {
			return nil, err
		}
	}
	err := Serve(&in, &out)
	var got []*pb.UdfReply
	for out.Len() > 0 {
		r := &pb.UdfReply{}
		if err := readMessage(&out, r, maxRequest); err != nil {
			return nil, err
		}
		got = append(got, r)
	}
	return got, err
}

func TestServeRefusesWhatTheProtocolDoesNotAllow(t *testing.T) {
	start := &pb.UdfRequest{Request: &pb.UdfRequest_Start{Start: &pb.UdfStart{
		Job:     &pb.JobSpec{Program: "job.go", ProgramSource: words, NumReduceTasks: 1},
		Attempt: &pb.TaskAttemptId{Task: &pb.TaskId{Kind: pb.TaskKind_TASK_KIND_REDUCE}},
	}}}
	call := func(f pb.UdfFunction) *pb.UdfRequest {
		return &pb.UdfRequest{Request: &pb.UdfRequest_Call{Call: &pb.UdfCall{Function: f}}}
	}
	proceed := &pb.UdfRequest{Request: &pb.UdfRequest_Proceed{Proceed: &pb.UdfContinue{}}}
	for _, c := range []struct {
		name, want string
		reqs       []*pb.UdfRequest
	}{
		{"nothing", "", []*pb.UdfRequest{start}},
		{"no start", "want a start", []*pb.UdfRequest{call(Map)}},
		{"no function", "unknown function", []*pb.UdfRequest{start, call(0)}},
		{"no combiner", "unknown function", []*pb.UdfRequest{start, call(Combine)}},
		{"not a call", "want a call", []*pb.UdfRequest{start, proceed}},
		{"not records", "want records", []*pb.UdfRequest{start, call(Map), proceed}},
		{"gone", "EOF", []*pb.UdfRequest{start, call(Reduce)}},
	} {
		_, err := serve(c.reqs...)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: got %v, want %q", c.name, err, c.want)
		}
	}
	var in bytes.Buffer
	_ = binary.Write(&in, binary.BigEndian, uint32(maxRequest+1))
	if err := readMessage(&in, &pb.UdfRequest{}, maxRequest); !errors.Is(err, errTooLong) {
		t.Errorf("a message of %d bytes: %v", maxRequest+1, err)
	}
}

var (
	_ extsort.Records = (*records)(nil)
	_ proto.Message   = (*pb.UdfReply)(nil)
)
