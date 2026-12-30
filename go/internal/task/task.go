// Package task runs one attempt of a map or reduce task (§3.1). Local mode
// runs every task with it in turn; a worker runs the tasks it is given.
//
// An attempt writes its files under temporary names and commits them only
// once they are complete, so a failed or duplicate attempt never leaves a
// partial file under a final name (§3.3).
package task

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/exios66/mapreduce-reloaded/go/internal/combine"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/internal/formats"
	"github.com/exios66/mapreduce-reloaded/go/internal/formats/kv"
	"github.com/exios66/mapreduce-reloaded/go/internal/storage"
	"github.com/exios66/mapreduce-reloaded/go/internal/udfhost"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// Framework counters, reported alongside the user's.
const (
	MapInputRecords     = "map.input.records"
	MapInputBytes       = "map.input.bytes" // the split's size
	MapOutputRecords    = "map.output.records"
	MapOutputBytes      = "map.output.bytes" // file sizes, after combining and compression
	ReduceInputRecords  = "reduce.input.records"
	ReduceOutputRecords = "reduce.output.records"
	ReduceOutputBytes   = "reduce.output.bytes" // keys and values emitted, before the output format
	SkippedRecords      = "skipped.records"
)

// MapOutput returns the path of map task m's output for partition r in dir.
func MapOutput(dir string, m, r int) string {
	return filepath.Join(dir, fmt.Sprintf("map-%05d-r-%05d.kv", m, r))
}

// StoredMapOutput returns the name, in the job's TempDir under output, that
// attempt id of a map task gives its output for partition r when it writes
// to shared storage. It names the job as well as the attempt: a worker that
// has not yet heard that an earlier job ended may still write to the same
// output directory.
func StoredMapOutput(output, job string, id api.TaskID, r int) string {
	return storage.Join(output, TempDir, fmt.Sprintf("map-%05d-r-%05d.%s.attempt-%d.kv", id.Index, r, job, id.Attempt))
}

type (
	jobKey      struct{}
	progressKey struct{}
	checkKey    struct{}
)

// WithJob returns a context that makes an attempt write its uncommitted files
// to the directory that Setup made for job. Without it, job is "".
func WithJob(ctx context.Context, job string) context.Context {
	return context.WithValue(ctx, jobKey{}, job)
}

// tempFile returns the name under which the attempt with ctx writes the
// output file called name before it commits it.
func tempFile(ctx context.Context, output, name string, attempt uint32) string {
	job, _ := ctx.Value(jobKey{}).(string)
	return attemptPath(storage.Join(jobDir(output, job), name), attempt)
}

// jobDir returns the directory in TempDir, under output, of a job's own.
func jobDir(output, job string) string {
	if job == "" {
		return storage.Join(output, TempDir)
	}
	return storage.Join(output, TempDir, job)
}

// WithCheck returns a context that makes an attempt pass its counters to
// check once its work is done, and fail with its error, if any, so that it
// commits nothing.
func WithCheck(ctx context.Context, check func(counts map[string]int64) error) context.Context {
	return context.WithValue(ctx, checkKey{}, check)
}

// WithProgress returns a context that makes Map call report after each
// record, or batch of them if a host maps them, with the fraction of the split's bytes it has read, from 0 to 1. It
// runs on the attempt's goroutine once per record, so it must be quick. The
// fraction counts reading the input only: it reaches 1 before Map sorts and
// writes the output. Map reports nothing for an input reader that cannot say
// how far it has read.
func WithProgress(ctx context.Context, report func(fraction float64)) context.Context {
	if report == nil {
		return ctx
	}
	return context.WithValue(ctx, progressKey{}, report)
}

// Map runs a map task attempt: it maps one split and writes one sorted,
// combined MRKV file per reduce task to dir, named by MapOutput. It skips the
// split's records numbered in skip (§4.6). User code logs to log, which
// the caller tags with the task. It returns the size of each file and the
// attempt's counters. It stops with ctx's error when ctx is done.
func Map(ctx context.Context, spec api.JobSpec, id api.TaskID, split formats.Split, dir string, skip []uint64, log *slog.Logger) (sizes []int64, counts map[string]int64, err error) {
	// The partitions are written under attempt names and committed together
	// once every one is written.
	name := func(r int) string { return MapOutput(dir, int(id.Index), r) }
	return mapSplit(ctx, spec, id, split, dir, func(r int) string { return attemptPath(name(r), id.Attempt) }, name, skip, log)
}

// MapToStorage runs a map task attempt of job as Map does, but writes its
// output to the job's TempDir, named by StoredMapOutput, where it outlives
// this machine (ADR 0026). Only the sort's spills go to dir. The names are
// the attempt's own, so there is nothing to commit: the coordinator's record
// of the attempt that finished says which files to read.
func MapToStorage(ctx context.Context, spec api.JobSpec, job string, id api.TaskID, split formats.Split, dir string, skip []uint64, log *slog.Logger) (sizes []int64, counts map[string]int64, err error) {
	name := func(r int) string { return StoredMapOutput(spec.Output, job, id, r) }
	return mapSplit(ctx, spec, id, split, dir, name, name, skip, log)
}

// mapSplit is Map, which writes partition r to tmp(r) and commits it as
// final(r), or as it is if the two are the same.
func mapSplit(ctx context.Context, spec api.JobSpec, id api.TaskID, split formats.Split, dir string, tmp, final func(r int) string, skip []uint64, log *slog.Logger) (sizes []int64, counts map[string]int64, err error) {
	in, err := formats.Input(spec.InputFormat)
	if err != nil {
		return nil, nil, err
	}
	codec, err := kv.ParseCodec(spec.IntermediateCodec)
	if err != nil {
		return nil, nil, err
	}
	tc := newContext(ctx, spec, id, skip, log)
	tc.input = split.Path
	defer tc.commitSide(&err)
	// This runs after recovered has seen any panic, so an attempt that fails,
	// e.g. out of disk space, leaves no partition behind (#183).
	var tmps []string
	defer func() {
		for r, name := range tmps {
			if err == nil && name != final(r) {
				err = storage.Commit(ctx, name, final(r))
			}
			if err != nil {
				_ = storage.Delete(context.WithoutCancel(ctx), name) // best effort: the attempt has already failed
			}
		}
	}()
	defer recovered(&err)
	// The job file's functions run in a host if they are not in Go; host is
	// nil if they run here.
	host, err := udfhost.Open(ctx, spec.Program, tc)
	if err != nil {
		return nil, nil, err
	}
	if host != nil {
		defer host.Close()
	}
	p := spec.Program
	partitioner := p.Partitioner
	if partitioner == nil {
		partitioner = api.HashPartitioner
	}

	sorters := make([]*extsort.Sorter, spec.R)
	for r := range sorters {
		cfg := extsort.Config{Dir: dir, Budget: extsort.DefaultBudget / len(sorters), Codec: codec}
		switch {
		case host != nil && host.HasCombiner():
			cfg.Combine = hostedCombine(tc, host)
		case host == nil && p.Combiner != nil:
			cfg.Combine = combine.Func(tc, p.Combiner)
		}
		sorters[r] = extsort.New(cfg)
		defer closeJoin(&err, sorters[r])
	}

	records, err := in.Open(ctx, split)
	if err != nil {
		return nil, nil, err
	}
	defer closeJoin(&err, records)
	tc.Count(MapInputBytes, split.End-split.Start)
	input := &mapInput{RecordReader: records, tc: tc, size: float64(split.End - split.Start)}
	input.report, _ = ctx.Value(progressKey{}).(func(float64))
	input.pos, _ = records.(formats.Positioned)
	add := func(partition uint32, key, value []byte) error {
		tc.Count(MapOutputRecords, 1)
		return sorters[partition].Add(key, value)
	}
	if host != nil {
		if err := host.Call(udfhost.Map, input, skip, add); err != nil {
			return nil, nil, crashed(err)
		}
	} else {
		emit := emitter(func(key, value []byte) error { return add(partitioner.Partition(key, spec.R), key, value) })
		for n := uint64(0); input.Next(); n++ {
			if err := tc.call(n, func() error { return p.Mapper.Map(tc, input.Key(), input.Value(), emit) }); err != nil {
				return nil, nil, err
			}
			input.Processed()
		}
		if err := input.Err(); err != nil {
			return nil, nil, err
		}
	}

	sizes = make([]int64, len(sorters))
	for r, s := range sorters {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		sorted, err := s.Sorted()
		if err != nil {
			return nil, nil, err
		}
		tmps = append(tmps, tmp(r))
		if sizes[r], err = writeKV(ctx, tmps[r], codec, sorted); err != nil {
			return nil, nil, err
		}
		tc.Count(MapOutputBytes, sizes[r])
	}
	if host != nil {
		host.Close() // now, as the attempt may be cancelled while it exits
	}
	return sizes, tc.counts, tc.done() // a cancel during the last write commits no side files
}

// mapInput is the records of a map task's split. It counts them, and ends
// with ctx's error when the attempt is cancelled.
type mapInput struct {
	formats.RecordReader
	tc     *taskContext
	pos    formats.Positioned // nil if the format cannot say how far it has read
	report func(fraction float64)
	size   float64 // of the split, in bytes
}

func (m *mapInput) Next() bool {
	if m.tc.ctx.Err() != nil || !m.RecordReader.Next() {
		return false
	}
	m.tc.Count(MapInputRecords, 1)
	return true
}

// Processed reports how much of the split is read. It is for when every record
// read has been mapped, as udfhost.Processed says of a host.
func (m *mapInput) Processed() {
	if m.report == nil || m.pos == nil || m.size == 0 || m.pos.Offset() == 0 {
		return
	}
	// The last line may end past the split, so Offset can exceed it.
	m.report(min(float64(m.pos.Offset())/m.size, 1))
}

func (m *mapInput) Err() error { return errors.Join(m.tc.ctx.Err(), m.RecordReader.Err()) }

// hostedCombine runs the combiner of a job file in another language.
func hostedCombine(tc *taskContext, host *udfhost.Host) extsort.CombineFunc {
	return combine.Counted(tc, func(in extsort.Records, emit func(key, value []byte) error) error {
		return host.Call(udfhost.Combine, in, nil, func(_ uint32, key, value []byte) error { return emit(key, value) })
	})
}

// crashed returns err as a *CrashError if it says that the user's code
// crashed on a record in its host.
func crashed(err error) error {
	var f *udfhost.Failure
	if errors.As(err, &f) && f.Record != nil {
		return &CrashError{Record: *f.Record, Panic: f.Message}
	}
	return err
}

// TempDir is the directory under a job's output where attempts write
// before committing. Readers of the output skip it, as they skip every name
// starting with "_". The job creates it with Setup and removes it with
// Cleanup; attempts never create it, so one that runs after the job has
// finished fails and leaves nothing behind. What an attempt commits is in a
// directory of its job's own in there, so that this also holds once another
// job has set up the same output.
const TempDir = "_temporary"

// Reduce runs a reduce task attempt over partition id.Index of every map
// task's output, given in map task order, and writes
// <spec.Output>/part-r-<id.Index> through a file in TempDir. It skips the key
// groups numbered in skip (§4.6). User code logs to log, which the caller
// tags with the task. It returns the attempt's counters. It stops with ctx's
// error when ctx is done.
func Reduce(ctx context.Context, spec api.JobSpec, id api.TaskID, sources []extsort.Records, skip []uint64, log *slog.Logger) (counts map[string]int64, err error) {
	codec, err := kv.ParseCodec(spec.OutputCodec)
	if err != nil {
		return nil, err
	}
	out, err := formats.Output(spec.OutputFormat, codec)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("part-r-%05d", id.Index)
	path := storage.Join(spec.Output, name)
	tmp := tempFile(ctx, spec.Output, name, id.Attempt)
	w, err := out.Create(ctx, tmp)
	if err != nil {
		return nil, err
	}
	defer commit(ctx, &err, w, tmp, path)

	tc := newContext(ctx, spec, id, skip, log)
	defer tc.commitSide(&err) // before the part file, which marks the task done
	defer recovered(&err)
	emit := emitter(func(key, value []byte) error {
		tc.Count(ReduceOutputRecords, 1)
		tc.Count(ReduceOutputBytes, int64(len(key)+len(value)))
		return w.Write(key, value)
	})
	merged := extsort.Merge(sources...) // in map task order, so equal keys stay in input order
	host, err := udfhost.Open(ctx, spec.Program, tc)
	if err != nil {
		return nil, err
	}
	if host != nil {
		defer host.Close()
		err := host.Call(udfhost.Reduce, counted{merged, tc}, skip, func(_ uint32, key, value []byte) error { return emit(key, value) })
		if err != nil {
			return nil, crashed(err)
		}
		host.Close() // now, as the attempt may be cancelled while it exits
		return tc.counts, tc.done()
	}
	n := uint64(0)
	for key, values := range extsort.Groups(counted{merged, tc}) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := tc.call(n, func() error { return spec.Program.Reducer.Reduce(tc, key, values, emit) }); err != nil {
			return nil, err
		}
		n++
	}
	if err := merged.Err(); err != nil {
		return nil, err
	}
	return tc.counts, tc.done() // a cancel during the last group commits nothing
}

// OpenSources opens MRKV files as reduce sources. The returned function
// closes them.
func OpenSources(paths []string) ([]extsort.Records, func() error, error) {
	files := make([]*os.File, 0, len(paths))
	closeAll := func() error {
		var errs []error
		for _, f := range files {
			errs = append(errs, f.Close())
		}
		return errors.Join(errs...)
	}
	sources := make([]extsort.Records, len(paths))
	for i, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		files = append(files, f)
		sources[i] = kv.NewReader(f)
	}
	return sources, closeAll, nil
}

// sized counts the bytes written to a file.
type sized struct {
	io.Writer
	n int64
}

func (s *sized) Write(p []byte) (int, error) {
	n, err := s.Writer.Write(p)
	s.n += int64(n)
	return n, err
}

// writeKV writes records to a new MRKV file called name, compressed with
// codec, and returns its size. The caller commits or removes the file.
func writeKV(ctx context.Context, name string, codec kv.Codec, records extsort.Records) (size int64, err error) {
	f, err := storage.Create(ctx, name)
	if err != nil {
		return 0, err
	}
	defer closeJoin(&err, f)
	out := &sized{Writer: f}
	w := kv.NewWriterCodec(out, codec)
	for records.Next() {
		if err := w.Write(records.Key(), records.Value()); err != nil {
			return 0, err
		}
	}
	if err := errors.Join(records.Err(), w.Close()); err != nil {
		return 0, err
	}
	return out.n, nil
}

// CheckOutput returns an error if output already holds part files, so that
// a job's output is never mixed with an earlier job's.
func CheckOutput(ctx context.Context, output string) error {
	// output is a literal name; only the part files are a pattern.
	parts, err := storage.List(ctx, storage.Join(storage.Escape(output), "part-r-*"))
	if err == nil && len(parts) > 0 {
		err = fmt.Errorf("task: %s already holds job output", output)
	}
	return err
}

// Setup creates TempDir, and in it the directory of job unless that is "",
// as it is for a job that runs in one process.
func Setup(ctx context.Context, output, job string) error {
	return storage.MkdirAll(ctx, jobDir(output, job))
}

// Cleanup removes a finished job's TempDir, with the files of attempts that
// failed or died before committing.
func Cleanup(ctx context.Context, output string) error {
	return storage.DeleteAll(ctx, storage.Join(output, TempDir))
}

func attemptPath(path string, attempt uint32) string {
	return fmt.Sprintf("%s.attempt-%d", path, attempt)
}

// commit closes c, then commits tmp as path if the attempt succeeded, or
// removes tmp if it failed. Use it with defer.
func commit(ctx context.Context, err *error, c io.Closer, tmp, path string) {
	if *err = errors.Join(*err, c.Close()); *err == nil {
		*err = storage.Commit(ctx, tmp, path)
	}
	if *err != nil {
		_ = storage.Delete(context.WithoutCancel(ctx), tmp) // best effort: the attempt has already failed
	}
}

// closeJoin closes c, adding any error to *err. Use it with defer.
func closeJoin(err *error, c io.Closer) { *err = errors.Join(*err, c.Close()) }

// CrashError is the error of an attempt whose user code panicked on a
// record: for a map task, the input record's number in its split; for a
// reduce task, the key group's number. Both count from 0 (§4.6).
type CrashError struct {
	Record uint64
	Panic  any
}

func (e *CrashError) Error() string {
	return fmt.Sprintf("task: user code panicked on record %d: %v", e.Record, e.Panic)
}

// taskContext is the api.Context of one attempt. An attempt runs on one
// goroutine, so its counters need no locking.
type taskContext struct {
	ctx    context.Context // the attempt's, for its side files
	task   api.TaskID
	params map[string]string
	input  string // the split's file, in a map task
	counts map[string]int64
	logger *slog.Logger
	output string
	side   map[string]*sideFile
	skip   map[uint64]bool
}

func newContext(ctx context.Context, spec api.JobSpec, id api.TaskID, skip []uint64, log *slog.Logger) *taskContext {
	c := &taskContext{
		ctx:    ctx,
		task:   id,
		params: spec.Params,
		output: spec.Output,
		side:   map[string]*sideFile{},
		counts: map[string]int64{},
		logger: log,
		skip:   map[uint64]bool{},
	}
	for _, n := range skip {
		c.skip[n] = true
	}
	return c
}

// done returns why the attempt may not commit its work, or nil: it was
// cancelled, or its counters fail the check of WithCheck.
func (c *taskContext) done() error {
	if check, ok := c.ctx.Value(checkKey{}).(func(map[string]int64) error); ok {
		if err := check(c.counts); err != nil {
			return err
		}
	}
	return c.ctx.Err()
}

// skipped reports whether to skip record n, and if so counts it.
func (c *taskContext) skipped(n uint64) bool {
	if c.skip[n] {
		c.Count(SkippedRecords, 1)
	}
	return c.skip[n]
}

// call runs f, the user's code for record n, unless n is to be skipped. A
// panic in f becomes a *CrashError, so the worker can report the record.
func (c *taskContext) call(n uint64, f func() error) (err error) {
	if c.skipped(n) {
		return nil
	}
	defer func() {
		if v := recover(); v != nil {
			err = &CrashError{Record: n, Panic: v}
		}
	}()
	return f()
}

// recovered turns a panic in user code outside any one record, such as a
// combiner's in the final spill, into the attempt's error, so that the
// attempt fails and commits nothing.
func recovered(err *error) {
	if v := recover(); v != nil {
		*err = fmt.Errorf("task: panic: %v", v)
	}
}

func (c *taskContext) Task() api.TaskID               { return c.task }
func (c *taskContext) Param(name string) string       { return c.params[name] }
func (c *taskContext) Input() string                  { return c.input }
func (c *taskContext) Count(name string, delta int64) { c.counts[name] += delta }
func (c *taskContext) Logger() *slog.Logger           { return c.logger }

func (c *taskContext) SideOutput(name string) (io.Writer, error) {
	if name != filepath.Base(name) || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
		strings.HasPrefix(name, "part-") {
		return nil, fmt.Errorf("task: bad side output name %q", name)
	}
	if s := c.side[name]; s != nil {
		return s, nil
	}
	tmp := tempFile(c.ctx, c.output, fmt.Sprintf("%s.%v-%d", name, c.task.Kind, c.task.Index), c.task.Attempt)
	f, err := storage.Create(c.ctx, tmp)
	if err != nil {
		return nil, err
	}
	s := &sideFile{Writer: bufio.NewWriter(f), f: f, tmp: tmp, path: storage.Join(c.output, name)}
	c.side[name] = s
	return s, nil
}

// commitSide commits the attempt's side files if *err is nil, and removes
// them otherwise. Use it with defer.
func (c *taskContext) commitSide(err *error) {
	for _, s := range c.side {
		commit(c.ctx, err, s, s.tmp, s.path)
	}
}

// sideFile is a side output being written under its temporary name.
type sideFile struct {
	*bufio.Writer
	f         io.Closer
	tmp, path string
}

func (s *sideFile) Close() error { return errors.Join(s.Flush(), s.f.Close()) }

// counted counts the records read through it as ReduceInputRecords.
type counted struct {
	extsort.Records
	ctx *taskContext
}

func (c counted) Next() bool {
	if !c.Records.Next() {
		return false
	}
	c.ctx.Count(ReduceInputRecords, 1)
	return true
}

type emitter func(key, value []byte) error

func (f emitter) Emit(key, value []byte) error { return f(key, value) }
