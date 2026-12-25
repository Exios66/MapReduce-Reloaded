package udfhost

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// exitGrace is how long a host whose work is done may take to exit, e.g. to
// run what user code registered for that. A variable for the tests.
var exitGrace = 5 * time.Second

// checkTimeout bounds Check: a host that does not answer must not keep a
// worker from starting for ever.
const checkTimeout = 30 * time.Second

// PythonCommand returns the command that starts the host for Python job files
// with an interpreter.
func PythonCommand(interpreter string) []string {
	return []string{interpreter, "-m", "mapreduce_reloaded.udf"}
}

// Check reports whether cmd starts a host: the program is there, and has
// what it needs, such as the mapreduce_reloaded package.
func Check(cmd []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), checkTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, cmd[0], append(cmd[1:len(cmd):len(cmd)], "-check")...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s: %w: %s", strings.Join(cmd, " "), err, lastLine(string(out)))
	}
	return nil
}

func lastLine(s string) string {
	s = strings.TrimSpace(s)
	return s[strings.LastIndexByte(s, '\n')+1:]
}

// code stands for the functions of a job file in another language, in an
// api.Program. Open finds it there; its own methods only say that nothing
// started a host for it.
type code struct {
	cmd []string
	job *pb.JobSpec
}

// Program returns the program of job's job file, whose functions a host
// started with cmd runs. Without a cmd the program can be validated but not
// run.
func Program(job *pb.JobSpec, cmd []string) api.Program {
	c := &code{cmd, job}
	return api.Program{Mapper: c, Reducer: c}
}

func (c *code) err() error {
	return fmt.Errorf("%s is a job file in another language, and nothing here runs those", c.job.GetProgram())
}

func (c *code) Map(api.Context, []byte, []byte, api.Emitter) error { return c.err() }
func (c *code) Reduce(api.Context, []byte, iter.Seq[[]byte], api.Emitter) error {
	return c.err()
}

// Host is the worker's side of a running host. It serves one task attempt,
// and is not safe for concurrent use.
type Host struct {
	ctx         context.Context
	tc          api.Context
	cmd         *exec.Cmd
	in          io.WriteCloser
	out         *bufio.Reader
	stderr      *lineLogger
	r           uint32 // the job's partitions
	hasCombiner bool
	broken      bool // it failed, or was left in the middle of a call
	wait        func() error
}

// Open starts the host of a program from Program for one task attempt, and
// has it load the job file. User code's counters, logs and side files go to
// tc. The host is killed when ctx is done; otherwise the caller closes it.
// Open returns nil if p's functions run in this process.
func Open(ctx context.Context, p api.Program, tc api.Context) (*Host, error) {
	c, ok := p.Mapper.(*code)
	if !ok {
		return nil, nil
	}
	if len(c.cmd) == 0 {
		return nil, c.err()
	}
	h := &Host{ctx: ctx, tc: tc, r: c.job.GetNumReduceTasks(), stderr: &lineLogger{log: tc.Logger()}}
	h.cmd = exec.CommandContext(ctx, c.cmd[0], c.cmd[1:]...)
	h.cmd.Stderr = h.stderr
	h.cmd.WaitDelay = time.Second // for processes it started that outlive it
	in, err := h.cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := h.cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	h.in, h.out = in, bufio.NewReaderSize(out, 64<<10)
	if err := h.cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting the host of %s: %w", c.job.GetProgram(), err)
	}
	h.wait = sync.OnceValue(h.end)

	kind := pb.TaskKind_TASK_KIND_MAP
	if tc.Task().Kind == api.ReduceTask {
		kind = pb.TaskKind_TASK_KIND_REDUCE
	}
	reply, err := h.exchange(&pb.UdfRequest{Request: &pb.UdfRequest_Start{Start: &pb.UdfStart{
		Job:     c.job,
		Attempt: &pb.TaskAttemptId{Task: &pb.TaskId{Kind: kind, Index: tc.Task().Index}, Attempt: tc.Task().Attempt},
		Input:   []byte(tc.Input()),
	}}})
	if err == nil && reply.GetReady() == nil {
		err = errors.New("udfhost: the host did not say that it is ready")
	}
	if err != nil {
		h.failed(err)
		h.Close()
		return nil, err
	}
	h.hasCombiner = reply.GetReady().GetHasCombiner()
	return h, nil
}

// HasCombiner reports whether the job has a combiner and is to use it.
func (h *Host) HasCombiner() bool { return h.hasCombiner }

// Close ends the host, and returns once it has exited.
func (h *Host) Close() { _ = h.wait() }

// failed notes that the host is not waiting for its next call, if err says
// so. One that reported a Failure itself is about to exit.
func (h *Host) failed(err error) {
	var f *Failure
	h.broken = h.broken || err != nil && !errors.As(err, &f)
}

// end stops the host and returns its exit status as an error.
func (h *Host) end() error {
	_ = h.in.Close() // which tells it that there is no more to do
	if h.broken {
		_ = h.cmd.Process.Kill()
	}
	late := time.AfterFunc(exitGrace, func() { _ = h.cmd.Process.Kill() })
	defer late.Stop()
	err := h.cmd.Wait()
	h.stderr.flush()
	return err
}

// exchange sends a request and returns its reply, after passing on what user
// code logged, counted and wrote. The error of a reply that says the attempt
// failed is a *Failure.
func (h *Host) exchange(req *pb.UdfRequest) (*pb.UdfReply, error) {
	reply := &pb.UdfReply{}
	err := writeMessage(h.in, req, maxRequest)
	if err == nil {
		err = readMessage(h.out, reply, maxPair+replyRoom)
	}
	if errors.Is(err, errTooLong) {
		return nil, err // the host has not ended, and Close will kill it
	}
	if err != nil {
		if h.ctx.Err() != nil {
			return nil, h.ctx.Err() // which killed the host
		}
		if ended := h.wait(); ended != nil {
			err = ended
		}
		return nil, fmt.Errorf("the job file's process ended early: %w: %s", err, h.stderr.tail())
	}
	for _, l := range reply.GetLogs() {
		var level slog.Level // info, if the host sends one this does not know
		_ = level.UnmarshalText([]byte(l.GetLevel()))
		h.tc.Logger().Log(h.ctx, level, l.GetMessage())
	}
	for name, n := range reply.GetCounters() {
		h.tc.Count(name, n)
	}
	for _, s := range reply.GetSideOutputs() {
		f, err := h.tc.SideOutput(s.GetName())
		if err == nil {
			_, err = f.Write(s.GetData())
		}
		if err != nil {
			return nil, err
		}
	}
	if f := reply.GetFailure(); f != nil {
		return nil, &Failure{Message: f.GetMessage(), Record: f.Record, Fatal: f.GetFatal()}
	}
	return reply, nil
}

// Processed is input that wants to know when the job's function has gone
// through all the records read from it so far. Call reads many at a time, so
// that is later than they are read.
type Processed interface{ Processed() }

// Call runs one of the job's functions over in: the map function on each
// record, or the combiner or the reduce function on each group of records
// with the same key, which must be together. Records or groups are numbered
// from 0, and those in skip are left out. emit gets what the functions emit,
// with the partition of map output. It may make another call, which then runs
// inside this one, and may not keep the slices it is given. If in is
// Processed it hears of each batch the host is done with. After an error the
// host is of no more use.
func (h *Host) Call(fn pb.UdfFunction, in extsort.Records, skip []uint64, emit func(partition uint32, key, value []byte) error) (err error) {
	defer func() { h.failed(err) }()
	b := batcher{in: in}
	req := &pb.UdfRequest{Request: &pb.UdfRequest_Call{Call: &pb.UdfCall{Function: fn, Skip: skip}}}
	proceed := &pb.UdfRequest{Request: &pb.UdfRequest_Proceed{Proceed: &pb.UdfContinue{}}}
	for {
		reply, err := h.exchange(req)
		if err != nil {
			return err
		}
		keys, values, parts := reply.GetKeys(), reply.GetValues(), reply.GetPartitions()
		if len(keys) != len(values) || len(parts) > 0 && len(parts) != len(keys) {
			return errors.New("udfhost: the host sent keys without values or partitions")
		}
		for i, key := range keys {
			var p uint32
			switch {
			case len(parts) > 0:
				if p = parts[i]; p >= h.r {
					return &Failure{Message: fmt.Sprintf("the partitioner returned %d; there are %d partitions", p, h.r)}
				}
			case fn == Map:
				p = api.HashPartitioner.Partition(key, h.r)
			}
			if err := emit(p, key, values[i]); err != nil {
				return err
			}
		}
		if p, ok := in.(Processed); ok && (reply.GetDone() != nil || reply.GetMoreInput() != nil) {
			p.Processed()
		}
		switch reply.GetNext().(type) {
		case *pb.UdfReply_Done:
			return nil
		case *pb.UdfReply_MoreInput:
			records, err := b.next()
			if err != nil {
				return err
			}
			req = &pb.UdfRequest{Request: &pb.UdfRequest_Records{Records: records}}
		default:
			req = proceed
		}
	}
}

// batcher cuts a call's input into messages.
type batcher struct {
	in extsort.Records
	// The current message's keys and values, one after the other, with the
	// end of each. They are used again once the message is sent.
	keys, values       []byte
	keyEnds, valueEnds []int
}

func (b *batcher) next() (*pb.UdfRecords, error) {
	b.keys, b.values, b.keyEnds, b.valueEnds = b.keys[:0], b.values[:0], b.keyEnds[:0], b.valueEnds[:0]
	more := true
	for size := 0; size < flushBytes; {
		if more = b.in.Next(); !more {
			break
		}
		b.keys, b.values = append(b.keys, b.in.Key()...), append(b.values, b.in.Value()...)
		b.keyEnds, b.valueEnds = append(b.keyEnds, len(b.keys)), append(b.valueEnds, len(b.values))
		size = len(b.keys) + len(b.values) + pairBytes*len(b.keyEnds)
	}
	m := &pb.UdfRecords{Keys: cut(b.keys, b.keyEnds), Values: cut(b.values, b.valueEnds), Last: !more}
	return m, b.in.Err()
}

// cut returns the pieces of b between ends.
func cut(b []byte, ends []int) [][]byte {
	out, start := make([][]byte, len(ends)), 0
	for i, end := range ends {
		out[i], start = b[start:end], end
	}
	return out
}

// tailBytes is how much of the host's last output an error quotes.
const tailBytes = 2 << 10

// lineLogger logs each line written to it.
type lineLogger struct {
	log  *slog.Logger
	mu   sync.Mutex
	line []byte // not yet ended
	last []byte // the last tailBytes or so written
}

func (l *lineLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.last = append(l.last, p...); len(l.last) > 2*tailBytes {
		l.last = append(l.last[:0], l.last[len(l.last)-tailBytes:]...)
	}
	l.line = append(l.line, p...)
	for {
		if i := bytes.IndexByte(l.line, '\n'); i >= 0 {
			l.emit(bytes.TrimRight(l.line[:i], "\r"))
			l.line = l.line[i+1:]
			continue
		}
		if len(l.line) >= tailBytes { // too long to wait for its end
			n := whole(l.line)
			l.emit(l.line[:n])
			l.line = l.line[n:]
		}
		return len(p), nil
	}
}

// whole returns how much of b there is without the start of a character that
// it ends in, if it does.
func whole(b []byte) int {
	for i := len(b) - 1; i > len(b)-utf8.UTFMax; i-- {
		if utf8.RuneStart(b[i]) {
			if !utf8.FullRune(b[i:]) {
				return i
			}
			break
		}
	}
	return len(b)
}

func (l *lineLogger) emit(line []byte) {
	if len(line) > 0 {
		l.log.Info(string(line), "stream", "stderr")
	}
}

func (l *lineLogger) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.emit(bytes.TrimRight(l.line, "\r"))
	l.line = nil
}

// tail returns the last lines written, at most tailBytes, on one line.
func (l *lineLogger) tail() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(strings.Fields(string(l.last[max(0, len(l.last)-tailBytes):])), " ")
}
