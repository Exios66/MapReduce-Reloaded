package udfhost

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/internal/jobfile"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// Main is mr udf-host: it serves a worker on the standard streams, which it
// first takes away from user code, so that what that prints goes to standard
// error. With -check it only says that it can start. It returns the exit
// status.
func Main(args []string) int {
	if len(args) > 0 && args[0] == "-check" {
		return 0
	}
	in, out := os.Stdin, os.Stdout
	os.Stdin, _ = os.Open(os.DevNull)
	os.Stdout = os.Stderr
	if err := Serve(in, out); err != nil {
		var f *Failure
		if !errors.As(err, &f) { // the worker has a Failure already
			_, _ = fmt.Fprintln(os.Stderr, "mr udf-host:", err)
		}
		return 1
	}
	return 0
}

// Serve is the host for Go job files (ADR 0015). It answers a worker's
// requests until there are no more. It returns a *Failure if the attempt
// failed, which it has told the worker, and otherwise what broke the
// conversation.
func Serve(in io.Reader, out io.Writer) error {
	s := &server{in: bufio.NewReaderSize(in, 64<<10), out: out, pending: &pb.UdfReply{}, side: map[string]*sideFile{}}
	err := s.serve()
	var f *Failure
	if errors.As(err, &f) {
		// Its output is no use now, but its log says how it came to fail.
		s.mu.Lock()
		defer s.mu.Unlock()
		message := strings.ToValidUTF8(f.Message[:min(len(f.Message), maxFailure)], "\uFFFD")
		reply := &pb.UdfReply{Logs: s.pending.Logs, Next: &pb.UdfReply_Failure{
			Failure: &pb.UdfFailure{Message: message, Record: f.Record, Fatal: f.Fatal},
		}}
		sent := writeMessage(out, reply, maxPair+replyRoom)
		if errors.Is(sent, errTooLong) { // the log is
			reply.Logs = nil
			sent = writeMessage(out, reply, maxPair+replyRoom)
		}
		return errors.Join(err, sent)
	}
	return err
}

// maxFailure is the most bytes of an error's message that are sent.
const maxFailure = 64 << 10

// server is the host's side of an attempt, and the api.Context of its user
// code. The program runs on the goroutine that serves the worker, so only
// what goroutines of its own might also reach is guarded: the log.
type server struct {
	in     io.Reader
	out    io.Writer
	broken error // what broke the conversation, or an inner call's error

	program     api.Program
	partitioner api.Partitioner // nil if the worker is to use the hash
	r           uint32
	task        api.TaskID
	params      map[string]string
	input       string
	logger      *slog.Logger

	mu        sync.Mutex   // guards pending.Logs
	pending   *pb.UdfReply // what the next reply will carry, besides output
	sideBytes int
	side      map[string]*sideFile
}

func (s *server) serve() error {
	req := &pb.UdfRequest{}
	if err := readMessage(s.in, req, maxRequest); err != nil {
		return err
	}
	if req.GetStart() == nil {
		return errors.New("got no start; want a start")
	}
	reply, err := s.start(req.GetStart())
	for {
		if err != nil {
			return err
		}
		if err = s.send(reply); err != nil {
			return err
		}
		req := &pb.UdfRequest{}
		if err = readMessage(s.in, req, maxRequest); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		if req.GetCall() == nil {
			return errors.New("got something else; want a call")
		}
		reply, err = s.run(req.GetCall())
	}
}

func (s *server) start(m *pb.UdfStart) (*pb.UdfReply, error) {
	var err error
	if s.program, err = jobfile.Load(m.GetJob().GetProgramSource()); err != nil {
		return nil, &Failure{Message: m.GetJob().GetProgram() + ": " + err.Error(), Fatal: true}
	}
	if !m.GetJob().GetUseCombiner() {
		s.program.Combiner = nil
	}
	if m.GetJob().GetPartitioner() == "" {
		s.partitioner = s.program.Partitioner
	}
	s.r, s.params, s.input = m.GetJob().GetNumReduceTasks(), m.GetJob().GetParams(), string(m.GetInput())
	s.task = api.TaskID{Kind: api.MapTask, Index: m.GetAttempt().GetTask().GetIndex(), Attempt: m.GetAttempt().GetAttempt()}
	if m.GetAttempt().GetTask().GetKind() == pb.TaskKind_TASK_KIND_REDUCE {
		s.task.Kind = api.ReduceTask
	}
	s.logger = slog.New(&logHandler{add: s.log})
	return s.reply(&pb.UdfReply{Next: &pb.UdfReply_Ready{Ready: &pb.UdfReady{HasCombiner: s.program.Combiner != nil}}}), nil
}

// send sends a reply. One that is too long is a Failure.
func (s *server) send(r *pb.UdfReply) error {
	err := writeMessage(s.out, r, maxPair+replyRoom)
	if errors.Is(err, errTooLong) {
		return &Failure{Message: err.Error()}
	}
	return err
}

// reply returns r with everything pending added to it.
func (s *server) reply(r *pb.UdfReply) *pb.UdfReply {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.Logs, r.Counters, r.SideOutputs = s.pending.Logs, s.pending.Counters, s.pending.SideOutputs
	s.pending, s.sideBytes = &pb.UdfReply{}, 0
	return r
}

// exchange sends a reply and returns the answer to it. A call that comes
// first runs to its end inside the current one. After an error every later
// exchange fails with it too, whatever user code made of the first.
func (s *server) exchange(r *pb.UdfReply) (*pb.UdfRequest, error) {
	for s.broken == nil {
		req := &pb.UdfRequest{}
		if s.broken = s.send(r); s.broken != nil {
			break
		}
		if s.broken = readMessage(s.in, req, maxRequest); s.broken != nil {
			break
		}
		if req.GetCall() == nil {
			return req, nil
		}
		r, s.broken = s.run(req.GetCall())
	}
	return nil, s.broken
}

// more returns the current call's next records.
func (s *server) more() (*pb.UdfRecords, error) {
	req, err := s.exchange(s.reply(&pb.UdfReply{Next: &pb.UdfReply_MoreInput{MoreInput: &pb.UdfMoreInput{}}}))
	if err == nil && req.GetRecords() == nil {
		s.broken = errors.New("got something else; want records")
		err = s.broken
	}
	return req.GetRecords(), err
}

// run runs a call to its end and returns its last reply.
func (s *server) run(call *pb.UdfCall) (*pb.UdfReply, error) {
	fn, out := call.GetFunction(), &output{s: s}
	var err error
	switch {
	case fn == Map:
		out.partitioner = s.partitioner
		err = s.runMap(out, call.GetSkip())
	case fn == Combine && s.program.Combiner != nil:
		err = s.runGroups(s.program.Combiner, out, nil, true)
	case fn == Reduce:
		err = s.runGroups(s.program.Reducer, out, call.GetSkip(), false)
	default:
		return nil, fmt.Errorf("unknown function %v", fn)
	}
	if err != nil {
		return nil, err
	}
	r := out.take()
	r.Next = &pb.UdfReply_Done{Done: &pb.UdfDone{}}
	return s.reply(r), nil
}

// user runs f, the user's code for a record. A panic becomes a Failure with
// the record's number, unless known is false, and an error one without.
func (s *server) user(n uint64, known bool, f func() error) (err error) {
	defer func() {
		p := recover()
		switch {
		case s.broken != nil:
			err = s.broken
		case p != nil && known:
			err = &Failure{Message: fmt.Sprintf("panic: %v", p), Record: &n}
		case p != nil:
			err = &Failure{Message: fmt.Sprintf("panic: %v", p)}
		case err != nil:
			err = &Failure{Message: err.Error()}
		}
	}()
	return f()
}

func (s *server) runMap(out *output, skip []uint64) error {
	in := input{s: s, m: &pb.UdfRecords{}}
	for n := uint64(0); in.Next(); n++ {
		if s.skipped(n, skip) {
			continue
		}
		if err := s.user(n, true, func() error { return s.program.Mapper.Map(s, in.Key(), in.Value(), out) }); err != nil {
			return err
		}
	}
	return in.err
}

// runGroups runs f, a reducer or a combiner, on each key group.
func (s *server) runGroups(f api.Reducer, out *output, skip []uint64, combine bool) error {
	in, n := input{s: s, m: &pb.UdfRecords{}}, uint64(0)
	for key, values := range extsort.Groups(&in) {
		out.only, out.key = combine, key
		if !s.skipped(n, skip) {
			if err := s.user(n, !combine, func() error { return f.Reduce(s, key, values, out) }); err != nil {
				return err
			}
		}
		n++
	}
	return in.err
}

// skipped reports whether to skip record or group n, and if so counts it.
func (s *server) skipped(n uint64, skip []uint64) bool {
	if !slices.Contains(skip, n) {
		return false
	}
	s.Count(SkippedRecords, 1)
	return true
}

// input is a call's records, which it reads as they are used.
type input struct {
	s   *server
	m   *pb.UdfRecords
	i   int // the record after the current one, in m
	err error
}

func (in *input) Next() bool {
	for in.i == len(in.m.GetKeys()) {
		if in.err != nil || in.m.GetLast() {
			return false
		}
		in.m, in.err = in.s.more()
		in.i = 0
	}
	in.i++
	return true
}

func (in *input) Key() []byte   { return in.m.GetKeys()[in.i-1] }
func (in *input) Value() []byte { return in.m.GetValues()[in.i-1] }
func (in *input) Err() error    { return in.err }

// output gathers what a call emits, and sends it on as it grows.
type output struct {
	s           *server
	partitioner api.Partitioner
	only        bool // the call may emit only key: it is a combiner's
	key         []byte
	r           pb.UdfReply
	size        int
}

func (o *output) Emit(key, value []byte) error {
	if o.s.broken != nil {
		return o.s.broken
	}
	if o.only && !bytes.Equal(o.key, key) {
		return fmt.Errorf("combiner emitted key %q while combining %q", key, o.key)
	}
	if n := len(key) + len(value); n > maxPair {
		// Not a crash on this record, which would then be skipped, and leave
		// the output without it. Nor may the mapper ignore it.
		o.s.broken = &Failure{Message: fmt.Sprintf("a key and its value have %d bytes; the most is %d", n, maxPair)}
		return o.s.broken
	}
	if o.partitioner != nil {
		p := o.partitioner.Partition(key, o.s.r)
		if p >= o.s.r { // a panic, as the mapper may ignore an error
			panic(fmt.Sprintf("the partitioner returned %d; there are %d partitions", p, o.s.r))
		}
		o.r.Partitions = append(o.r.Partitions, p)
	}
	// The caller may use its slices again.
	both := append(append(make([]byte, 0, len(key)+len(value)), key...), value...)
	o.r.Keys, o.r.Values = append(o.r.Keys, both[:len(key)]), append(o.r.Values, both[len(key):])
	if o.size += len(both) + pairBytes; o.size < flushBytes {
		return nil
	}
	_, err := o.s.exchange(o.s.reply(o.take()))
	return err
}

// take returns what was gathered, and forgets it.
func (o *output) take() *pb.UdfReply {
	r := &pb.UdfReply{Keys: o.r.Keys, Values: o.r.Values, Partitions: o.r.Partitions}
	o.r.Keys, o.r.Values, o.r.Partitions, o.size = nil, nil, nil, 0
	return r
}

func (s *server) Task() api.TaskID         { return s.task }
func (s *server) Param(name string) string { return s.params[name] }
func (s *server) Input() string            { return s.input }
func (s *server) Logger() *slog.Logger     { return s.logger }

func (s *server) Count(name string, delta int64) {
	if s.pending.Counters == nil {
		s.pending.Counters = map[string]int64{}
	}
	s.pending.Counters[strings.ToValidUTF8(name, "\uFFFD")] += delta
}

func (s *server) log(level, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending.Logs = append(s.pending.Logs, &pb.UdfLog{Level: level, Message: strings.ToValidUTF8(message, "\uFFFD")})
}

func (s *server) SideOutput(name string) (io.Writer, error) {
	if name != filepath.Base(name) || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
		strings.HasPrefix(name, "part-") {
		return nil, fmt.Errorf("bad side output name %q", name)
	}
	if s.side[name] == nil {
		s.side[name] = &sideFile{s, name}
		if _, err := s.side[name].Write(nil); err != nil { // the file exists even if empty
			return nil, err
		}
	}
	return s.side[name], nil
}

type sideFile struct {
	s    *server
	name string
}

// Write sends much data in pieces, as a reply has a limit.
func (f *sideFile) Write(p []byte) (int, error) {
	n := 0
	for ; len(p)-n > flushBytes; n += flushBytes {
		if err := f.write(p[n : n+flushBytes]); err != nil {
			return n, err
		}
	}
	if err := f.write(p[n:]); err != nil {
		return n, err
	}
	return len(p), nil
}

func (f *sideFile) write(p []byte) error {
	s := f.s
	if n := len(s.pending.SideOutputs); n > 0 && s.pending.SideOutputs[n-1].Name == f.name {
		s.pending.SideOutputs[n-1].Data = append(s.pending.SideOutputs[n-1].Data, p...)
	} else {
		s.pending.SideOutputs = append(s.pending.SideOutputs, &pb.UdfSideOutput{Name: f.name, Data: bytes.Clone(p)})
	}
	if s.sideBytes += len(p); s.sideBytes >= flushBytes {
		// Without the output gathered so far, so that no combine call can
		// come back while user code is inside a write.
		if _, err := s.exchange(s.reply(&pb.UdfReply{})); err != nil {
			return err
		}
	}
	return nil
}

// logHandler passes on each record as a level and one line: its message and
// its attributes, as slog's text handler writes them.
type logHandler struct {
	add  func(level, message string)
	with []func(slog.Handler) slog.Handler
}

func (h *logHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *logHandler) Handle(ctx context.Context, r slog.Record) error {
	var b bytes.Buffer
	var t slog.Handler = slog.NewTextHandler(&b, &slog.HandlerOptions{
		Level: slog.Level(-1 << 10),
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && (a.Key == slog.TimeKey || a.Key == slog.LevelKey || a.Key == slog.MessageKey) {
				return slog.Attr{}
			}
			return a
		},
	})
	for _, with := range h.with {
		t = with(t)
	}
	if err := t.Handle(ctx, r); err != nil {
		return err
	}
	level := "debug"
	switch {
	case r.Level >= slog.LevelError:
		level = "error"
	case r.Level >= slog.LevelWarn:
		level = "warn"
	case r.Level >= slog.LevelInfo:
		level = "info"
	}
	h.add(level, strings.TrimSpace(r.Message+" "+b.String()))
	return nil
}

func (h *logHandler) and(with func(slog.Handler) slog.Handler) slog.Handler {
	return &logHandler{h.add, append(h.with[:len(h.with):len(h.with)], with)}
}

func (h *logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h.and(func(t slog.Handler) slog.Handler { return t.WithAttrs(attrs) })
}

func (h *logHandler) WithGroup(name string) slog.Handler {
	return h.and(func(t slog.Handler) slog.Handler { return t.WithGroup(name) })
}
