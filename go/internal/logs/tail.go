package logs

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// Lines returns a handler that passes on each record as its time, its level
// and one line: the message and the attributes, as slog's text handler
// writes them. It takes the records for which enabled is true.
func Lines(enabled func(context.Context, slog.Level) bool, add func(time.Time, slog.Level, string)) slog.Handler {
	return &lines{enabled: enabled, add: add}
}

type lines struct {
	enabled func(context.Context, slog.Level) bool
	add     func(time.Time, slog.Level, string)
	with    []func(slog.Handler) slog.Handler
}

func (h *lines) Enabled(ctx context.Context, level slog.Level) bool { return h.enabled(ctx, level) }

func (h *lines) Handle(ctx context.Context, r slog.Record) error {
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
	err := t.Handle(ctx, r)
	h.add(r.Time, r.Level, strings.TrimSpace(r.Message+" "+b.String()))
	return err
}

func (h *lines) and(with func(slog.Handler) slog.Handler) slog.Handler {
	return &lines{h.enabled, h.add, append(h.with[:len(h.with):len(h.with)], with)}
}

func (h *lines) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h.and(func(t slog.Handler) slog.Handler { return t.WithAttrs(attrs) })
}

func (h *lines) WithGroup(name string) slog.Handler {
	return h.and(func(t slog.Handler) slog.Handler { return t.WithGroup(name) })
}

// Tail keeps the last lines logged through its Logger, at most Max bytes of
// them. Its methods may be called at the same time.
type Tail struct {
	Max int

	mu sync.Mutex
	b  []byte
}

// Logger returns a logger that writes to base and to t. The tail has no
// attributes of base, and no records that base drops for their level.
func (t *Tail) Logger(base *slog.Logger) *slog.Logger {
	h := base.Handler()
	return slog.New(slog.NewMultiHandler(h, Lines(h.Enabled, t.add)))
}

func (t *Tail) add(at time.Time, level slog.Level, line string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = at.UTC().AppendFormat(t.b, "2006-01-02T15:04:05.000Z ")
	// A report with other bytes could not be sent.
	t.b = append(t.b, strings.ToValidUTF8(level.String()+" "+line+"\n", "\uFFFD")...)
	if len(t.b) > 2*t.Max { // not on every line
		// With the byte before, which String looks at, and in a new array: a
		// long line may have grown this one.
		t.b = bytes.Clone(t.b[len(t.b)-t.Max-1:])
	}
}

// String returns the last lines, from the start of one unless it alone is
// longer than Max.
func (t *Tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.b) <= t.Max {
		return string(t.b)
	}
	cut := t.b[len(t.b)-t.Max-1:]
	if i := bytes.IndexByte(cut, '\n'); i < len(cut)-1 {
		return string(cut[i+1:])
	}
	return strings.ToValidUTF8(string(cut[1:]), "")
}
