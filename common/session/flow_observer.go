package session

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

// FlowKind identifies a payload or completion event for one TCP stream.
type FlowKind uint8

const (
	flowEOF FlowKind = iota
	FlowSent
	FlowFailed
	FlowFirstReply
	FlowCanceled
	// FlowQueued marks payload accepted by the inbound, possibly before
	// dialing completes. FlowSent still requires a successful flush.
	FlowQueued
)

// FlowEvent intentionally contains no endpoint or payload information.
type FlowEvent struct {
	ID   uint64
	Tag  string
	Kind FlowKind
	At   time.Time
	// FirstDialFailure is set only on a failure after exhausting dial retries.
	FirstDialFailure time.Time
}

// FlowSink must return promptly. Different streams can call it concurrently.
type FlowSink interface{ OnFlow(FlowEvent) }

// FlowObserver allocates stream IDs within one router instance.
type FlowObserver struct {
	sink FlowSink
	next atomic.Uint64
}

func NewFlowObserver(sink FlowSink) *FlowObserver {
	if sink == nil {
		return nil
	}
	return &FlowObserver{sink: sink}
}

// LastID snapshots the last allocated stream ID, or zero if disabled.
func (o *FlowObserver) LastID() uint64 {
	if o == nil {
		return 0
	}
	return o.next.Load()
}

// FlowReservation identifies a routing decision before its outbound is
// chosen. Its zero value disables observation for this dispatch.
type FlowReservation struct {
	observer *FlowObserver
	id       uint64
}

// Reserve allocates an ID even if the route is later discarded.
func (o *FlowObserver) Reserve() FlowReservation {
	if o == nil {
		return FlowReservation{}
	}
	return FlowReservation{observer: o, id: o.next.Add(1)}
}

type flowKey struct{}

// ContextWithFlow binds observation to a single routing decision. A nested
// dispatch must not inherit the caller's stream, even for the same tag.
func ContextWithFlow(ctx context.Context, observer *FlowObserver, tag string) context.Context {
	return observer.Reserve().Bind(ctx, tag)
}

// Bind associates the reserved ID with the actual outbound at dispatch.
func (r FlowReservation) Bind(ctx context.Context, tag string) context.Context {
	if r.observer == nil || ctx.Value(trackedConnectionErrorKey) != nil {
		if ctx.Value(flowKey{}) == nil {
			return ctx
		}
		return context.WithValue(ctx, flowKey{}, (*Flow)(nil))
	}
	return context.WithValue(ctx, flowKey{}, &Flow{
		sink:  r.observer.sink,
		id:    r.id,
		tag:   tag,
		depth: len(OutboundsFromContext(ctx)),
		done:  ctx.Done(),
	})
}

// FlowFromContext ignores intermediate hops added by a dialer proxy.
func FlowFromContext(ctx context.Context, tag string) *Flow {
	f, _ := ctx.Value(flowKey{}).(*Flow)
	if f == nil || f.tag != tag || f.depth != len(OutboundsFromContext(ctx)) {
		return nil
	}
	return f
}

// Flow serializes the request, reply and handler completion callbacks.
// A peer can reply before the goroutine flushing the request resumes.
type Flow struct {
	sink  FlowSink
	id    uint64
	tag   string
	depth int
	done  <-chan struct{}

	mu                              sync.Mutex
	queued, sent, replied, finished bool
	firstDialFailure                time.Time
	ready, aborted                  <-chan struct{}
	stop                            chan struct{}
}

// WatchInput runs once before dialing an observed TCP stream. Wait for a
// reset or cancellation independently of a potentially blocked dial.
func (f *Flow) WatchInput(ctx context.Context) {
	in := InboundFromContext(ctx)
	if f.depth != 1 || in == nil || in.FlowInput == nil {
		return
	}
	f.ready, f.aborted = in.FlowInput.FlowSignals()
	f.stop = make(chan struct{})
	go func() {
		ready := f.ready
		for {
			select {
			case <-ready:
				f.record(FlowQueued)
				ready = nil
			case <-f.done:
				f.record(FlowCanceled)
				return
			case <-f.aborted:
				f.record(FlowCanceled)
				return
			case <-f.stop:
				return
			}
		}
	}()
}

// DialExhausted annotates the handler's final failure without reporting
// individual attempts or a transient error followed by a successful dial.
func (f *Flow) DialExhausted(first time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.firstDialFailure = first
}

func (f *Flow) emit(kind FlowKind) {
	e := FlowEvent{ID: f.id, Tag: f.tag, Kind: kind, At: time.Now()}
	if kind == FlowFailed {
		e.FirstDialFailure = f.firstDialFailure
	}
	f.sink.OnFlow(e)
}

func (f *Flow) record(kind FlowKind) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.finished {
		return
	}
	select {
	case <-f.done:
		kind = FlowCanceled
	case <-f.aborted:
		kind = FlowCanceled
	default:
	}
	// A flush or failure may win the race with the input watcher.
	if !f.queued && !f.sent && kind != FlowCanceled {
		select {
		case <-f.ready:
			f.queued = true
			f.emit(FlowQueued)
		default:
		}
	}
	switch kind {
	case FlowQueued:
		return
	case flowEOF:
		if f.sent {
			kind = FlowFailed
		} else if f.queued {
			kind = FlowCanceled
		}
	case FlowSent:
		if f.sent {
			return
		}
		f.sent = true
		f.emit(FlowSent)
		if !f.replied {
			return
		}
		kind = FlowFirstReply
	case FlowFirstReply:
		f.replied = true
		if !f.sent {
			return
		}
	}
	f.finished = true
	if f.stop != nil {
		close(f.stop)
	}
	if kind == flowEOF || (f.ready != nil && !f.queued && !f.sent) {
		return
	}
	f.emit(kind)
}

// Sent marks the first successful flush containing application data.
func (f *Flow) Sent() { f.record(FlowSent) }

// Finish records a dial failure even if the request has not been flushed.
// A clean stream without payload does not signal a failure.
func (f *Flow) Finish(err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, io.ErrClosedPipe) {
		f.record(FlowCanceled)
		return
	}
	if err == nil || errors.Is(err, io.EOF) {
		f.record(flowEOF)
		return
	}
	f.record(FlowFailed)
}

// PayloadWriter observes data written after the initial header flush.
func (f *Flow) PayloadWriter(w buf.Writer) buf.Writer { return &payloadWriter{Writer: w, flow: f} }

type payloadWriter struct {
	buf.Writer
	flow *Flow
}

func (w *payloadWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	payload := w.flow != nil && !mb.IsEmpty()
	err := w.Writer.WriteMultiBuffer(mb)
	if payload && err == nil {
		w.flow.Sent()
		w.flow = nil
	}
	return err
}

// ReplyReader runs after protocol decoding, leaving the link writer visible
// to splice, statistics and half-close handling.
func (f *Flow) ReplyReader(r buf.Reader) buf.Reader { return &replyReader{Reader: r, flow: f} }

type replyReader struct {
	buf.Reader
	flow *Flow
}

// PendingFlowReply keeps Vision on this reader until it sees payload.
func (r *replyReader) PendingFlowReply() bool { return r.flow != nil }

func (r *replyReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.Reader.ReadMultiBuffer()
	if r.flow != nil && !mb.IsEmpty() {
		r.flow.record(FlowFirstReply)
		r.flow = nil
	}
	return mb, err
}
