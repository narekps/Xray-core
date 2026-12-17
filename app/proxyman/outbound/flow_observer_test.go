package outbound_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/encoding"
	vout "github.com/xtls/xray-core/proxy/vless/outbound"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
	_ "github.com/xtls/xray-core/transport/internet/tcp"
	"github.com/xtls/xray-core/transport/pipe"
)

type flowLog struct {
	mu     sync.Mutex
	events []session.FlowEvent
}

func (l *flowLog) OnFlow(event session.FlowEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *flowLog) check(t *testing.T, want ...session.FlowKind) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	require.Len(t, l.events, len(want))
	for i, e := range l.events {
		require.Equal(t, want[i], e.Kind)
		require.NotZero(t, e.ID)
		require.Equal(t, l.events[0].ID, e.ID)
		require.Equal(t, "path", e.Tag)
		require.False(t, e.At.IsZero())
		require.False(t, e.At.Before(l.events[0].At))
	}
}

func flowDispatcher(t *testing.T, port int, sink session.FlowSink) routing.Dispatcher {
	t.Helper()
	config := &router.Config{
		BalancingRule: []*router.BalancingRule{
			{Tag: "pool", OutboundSelector: []string{"path"}},
			{Tag: "other", OutboundSelector: []string{"path"}},
		},
		Rule: []*router.RoutingRule{
			{InboundTag: []string{"fixed"}, TargetTag: &router.RoutingRule_Tag{Tag: "path"}},
			{InboundTag: []string{"other"}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "other"}},
			{Networks: []xnet.Network{xnet.Network_TCP, xnet.Network_UDP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}},
		},
	}
	server := &protocol.ServerEndpoint{
		Address: xnet.NewIPOrDomain(xnet.LocalHostIP), Port: uint32(port),
		User: &protocol.User{Account: serial.ToTypedMessage(&vless.Account{Id: "00000000-0000-4000-8000-000000000001"})},
	}
	instance, err := core.New(&core.Config{
		App:      []*serial.TypedMessage{serial.ToTypedMessage(&proxyman.OutboundConfig{}), serial.ToTypedMessage(&dispatcher.Config{}), serial.ToTypedMessage(config)},
		Outbound: []*core.OutboundHandlerConfig{{Tag: "path", ProxySettings: serial.ToTypedMessage(&vout.Config{Vnext: server})}},
	})
	require.NoError(t, err)
	t.Cleanup(func() { instance.Close() })
	r := instance.GetFeature(routing.RouterType()).(*router.Router)
	if sink != nil {
		require.NoError(t, r.SetFlowSink("pool", sink))
	}
	require.NoError(t, instance.Start())
	return instance.GetFeature(routing.DispatcherType()).(routing.Dispatcher)
}

// Use the real dispatcher, handler and VLESS payload path with a loopback peer.
// core.New initializes the system dialer, so these cases must run serially.
func TestAutoFlowEvents(t *testing.T) {
	for _, tc := range []struct {
		name, inbound          string
		forced, off, late, mux bool
		want                   []session.FlowKind
	}{
		{name: "payload and half-close", want: []session.FlowKind{session.FlowSent, session.FlowFirstReply}},
		{name: "payload after initial timeout", late: true, want: []session.FlowKind{session.FlowSent, session.FlowFirstReply}},
		{name: "probe", forced: true},
		{name: "mux aggregate", mux: true},
		{name: "same tag fixed rule", inbound: "fixed"},
		{name: "same tag other balancer", inbound: "other"},
		{name: "no observer", off: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer ln.Close()
			deadline := time.Now().Add(5 * time.Second)
			require.NoError(t, ln.SetDeadline(deadline))
			log := new(flowLog)
			var sink session.FlowSink = log
			if tc.off {
				sink = nil
			}
			d := flowDispatcher(t, ln.Addr().(*net.TCPAddr).Port, sink)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			ctx = session.ContextWithInbound(ctx, &session.Inbound{Tag: tc.inbound})
			if tc.forced {
				ctx = session.SetForcedOutboundTagToContext(ctx, "path")
			}
			reader, up := pipe.New()
			down, writer := pipe.New()
			defer common.Interrupt(reader)
			send := func() {
				require.NoError(t, up.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("ab"))}))
				require.NoError(t, up.Close())
			}
			if !tc.late {
				send()
			}
			target := xnet.TCPDestination(xnet.LocalHostIP, 80)
			if tc.mux {
				target = xnet.TCPDestination(xnet.DomainAddress("v1.mux.cool"), 9527)
			}
			done := make(chan error, 1)
			go func() {
				done <- d.DispatchLink(ctx, target, &transport.Link{Reader: reader, Writer: writer})
			}()
			peer, err := ln.AcceptTCP()
			require.NoError(t, err)
			defer peer.Close()
			require.NoError(t, peer.SetDeadline(deadline))
			// VLESS v0, UUID, empty addons, TCP, port and IPv4.
			header := make([]byte, 1+16+1+1+2+1+4)
			if tc.mux {
				header = header[:1+16+1+1]
			} // No target field in the aggregate header.
			_, err = io.ReadFull(peer, header)
			require.NoError(t, err)
			if tc.late {
				log.check(t)
				send()
			}
			var payload [2]byte
			_, err = io.ReadFull(peer, payload[:])
			require.NoError(t, err)
			require.Equal(t, "ab", string(payload[:]))
			_, err = peer.Write([]byte{0, 0, 'c', 'd'})
			require.NoError(t, err)
			require.NoError(t, peer.CloseWrite())
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			data, err := io.ReadAll(&buf.BufferedReader{Reader: down})
			require.NoError(t, err)
			require.Equal(t, "cd", string(data))
			log.check(t, tc.want...)
		})
	}
}

type scriptedReply struct {
	chunks []buf.MultiBuffer
}

func (r *scriptedReply) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if len(r.chunks) == 0 {
		return nil, io.EOF
	}
	chunk := r.chunks[0]
	r.chunks = r.chunks[1:]
	return chunk, nil
}

func TestFlowLifecycle(t *testing.T) {
	t.Parallel()
	makeFlow := func(ctx context.Context, log *flowLog) *session.Flow {
		return session.FlowFromContext(session.ContextWithFlow(ctx, session.NewFlowObserver(log), "path"), "path")
	}
	t.Run("empty buffers, reply before flush returns", func(t *testing.T) {
		log := new(flowLog)
		f := makeFlow(t.Context(), log)
		w := f.PayloadWriter(buf.Discard)
		require.NoError(t, w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(nil)}))
		r := f.ReplyReader(&scriptedReply{chunks: []buf.MultiBuffer{
			{buf.FromBytes(nil)}, {buf.FromBytes([]byte("one"))}, {buf.FromBytes([]byte("two"))},
		}})
		_, err := r.ReadMultiBuffer()
		require.NoError(t, err)
		log.check(t)
		require.NoError(t, buf.Copy(r, buf.Discard))
		log.check(t)
		require.NoError(t, w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("sent"))}))
		f.Sent()
		f.Finish(io.ErrUnexpectedEOF)
		log.check(t, session.FlowSent, session.FlowFirstReply)
	})
	t.Run("empty reply and late reply after failure", func(t *testing.T) {
		log := new(flowLog)
		f := makeFlow(t.Context(), log)
		f.Sent()
		r := f.ReplyReader(&scriptedReply{chunks: []buf.MultiBuffer{{buf.FromBytes(nil)}, {buf.FromBytes([]byte("late"))}}})
		_, err := r.ReadMultiBuffer()
		require.NoError(t, err)
		log.check(t, session.FlowSent)
		f.Finish(io.ErrUnexpectedEOF)
		f.Finish(io.ErrUnexpectedEOF)
		require.NoError(t, buf.Copy(r, buf.Discard))
		log.check(t, session.FlowSent, session.FlowFailed)
	})
	t.Run("cancellation wins over late reply", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		log := new(flowLog)
		f := makeFlow(ctx, log)
		f.Sent()
		cancel()
		require.NoError(t, buf.Copy(f.ReplyReader(&scriptedReply{chunks: []buf.MultiBuffer{{buf.FromBytes([]byte("late"))}}}), buf.Discard))
		f.Finish(io.ErrUnexpectedEOF)
		log.check(t, session.FlowSent, session.FlowCanceled)
	})
	t.Run("two concurrent flows on same tag", func(t *testing.T) {
		log := new(flowLog)
		observer := session.NewFlowObserver(log)
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				f := session.FlowFromContext(session.ContextWithFlow(t.Context(), observer, "path"), "path")
				f.Sent()
				f.Finish(nil)
			})
		}
		wg.Wait()
		byID := make(map[uint64][]session.FlowKind)
		for _, e := range log.events {
			byID[e.ID] = append(byID[e.ID], e.Kind)
		}
		require.Len(t, byID, 2)
		for _, kinds := range byID {
			require.Equal(t, []session.FlowKind{session.FlowSent, session.FlowFailed}, kinds)
		}
	})
	t.Run("Vision padding before payload", func(t *testing.T) {
		log := new(flowLog)
		f := makeFlow(t.Context(), log)
		f.Sent()
		id := make([]byte, 16)
		state := proxy.NewTrafficState(id)
		seed := []uint32{1, 1, 2, 1}
		raw := &scriptedReply{chunks: []buf.MultiBuffer{
			{proxy.XtlsPadding(nil, 0, &id, true, t.Context(), seed)},
			{proxy.XtlsPadding(buf.FromBytes([]byte("reply")), 1, nil, false, t.Context(), seed)},
		}}
		vision := proxy.NewVisionReader(raw, state, false, t.Context(), nil, nil, nil, nil)
		reader := f.ReplyReader(vision)
		mb, err := reader.ReadMultiBuffer()
		require.NoError(t, err)
		require.True(t, mb.IsEmpty())
		log.check(t, session.FlowSent)
		require.NoError(t, encoding.XtlsRead(reader, buf.Discard, new(signal.ActivityTimer), nil, state, false, t.Context()))
		log.check(t, session.FlowSent, session.FlowFirstReply)
	})
	t.Run("failed write and client interrupt", func(t *testing.T) {
		log := new(flowLog)
		f := makeFlow(t.Context(), log)
		r, w := pipe.New()
		r.Interrupt()
		err := f.PayloadWriter(w).WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("request"))})
		require.ErrorIs(t, err, io.ErrClosedPipe)
		f.Finish(err)
		log.check(t, session.FlowCanceled)
	})
	t.Run("nested dispatch", func(t *testing.T) {
		ctx := session.ContextWithFlow(t.Context(), session.NewFlowObserver(new(flowLog)), "path")
		require.Nil(t, session.FlowFromContext(ctx, "other"))
		require.Nil(t, session.FlowFromContext(session.ContextWithOutbounds(ctx, []*session.Outbound{{}}), "path"))
		require.Nil(t, session.FlowFromContext(session.ContextWithFlow(ctx, nil, "path"), "path"))
	})
}

func TestAutoFlowDialFailure(t *testing.T) {
	// A TCP connection to port zero cannot succeed. The retry loop must
	// produce only one terminal event and no synthetic sent event.
	for _, network := range []xnet.Network{xnet.Network_TCP, xnet.Network_UDP} {
		t.Run(network.String(), func(t *testing.T) {
			log := new(flowLog)
			d := flowDispatcher(t, 0, log)
			start := time.Now()
			link, err := d.Dispatch(t.Context(), xnet.Destination{Network: network, Address: xnet.LocalHostIP, Port: 80})
			require.NoError(t, err)
			_, err = link.Reader.ReadMultiBuffer()
			require.Error(t, err)
			require.Eventually(t, func() bool {
				return link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("closed"))}) != nil
			}, time.Second, time.Millisecond)
			if network == xnet.Network_TCP {
				log.check(t, session.FlowFailed)
				e := log.events[0]
				require.False(t, e.FirstDialFailure.Before(start))
				require.GreaterOrEqual(t, e.At.Sub(e.FirstDialFailure), 1900*time.Millisecond)
			} else {
				log.check(t)
			}
		})
	}
}

func TestFlowVisionDirect(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input, buffered, raw string
		terminal                   session.FlowKind
	}{
		{"empty direct then raw", "", "", "first", session.FlowFirstReply},
		{"empty direct then EOF", "", "", "", session.FlowFailed},
		{"buffered input then raw", "input", "buffered", "first", session.FlowFirstReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client, peer := net.Pipe()
			defer client.Close()
			require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
			var tail string
			if tc.raw != "" {
				tail = "second"
			}
			sent := make(chan error, 1)
			go func() {
				defer peer.Close()
				for _, part := range []string{tc.raw, tail} {
					if part != "" {
						if _, err := io.WriteString(peer, part); err != nil {
							sent <- err
							return
						}
					}
				}
				sent <- nil
			}()
			log := new(flowLog)
			ctx := session.ContextWithFlow(t.Context(), session.NewFlowObserver(log), "path")
			f := session.FlowFromContext(ctx, "path")
			f.Sent()
			id := make([]byte, 16)
			state := proxy.NewTrafficState(id)
			direct := proxy.XtlsPadding(nil, proxy.CommandPaddingDirect, &id, true, ctx, []uint32{1, 1, 2, 1})
			input := bytes.NewReader([]byte(tc.input))
			buffered := bytes.NewBufferString(tc.buffered)
			counter := new(stats.Counter)
			conn := &stat.CounterConnection{Connection: client, ReadCounter: counter}
			vision := proxy.NewVisionReader(&scriptedReply{chunks: []buf.MultiBuffer{{direct}}}, state, false, ctx, conn, input, &buffered, nil)
			var out bytes.Buffer
			writer := &dispatcher.SizeStatWriter{Counter: new(stats.Counter), Writer: buf.NewWriter(&out)}
			err := encoding.XtlsRead(f.ReplyReader(vision), writer, new(signal.ActivityTimer), conn, state, false, ctx)
			require.NoError(t, err)
			require.NoError(t, <-sent)
			f.Finish(err)
			require.True(t, state.Outbound.DownlinkReaderDirectCopy)
			require.Equal(t, tc.input+tc.buffered+tc.raw+tail, out.String())
			require.Equal(t, int64(len(tc.raw+tail)), counter.Value())
			require.Equal(t, int64(out.Len()), writer.Counter.Value())
			log.check(t, session.FlowSent, tc.terminal)
		})
	}
}
