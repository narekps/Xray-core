package tun

import (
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
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy/vless"
	vout "github.com/xtls/xray-core/proxy/vless/outbound"
	"github.com/xtls/xray-core/transport/internet"
	_ "github.com/xtls/xray-core/transport/internet/tcp"
)

type stalledDial struct {
	internet.DefaultSystemDialer
	started, release chan struct{}
	conn             net.Conn
	failures         int
	attempts         []time.Time
	firstFailedAt    time.Time
}

func (d *stalledDial) Dial(context.Context, xnet.Address, xnet.Destination, *internet.SocketConfig) (net.Conn, error) {
	d.attempts = append(d.attempts, time.Now())
	if len(d.attempts) == 1 {
		close(d.started)
		<-d.release
		d.firstFailedAt = time.Now()
	}
	if len(d.attempts) <= d.failures {
		return nil, io.ErrUnexpectedEOF
	}
	return d.conn, nil
}

type tunFlowEvents chan session.FlowEvent

func (l tunFlowEvents) OnFlow(e session.FlowEvent) { l <- e }

func (l tunFlowEvents) next(t *testing.T, kind session.FlowKind) session.FlowEvent {
	t.Helper()
	select {
	case event := <-l:
		require.Equal(t, kind, event.Kind)
		require.Equal(t, "path", event.Tag)
		require.NotZero(t, event.ID)
		if kind != session.FlowFailed {
			require.Zero(t, event.FirstDialFailure)
		}
		return event
	case <-time.After(time.Second):
		t.Fatalf("missing flow event %v", kind)
		return session.FlowEvent{}
	}
}

func TestTunFlowSignalsAfterRead(t *testing.T) {
	t.Parallel()
	p, l := newPeer(t, "192.0.2.1:1234", "192.0.2.2:443")
	incoming := make(chan accepted, 1)
	newTestStack(t, l, accept(incoming))
	p.connect(nil)
	c := take(t, incoming).conn.(*tcpConn)
	defer c.Close()
	p.send(p.seq, tcpAck|tcpFin, nil, []byte("ab"))
	// A sniffer may have read the request before the router selected a tag.
	b, err := io.ReadAll(c)
	require.NoError(t, err)
	require.Equal(t, "ab", string(b))
	ready, canceled := c.FlowSignals()
	select {
	case <-ready:
	default:
		t.Fatal("missed accepted payload")
	}
	select {
	case <-canceled:
		t.Fatal("half-close canceled the response")
	default:
	}
}

// This exercises the TCP queue, dispatcher and VLESS with only the system
// dial blocked. The process-wide dialer prevents running these in parallel.
func TestTunFlowQueued(t *testing.T) {
	for _, tc := range []string{"early payload", "delayed payload", "reset", "cancel", "idle", "off", "recovered", "exhausted"} {
		t.Run(tc, func(t *testing.T) {
			cfg := &router.Config{
				BalancingRule: []*router.BalancingRule{{Tag: "pool", OutboundSelector: []string{"path"}}},
				Rule:          []*router.RoutingRule{{Networks: []xnet.Network{xnet.Network_TCP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}}},
			}
			endpoint := &protocol.ServerEndpoint{
				Address: xnet.NewIPOrDomain(xnet.LocalHostIP), Port: 443,
				User: &protocol.User{Account: serial.ToTypedMessage(&vless.Account{Id: "00000000-0000-4000-8000-000000000001"})},
			}
			instance, err := core.New(&core.Config{
				App:      []*serial.TypedMessage{serial.ToTypedMessage(&proxyman.OutboundConfig{}), serial.ToTypedMessage(&dispatcher.Config{}), serial.ToTypedMessage(cfg)},
				Outbound: []*core.OutboundHandlerConfig{{Tag: "path", ProxySettings: serial.ToTypedMessage(&vout.Config{Vnext: endpoint})}},
			})
			require.NoError(t, err)
			defer instance.Close()
			events := make(tunFlowEvents, 8)
			if tc != "off" {
				r := instance.GetFeature(routing.RouterType()).(*router.Router)
				require.NoError(t, r.SetFlowSink("pool", events))
			}
			require.NoError(t, instance.Start())
			client, server := net.Pipe()
			require.NoError(t, server.SetDeadline(time.Now().Add(5*time.Second)))
			dial := &stalledDial{started: make(chan struct{}), release: make(chan struct{}), conn: client}
			switch tc {
			case "recovered":
				dial.failures = 1
			case "idle", "exhausted":
				dial.failures = 5
			}
			internet.UseAlternativeSystemDialer(dial)
			defer internet.UseAlternativeSystemDialer(nil)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			h := &Handler{ctx: ctx, config: &Config{}, dispatcher: instance.GetFeature(routing.DispatcherType()).(routing.Dispatcher)}
			p, l := newPeer(t, "192.0.2.1:1234", "192.0.2.2:443")
			incoming := make(chan accepted, 1)
			newTestStack(t, l, accept(incoming))
			p.connect(nil)
			a := take(t, incoming)
			c := a.conn.(*tcpConn)
			send := func() {
				if tc == "reset" || tc == "cancel" || tc == "exhausted" {
					p.send(p.seq, tcpAck, nil, []byte("ab"))
					p.seq += 2
				} else {
					p.send(p.seq, tcpAck|tcpFin, nil, []byte("ab"))
					p.seq += 3
				}
				require.Equal(t, p.seq, p.receive().ack)
			}
			if tc == "early payload" {
				send()
			}
			finished := make(chan struct{})
			go func() { defer close(finished); h.HandleConnection(c, a.dest) }()
			resume := sync.OnceFunc(func() { close(dial.release) })
			defer func() {
				cancel()
				client.Close()
				server.Close()
				c.Close()
				resume()
				select {
				case <-finished:
				case <-time.After(5 * time.Second):
					t.Error("handler did not stop")
				}
			}()
			select {
			case <-dial.started:
			case <-time.After(2 * time.Second):
				t.Fatal("dial never started")
			}
			if tc != "early payload" {
				require.Empty(t, events, "handshake alone")
				if tc != "idle" {
					p.send(p.seq+1, tcpAck, nil, []byte("b"))
					require.Equal(t, p.seq, p.receive().ack)
					require.Empty(t, events, "out of order segment")
					send()
				}
			}
			var id uint64
			if tc != "idle" && tc != "off" {
				id = events.next(t, session.FlowQueued).ID
				c.mu.Lock()
				queued := c.rcvLen
				c.mu.Unlock()
				require.EqualValues(t, 2, queued, "observing must not read")
			}
			switch tc {
			case "reset", "cancel":
				if tc == "reset" {
					p.send(p.seq, tcpRst, nil, nil)
				} else {
					cancel()
				}
				require.Equal(t, id, events.next(t, session.FlowCanceled).ID)
				server.Close()
			case "idle":
				// FIN without data must stay silent, even if all attempts fail.
				p.send(p.seq, tcpAck|tcpFin, nil, nil)
				require.Equal(t, p.seq+1, p.receive().ack)
			case "exhausted":
				// No failure is final while a retry can still succeed.
				require.Empty(t, events)
			default:
				resume()
				request := make([]byte, 26+2) // VLESS header, IPv4 and two payload bytes
				_, err := io.ReadFull(server, request)
				require.NoError(t, err)
				require.Equal(t, "ab", string(request[26:]))
				if tc != "off" {
					require.Equal(t, id, events.next(t, session.FlowSent).ID)
				}
				if tc == "recovered" {
					// The dial eventually succeeded. A missing reply is a new failure.
					server.Close()
					e := events.next(t, session.FlowFailed)
					require.Equal(t, id, e.ID)
					require.Zero(t, e.FirstDialFailure)
				} else {
					_, err = server.Write([]byte{0, 0, 'r'})
					require.NoError(t, err)
					server.Close()
					if tc != "off" {
						require.Equal(t, id, events.next(t, session.FlowFirstReply).ID)
					}
				}
			}
			resume()
			select {
			case <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("handler still blocked")
			}
			require.Len(t, dial.attempts, min(5, dial.failures+1))
			if tc == "off" {
				c.mu.Lock()
				subscribed := c.flowQueued != nil
				c.mu.Unlock()
				require.False(t, subscribed)
			}
			if tc == "exhausted" {
				e := events.next(t, session.FlowFailed)
				require.Equal(t, id, e.ID)
				require.False(t, e.FirstDialFailure.Before(dial.firstFailedAt))
				require.False(t, e.FirstDialFailure.After(dial.attempts[1]))
				require.False(t, e.At.Before(dial.attempts[4]))
			}
			require.Empty(t, events)
		})
	}
}
