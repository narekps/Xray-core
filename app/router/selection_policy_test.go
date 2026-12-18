package router_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/app/proxyman"
	_ "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/extension"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
	routing_session "github.com/xtls/xray-core/features/routing/session"
	"github.com/xtls/xray-core/proxy/blackhole"
	"github.com/xtls/xray-core/testing/mocks"
	"github.com/xtls/xray-core/transport"
	_ "github.com/xtls/xray-core/transport/internet/tagged/taggedimpl"
)

// core.New initializes the process-wide dialer.
func TestVerifiedSelection(t *testing.T) {
	config := &router.Config{
		BalancingRule: []*router.BalancingRule{
			{Tag: "pool", OutboundSelector: []string{"A", "B", "C"}, Strategy: "leastLoad", FallbackTag: "fallback",
				StrategySettings: serial.ToTypedMessage(&router.StrategyLeastLoadConfig{
					Expected: 1, MaxRTT: int64(time.Second), Tolerance: 0.25,
					Costs: []*router.StrategyWeight{{Match: "B", Value: 9}},
				})},
			{Tag: "other", OutboundSelector: []string{"outside"}},
		},
		Rule: []*router.RoutingRule{{Networks: []net.Network{net.Network_TCP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}}},
	}
	cfg := &core.Config{App: []*serial.TypedMessage{
		serial.ToTypedMessage(&proxyman.OutboundConfig{}),
		serial.ToTypedMessage(&dispatcher.Config{}),
		serial.ToTypedMessage(&burst.Config{PingConfig: &burst.HealthPingConfig{Destination: "http://example.invalid/"}}),
		serial.ToTypedMessage(config),
	}}
	for _, tag := range []string{"A", "B", "C", "outside"} {
		cfg.Outbound = append(cfg.Outbound, &core.OutboundHandlerConfig{Tag: tag, ProxySettings: serial.ToTypedMessage(&blackhole.Config{})})
	}
	instance, err := core.New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { instance.Close() })
	require.NoError(t, instance.Start())
	r := instance.GetFeature(routing.RouterType()).(*router.Router)
	o := instance.GetFeature(extension.ObservatoryType()).(*burst.Observer)
	pick := func() string {
		ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{{Target: net.TCPDestination(net.LocalHostIP, 80)}})
		route, err := r.PickRoute(routing_session.AsRoutingContext(ctx))
		if err != nil {
			t.Error(err)
			return ""
		}
		return route.GetOutboundTag()
	}

	require.Empty(t, r.RankedTags("pool"))
	require.Equal(t, "fallback", pick())
	now := time.Now()
	o.RecordMeasurement("C", 20*time.Millisecond, now.Add(-time.Minute))
	o.RecordMeasurement("B", 10*time.Millisecond, now)
	o.RecordMeasurement("A", time.Second, now)
	o.RecordMeasurement("outside", time.Millisecond, now)
	require.Equal(t, []string{"C", "B"}, r.RankedTags("pool"))
	native := pick()
	require.Equal(t, "C", native)
	require.NoError(t, r.SetSelectionPolicy("pool", func(tag string) string {
		require.Equal(t, native, tag)
		return "B"
	}))
	require.Equal(t, "B", pick())
	require.Equal(t, []string{"C", "B"}, r.RankedTags("pool"))
	require.NoError(t, r.SetSelectionPolicy("pool", nil))
	require.Equal(t, native, pick())

	require.Empty(t, r.RankedTags("missing"))
	require.Empty(t, r.RankedTags("other"))
	require.Error(t, r.SetSelectionPolicy("missing", nil))
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string { return "outside" }))
	require.Equal(t, native, pick())
	require.NoError(t, r.SetOverrideTarget("pool", "A"))
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string {
		t.Error("policy called despite manual override")
		return "B"
	}))
	require.Equal(t, "A", pick())
	require.NoError(t, r.SetOverrideTarget("pool", ""))

	started, resume := make(chan struct{}), make(chan struct{})
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string {
		close(started)
		<-resume
		return "B"
	}))
	var wg sync.WaitGroup
	var pending string
	wg.Go(func() { pending = pick() })
	<-started
	require.NoError(t, r.SetSelectionPolicy("pool", nil))
	close(resume)
	wg.Wait()
	require.Equal(t, native, pending)
	require.Equal(t, native, pick())

	// One failure out of two exceeds the tolerance, without removing B.
	o.Check([]string{"B"})
	require.Equal(t, []string{"C"}, r.RankedTags("pool"))
	require.Equal(t, now, o.LastSuccess("B"))
	manager := instance.GetFeature(outbound.ManagerType()).(outbound.Manager)
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string {
		require.NoError(t, manager.RemoveHandler(t.Context(), "B"))
		return "B"
	}))
	require.Equal(t, native, pick())
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string { return "B" }))
	require.Equal(t, native, pick())
	require.NoError(t, manager.RemoveHandler(t.Context(), "C"))
	require.Empty(t, r.RankedTags("pool"))
	allowed := r.AllowedTags("pool")
	require.Equal(t, []string{"A"}, allowed)
	allowed[0] = "outside"
	require.Equal(t, []string{"A"}, r.AllowedTags("pool"))
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string { return "A" }))
	require.Equal(t, "A", pick())
	require.NoError(t, r.SetSelectionPolicy("pool", nil))
	require.Equal(t, "fallback", pick())
}

type flowEvents chan session.FlowEvent

func (events flowEvents) OnFlow(e session.FlowEvent) { events <- e }

type failingFlowHandler struct{ outbound.Handler }

func (failingFlowHandler) Tag() string { return "path" }

func (h failingFlowHandler) Dispatch(ctx context.Context, _ *transport.Link) {
	if flow := session.FlowFromContext(ctx, h.Tag()); flow != nil {
		flow.Finish(io.ErrUnexpectedEOF)
	}
}

func TestFlowSelectionPolicy(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	selector := mocks.NewOutboundHandlerSelector(ctrl)
	selector.EXPECT().Select([]string{"path"}).Return([]string{"path", "path-2"}).AnyTimes()
	r := new(router.Router)
	cfg := &router.Config{
		BalancingRule: []*router.BalancingRule{{Tag: "pool", OutboundSelector: []string{"path"}}},
		Rule:          []*router.RoutingRule{{Networks: []net.Network{net.Network_TCP, net.Network_UDP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}}},
	}
	require.NoError(t, r.Init(t.Context(), cfg, nil, &mockOutboundManager{HandlerSelector: selector}, nil))
	t.Cleanup(func() { r.Close() })
	events := make(flowEvents, 4)
	require.NoError(t, r.SetFlowSink("pool", events))
	require.NoError(t, r.Start())
	require.Error(t, r.SetFlowSelectionPolicy("missing", nil))
	var observed, unobserved int
	require.NoError(t, r.SetFlowSelectionPolicy("pool", func(_ string, flows *session.FlowObserver) (string, session.FlowReservation) {
		if flows == nil {
			unobserved++
		} else {
			observed++
			require.Equal(t, uint64(0), flows.LastID(), "an undecided route must not own an ID")
		}
		return "path-2", flows.Reserve()
	}))
	pick := func(dest net.Destination, expected string) *session.Flow {
		t.Helper()
		route, err := r.PickRoute(&routing_session.Context{Outbound: &session.Outbound{Target: dest}})
		require.NoError(t, err)
		require.Equal(t, expected, route.GetOutboundTag())
		ctx := route.(*router.Route).FlowReservation().Bind(t.Context(), expected)
		return session.FlowFromContext(ctx, expected)
	}
	require.Nil(t, pick(net.UDPDestination(net.LocalHostIP, 53), "path-2"))
	require.Zero(t, r.FlowWatermark())
	tcp := net.TCPDestination(net.LocalHostIP, 80)
	old := pick(tcp, "path-2")
	require.NotNil(t, old)
	cutoff := r.FlowWatermark()
	require.Equal(t, uint64(1), cutoff)
	require.NoError(t, r.SetOverrideTarget("pool", "path"))
	manual := pick(tcp, "path")
	require.Nil(t, manual)
	require.Equal(t, 1, observed)
	require.Equal(t, 1, unobserved)
	require.Equal(t, uint64(2), r.FlowWatermark())
	require.NoError(t, r.SetOverrideTarget("pool", ""))
	require.NoError(t, r.SetFlowSelectionPolicy("pool", nil))
	require.NoError(t, r.SetSelectionPolicy("pool", func(string) string { return "path" }))
	fresh := pick(tcp, "path")
	require.NotNil(t, fresh)
	fresh.Finish(io.ErrUnexpectedEOF)
	old.Finish(io.ErrUnexpectedEOF)
	require.Len(t, events, 2)
	require.Equal(t, cutoff+2, (<-events).ID)
	require.Equal(t, cutoff, (<-events).ID)
}

func TestFlowSelectionDispatch(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"native", "manual", "override", "same tag override", "override during validation", "removed", "empty selector", "selector error", "detached", "declined", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			r := new(router.Router)
			selector := mocks.NewOutboundHandlerSelector(ctrl)
			if mode != "selector error" {
				selector.EXPECT().Select([]string{"path"}).Return([]string{"path"})
			}
			switch mode {
			case "removed":
				selector.EXPECT().Select([]string{"path"}).Return([]string{"path", "other"})
			case "empty selector":
				selector.EXPECT().Select([]string{"path"}).Return(nil)
			case "override during validation":
				selector.EXPECT().Select([]string{"path"}).DoAndReturn(func([]string) []string {
					require.NoError(t, r.SetOverrideTarget("pool", "path"))
					return []string{"path", "path-2"}
				})
			}
			manager := mocks.NewOutboundManager(ctrl)
			manager.EXPECT().GetHandler("path").Return(failingFlowHandler{})
			cfg := &router.Config{
				BalancingRule: []*router.BalancingRule{{Tag: "pool", OutboundSelector: []string{"path"}}},
				Rule:          []*router.RoutingRule{{Networks: []net.Network{net.Network_TCP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}}},
			}
			var handlers outbound.Manager = &mockOutboundManager{Manager: manager, HandlerSelector: selector}
			ctx := t.Context()
			if mode == "selector error" {
				// A manager without HandlerSelector forces the configured fallback.
				handlers = manager
				cfg.BalancingRule[0].FallbackTag = "path"
				ctx = context.WithValue(ctx, core.XrayKey(1), new(core.Instance))
			}
			require.NoError(t, r.Init(ctx, cfg, nil, handlers, nil))
			t.Cleanup(func() { r.Close() })
			events := make(flowEvents, 2)
			require.NoError(t, r.SetFlowSink("pool", events))
			require.NoError(t, r.SetFlowSelectionPolicy("pool", func(native string, flows *session.FlowObserver) (string, session.FlowReservation) {
				flow := flows.Reserve()
				switch mode {
				case "native":
					return native, flow
				case "override", "same tag override":
					require.NoError(t, r.SetOverrideTarget("pool", "path"))
					if mode == "same tag override" {
						return native, flow
					}
				case "detached":
					require.NoError(t, r.SetFlowSelectionPolicy("pool", nil))
					return native, flow
				case "declined":
					return "", flow
				case "manual", "legacy", "selector error":
					t.Fatal("unexpected policy invocation")
				}
				return "path-2", flow
			}))
			if mode == "manual" || mode == "legacy" {
				require.NoError(t, r.SetOverrideTarget("pool", "path"))
			}
			if mode == "legacy" {
				require.NoError(t, r.SetSelectionPolicy("pool", func(s string) string { return s }))
			}
			require.NoError(t, r.Start())
			d := new(dispatcher.DefaultDispatcher)
			require.NoError(t, d.Init(nil, manager, r, nil, nil))
			require.NoError(t, d.DispatchLink(t.Context(), net.TCPDestination(net.LocalHostIP, 80), &transport.Link{}))
			require.Equal(t, uint64(1), r.FlowWatermark())
			if mode == "native" || mode == "legacy" {
				require.Len(t, events, 1)
				require.Equal(t, "path", (<-events).Tag)
			} else {
				require.Empty(t, events, "the dispatcher observed an unconfirmed or manual path")
			}
		})
	}
}

func TestFlowWatermark(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	selector := mocks.NewOutboundHandlerSelector(ctrl)
	selector.EXPECT().Select([]string{"path"}).Return([]string{"path"}).AnyTimes()
	manager := mocks.NewOutboundManager(ctrl)
	manager.EXPECT().GetHandler("path").Return(failingFlowHandler{}).Times(2)
	cfg := &router.Config{
		BalancingRule: []*router.BalancingRule{{Tag: "pool", OutboundSelector: []string{"path"}}},
		Rule:          []*router.RoutingRule{{Networks: []net.Network{net.Network_TCP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}}},
	}
	r := new(router.Router)
	require.NoError(t, r.Init(t.Context(), cfg, nil, &mockOutboundManager{Manager: manager, HandlerSelector: selector}, nil))
	t.Cleanup(func() { r.Close() })
	require.Zero(t, r.FlowWatermark())
	events := make(flowEvents, 4)
	require.NoError(t, r.SetFlowSink("pool", events))
	require.NoError(t, r.Start())
	require.Zero(t, r.FlowWatermark())

	// Suspend the old selection during the generation change. The next
	// dispatch fails before the old one reaches the same outbound.
	started, resume := make(chan struct{}), make(chan struct{})
	require.NoError(t, r.SetSelectionPolicy("pool", func(native string) string {
		close(started)
		<-resume
		return native
	}))
	d := new(dispatcher.DefaultDispatcher)
	require.NoError(t, d.Init(nil, manager, r, nil, nil))
	target := net.TCPDestination(net.LocalHostIP, 80)
	dispatch := func() error {
		return d.DispatchLink(t.Context(), target, &transport.Link{})
	}
	done := make(chan error, 1)
	go func() { done <- dispatch() }()
	<-started
	cutoff := r.FlowWatermark()
	require.Empty(t, events)
	require.NoError(t, r.SetSelectionPolicy("pool", nil))
	require.NoError(t, dispatch())
	close(resume)
	require.NoError(t, <-done)
	require.Len(t, events, 2)
	fresh, late := <-events, <-events
	require.Equal(t, session.FlowFailed, fresh.Kind)
	require.Equal(t, session.FlowFailed, late.Kind)
	require.Equal(t, "path", fresh.Tag)
	require.Equal(t, fresh.Tag, late.Tag)
	require.Equal(t, uint64(1), cutoff)
	require.Equal(t, late.ID, cutoff)
	require.Equal(t, cutoff+1, fresh.ID)
	require.Equal(t, fresh.ID, r.FlowWatermark())

	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			before := r.FlowWatermark()
			_, err := r.PickRoute(&routing_session.Context{Outbound: &session.Outbound{Target: target}})
			if err != nil || r.FlowWatermark() <= before {
				t.Errorf("selection failed to advance watermark: %v", err)
			}
		})
	}
	wg.Wait()
	require.Equal(t, fresh.ID+32, r.FlowWatermark())
	require.Empty(t, events)
}
