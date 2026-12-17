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
