package outbound

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

type flowEvents []session.FlowKind

func (events *flowEvents) OnFlow(e session.FlowEvent) { *events = append(*events, e.Kind) }

func TestFlowClosedPreconnect(t *testing.T) {
	t.Parallel()
	// Model an initialized pool without launching background preconnects.
	h := &Handler{testpre: 1, preConns: make(chan *ConnExpire)}
	h.initpre.Do(func() {})
	require.NoError(t, h.Close())

	var events flowEvents
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{{Tag: "path", Target: net.TCPDestination(net.LocalHostIP, 80)}})
	ctx = session.ContextWithFlow(ctx, session.NewFlowObserver(&events), "path")
	err := h.Process(ctx, nil, nil)
	require.Error(t, err)
	require.NoError(t, ctx.Err())
	session.FlowFromContext(ctx, "path").Finish(err)
	require.Equal(t, flowEvents{session.FlowCanceled}, events)
}
