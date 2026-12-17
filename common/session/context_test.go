package session_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

func TestSingleDialScope(t *testing.T) {
	t.Parallel()
	path := &session.Outbound{Tag: "path", Target: net.TCPDestination(net.LocalHostIP, 443)}
	other := &session.Outbound{Tag: "other", Target: path.Target}
	mux := &session.Outbound{Tag: path.Tag, Target: net.TCPDestination(net.DomainAddress("v1.mux.cool"), 9527)}
	udp := &session.Outbound{Tag: path.Tag, Target: net.UDPDestination(net.LocalHostIP, 443)}
	ctx := session.ContextWithSingleDial(t.Context(), "path")
	require.True(t, session.SingleDialFromContext(session.ContextWithOutbounds(ctx, []*session.Outbound{path})))
	require.False(t, session.SingleDialFromContext(session.ContextWithOutbounds(t.Context(), []*session.Outbound{path})))
	for _, obs := range [][]*session.Outbound{nil, {other}, {path, path}, {mux}, {udp}} {
		require.False(t, session.SingleDialFromContext(session.ContextWithOutbounds(ctx, obs)))
	}
}
