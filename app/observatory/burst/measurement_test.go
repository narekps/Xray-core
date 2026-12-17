package burst_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/app/observatory"
	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/app/proxyman"
	_ "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/extension"
	"github.com/xtls/xray-core/proxy/blackhole"
	"github.com/xtls/xray-core/proxy/freedom"
	"github.com/xtls/xray-core/proxy/vless"
	vout "github.com/xtls/xray-core/proxy/vless/outbound"
	"github.com/xtls/xray-core/transport/internet"
	_ "github.com/xtls/xray-core/transport/internet/tagged/taggedimpl"
	_ "github.com/xtls/xray-core/transport/internet/tcp"
)

type failedSystemDialer struct {
	internet.DefaultSystemDialer
	calls atomic.Int32
}

func (d *failedSystemDialer) Dial(context.Context, net.Address, net.Destination, *internet.SocketConfig) (net.Conn, error) {
	d.calls.Add(1)
	return nil, io.ErrUnexpectedEOF
}

// Use the same VLESS outbound through both the tagged dispatcher and the
// regular checker. Only explicit measurements should bypass retries.
func TestMeasureTagVLESSAttempts(t *testing.T) {
	endpoint := &protocol.ServerEndpoint{
		Address: net.NewIPOrDomain(net.LocalHostIP), Port: 443,
		User: &protocol.User{Account: serial.ToTypedMessage(&vless.Account{Id: "00000000-0000-4000-8000-000000000001"})},
	}
	instance, err := core.New(&core.Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&proxyman.OutboundConfig{}),
			serial.ToTypedMessage(&dispatcher.Config{}),
			serial.ToTypedMessage(&burst.Config{PingConfig: &burst.HealthPingConfig{
				Destination: "http://127.0.0.1/", HttpMethod: http.MethodGet, Timeout: int64(5 * time.Second),
			}}),
		},
		Outbound: []*core.OutboundHandlerConfig{
			{Tag: "drop", ProxySettings: serial.ToTypedMessage(&blackhole.Config{})},
			{Tag: "path", ProxySettings: serial.ToTypedMessage(&vout.Config{Vnext: endpoint})},
		},
	})
	require.NoError(t, err)
	defer instance.Close()
	require.NoError(t, instance.Start())
	d := new(failedSystemDialer)
	internet.UseAlternativeSystemDialer(d)
	defer internet.UseAlternativeSystemDialer(nil)
	observer := instance.GetFeature(extension.ObservatoryType()).(*burst.Observer)
	started := time.Now()
	_, err = observer.MeasureTag(t.Context(), "path")
	require.Error(t, err)
	require.EqualValues(t, 1, d.calls.Swap(0))
	require.Less(t, time.Since(started), time.Second)
	observer.Check([]string{"path"})
	require.EqualValues(t, 5, d.calls.Load())
}

// core.New initializes the process-wide dialer. The default outbound drops
// requests, so only a tagged dispatch can reach the test server.
func TestMeasureTag(t *testing.T) {
	var mode atomic.Value
	mode.Store("success")
	half := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			http.Error(w, "expected GET", http.StatusMethodNotAllowed)
			return
		}
		switch mode.Load() {
		case "redirect":
			http.Redirect(w, req, "/other", http.StatusFound)
		case "rate limit":
			http.Error(w, "busy", http.StatusTooManyRequests)
		case "empty":
			w.WriteHeader(http.StatusOK)
		case "truncated":
			w.Header().Set("Content-Length", "1024")
			w.Write([]byte("short"))
		case "stall":
			w.Header().Set("Content-Length", "30720")
			w.Write(make([]byte, 15360))
			w.(http.Flusher).Flush()
			close(half)
			<-release
		default:
			w.Write(make([]byte, 30720))
		}
	}))
	defer server.Close()
	defer close(release)
	instance, err := core.New(&core.Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&proxyman.OutboundConfig{}),
			serial.ToTypedMessage(&dispatcher.Config{}),
			serial.ToTypedMessage(&burst.Config{PingConfig: &burst.HealthPingConfig{
				Destination: server.URL, SamplingCount: 1, Timeout: int64(3 * time.Second), HttpMethod: http.MethodGet,
			}}),
		},
		Outbound: []*core.OutboundHandlerConfig{
			{Tag: "drop", ProxySettings: serial.ToTypedMessage(&blackhole.Config{})},
			{Tag: "B", ProxySettings: serial.ToTypedMessage(&freedom.Config{})},
		},
	})
	require.NoError(t, err)
	defer instance.Close()
	require.NoError(t, instance.Start())
	o := instance.GetFeature(extension.ObservatoryType()).(*burst.Observer)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = o.MeasureTag(canceled, "B")
	require.ErrorIs(t, err, context.Canceled)

	elapsed, err := o.MeasureTag(t.Context(), "B")
	require.NoError(t, err)
	require.Positive(t, elapsed)
	require.Zero(t, o.LastSuccess("B"))
	t.Run("timestamp", func(t *testing.T) {
		at := time.Now().Add(-time.Second)
		o.RecordMeasurement("B", elapsed, at)
		require.Equal(t, at, o.LastSuccess("B"))
		o.RecordMeasurement("B", time.Second, at.Add(-time.Second))
		o.RecordMeasurement("B", 0, time.Now())
		o.RecordMeasurement("B", time.Second, time.Time{})
		require.Equal(t, at, o.LastSuccess("B"))
		result, err := o.GetObservation(t.Context())
		require.NoError(t, err)
		status := result.(*observatory.ObservationResult).Status
		require.Len(t, status, 1)
		require.Equal(t, int64(elapsed), status[0].HealthPing.Average)
		o.RecordMeasurement("expired", elapsed, time.Now().Add(-time.Hour))
		require.Zero(t, o.LastSuccess("expired"))
		o.Check([]string{"B"})
		scheduled := o.LastSuccess("B")
		require.True(t, scheduled.After(at))
		o.RecordMeasurement("B", elapsed, at)
		require.Equal(t, scheduled, o.LastSuccess("B"))
	})
	for _, tc := range []string{"redirect", "rate limit", "empty", "truncated"} {
		t.Run(tc, func(t *testing.T) {
			mode.Store(tc)
			_, err := o.MeasureTag(t.Context(), "B")
			if tc == "truncated" {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			} else {
				require.ErrorIs(t, err, burst.ErrInvalidMeasurement)
			}
		})
	}
	for _, tag := range []string{"", "missing"} {
		_, err := o.MeasureTag(t.Context(), tag)
		require.ErrorIs(t, err, burst.ErrInvalidMeasurement)
	}
	t.Run("stall", func(t *testing.T) {
		mode.Store("stall")
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		_, err := o.MeasureTag(ctx, "B")
		select {
		case <-half:
		default:
			t.Fatal("GET did not reach mid-body")
		}
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
