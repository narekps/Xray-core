package burst

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/utils"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport/internet/tagged"
)

type pingClient struct {
	destination string
	httpClient  *http.Client
}

func newPingClient(ctx context.Context, dispatcher routing.Dispatcher, destination string, timeout time.Duration, handler string) *pingClient {
	return &pingClient{
		destination: destination,
		httpClient:  newHTTPClient(ctx, dispatcher, handler, timeout),
	}
}

func newDirectPingClient(destination string, timeout time.Duration) *pingClient {
	return &pingClient{
		destination: destination,
		httpClient:  &http.Client{Timeout: timeout},
	}
}

func newHTTPClient(ctxv context.Context, dispatcher routing.Dispatcher, handler string, timeout time.Duration) *http.Client {
	tr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dest, err := net.ParseDestination(network + ":" + addr)
			if err != nil {
				return nil, err
			}
			return tagged.Dialer(ctxv, dispatcher, dest, handler)
		},
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
		// don't follow redirect
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// ErrInvalidMeasurement reports a configuration or response error that
// must not be treated as evidence that the outbound is unreachable.
var ErrInvalidMeasurement = errors.New("invalid measurement")

// MeasureTag performs one complete GET on an explicit outbound without
// changing the ranking. A caller deadline supersedes the scheduler timeout.
func (o *Observer) MeasureTag(ctx context.Context, tag string) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	h := o.hp
	if tag == "" || o.ohm.GetHandler(tag) == nil || tagged.Dialer == nil {
		return 0, fmt.Errorf("%w: unavailable outbound", ErrInvalidMeasurement)
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, h.Settings.Timeout)
		defer cancel()
	}
	// The tagged dispatcher needs the instance context, while callers own
	// the deadline and may cancel a redundant probe during a body read.
	dialCtx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	req, err := http.NewRequestWithContext(dialCtx, http.MethodGet, h.Settings.Destination, nil)
	if err != nil || req.URL.Hostname() == "" || (req.URL.Scheme != "http" && req.URL.Scheme != "https") {
		return 0, fmt.Errorf("%w: invalid probe destination", ErrInvalidMeasurement)
	}
	utils.TryDefaultHeadersWith(req.Header, "nav")
	client := newHTTPClient(session.ContextWithSingleDial(dialCtx, tag), h.dispatcher, tag, 0)
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("%w: HTTP %d", ErrInvalidMeasurement, resp.StatusCode)
	}
	n, err := io.Copy(io.Discard, resp.Body)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, fmt.Errorf("%w: empty response body", ErrInvalidMeasurement)
	}
	return time.Since(start), nil
}

// MeasureDelay preserves the ranking RTT for any completed response. Only
// a complete, non-empty GET with status 200 also confirms reachability.
func (s *pingClient) MeasureDelay(httpMethod string) (pingRTT, error) {
	if s.httpClient == nil {
		panic("pingClient not initialized")
	}

	req, err := http.NewRequest(httpMethod, s.destination, nil)
	if err != nil {
		return pingRTT{value: rttFailed}, err
	}
	utils.TryDefaultHeadersWith(req.Header, "nav")

	start := time.Now()
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return pingRTT{value: rttFailed}, err
	}
	defer resp.Body.Close()
	var successAt time.Time
	if httpMethod == http.MethodGet {
		n, err := io.Copy(io.Discard, resp.Body)
		if err != nil {
			return pingRTT{value: rttFailed}, err
		}
		if resp.StatusCode == http.StatusOK && n > 0 {
			// Queueing or lock contention must not make an old probe look fresh.
			successAt = time.Now()
		}
	}

	return pingRTT{value: time.Since(start), successAt: successAt}, nil
}
