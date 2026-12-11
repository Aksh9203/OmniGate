package provider

import (
	"io"
	"net"
	"net/http"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
)

const (
	minMaxIdleConns        = 512
	minMaxIdleConnsPerHost = 128
	defaultIdleConnTimeout = 90 * time.Second
	defaultRespHeaderTO    = 30 * time.Second
	defaultDialTimeout     = 5 * time.Second
	defaultTLSTimeout      = 10 * time.Second
	maxDrainBytes          = 1 << 20 // 1 MiB cap when draining error bodies
)

// NewTransport constructs a shared, high-throughput *http.Transport adhering strictly to
// OmniGate networking invariants (MaxIdleConns >= 512, MaxIdleConnsPerHost >= 128,
// IdleConnTimeout: 90s default, explicit ResponseHeaderTimeout).
func NewTransport(cfg config.TransportConfig) *http.Transport {
	maxIdle := cfg.MaxIdleConns
	if maxIdle < minMaxIdleConns {
		maxIdle = minMaxIdleConns
	}
	maxIdlePerHost := cfg.MaxIdleConnsPerHost
	if maxIdlePerHost < minMaxIdleConnsPerHost {
		maxIdlePerHost = minMaxIdleConnsPerHost
	}
	idleTimeout := cfg.IdleConnTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultIdleConnTimeout
	}
	respHeaderTimeout := cfg.ResponseHeaderTimeout
	if respHeaderTimeout <= 0 {
		respHeaderTimeout = defaultRespHeaderTO
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	tlsTimeout := cfg.TLSHandshakeTimeout
	if tlsTimeout <= 0 {
		tlsTimeout = defaultTLSTimeout
	}

	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}

	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   maxIdlePerHost,
		MaxConnsPerHost:       cfg.MaxConnsPerHost,
		IdleConnTimeout:       idleTimeout,
		TLSHandshakeTimeout:   tlsTimeout,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: respHeaderTimeout,
	}
}

// NewHTTPClient returns an *http.Client backed by the given tuned *http.Transport.
// Client.Timeout is deliberately 0 so streaming SSE responses are governed by per-request
// context deadlines and Transport.ResponseHeaderTimeout rather than killing active streams.
func NewHTTPClient(transport *http.Transport) *http.Client {
	if transport == nil {
		transport = NewTransport(config.TransportConfig{})
	}
	return &http.Client{
		Transport: transport,
	}
}

// drainAndClose drains bounded remaining bytes and closes the body so HTTP keep-alive
// connections can be safely reused without leaking file descriptors.
func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	_ = body.Close()
}
