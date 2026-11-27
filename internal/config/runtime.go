package config

import "time"

// RuntimeConfig holds all hot-updatable global settings.
// These are persisted in the database and served via GET /system/config.
type RuntimeConfig struct {
	// Request log
	RequestLogEnabled                  bool `json:"request_log_enabled"`
	ReverseProxyLogDetailEnabled       bool `json:"reverse_proxy_log_detail_enabled"`
	ReverseProxyLogReqHeadersMaxBytes  int  `json:"reverse_proxy_log_req_headers_max_bytes"`
	ReverseProxyLogReqBodyMaxBytes     int  `json:"reverse_proxy_log_req_body_max_bytes"`
	ReverseProxyLogRespHeadersMaxBytes int  `json:"reverse_proxy_log_resp_headers_max_bytes"`
	ReverseProxyLogRespBodyMaxBytes    int  `json:"reverse_proxy_log_resp_body_max_bytes"`

	// Health check
	MaxConsecutiveFailures          int      `json:"max_consecutive_failures"`
	MaxLatencyTestInterval          Duration `json:"max_latency_test_interval"`
	MaxAuthorityLatencyTestInterval Duration `json:"max_authority_latency_test_interval"`
	MaxEgressTestInterval           Duration `json:"max_egress_test_interval"`
	MaxMediaProbeInterval           Duration `json:"max_media_probe_interval"`

	// Media unlock labels
	MediaCheck     bool     `json:"media_check"`
	MediaPlatforms []string `json:"media_platforms"`

	// Probe
	LatencyTestURL string `json:"latency_test_url"`
	// LatencyFallbackURLs are tried in order after LatencyTestURL. A probe
	// succeeds when any target returns a healthy response, which keeps nodes
	// that cannot reach the primary target from being treated as dead.
	LatencyFallbackURLs []string `json:"latency_fallback_urls"`
	// LatencyProbeSamples is the number of latency samples taken per probe.
	// The median is recorded, damping single-sample jitter. 1 disables sampling.
	LatencyProbeSamples int      `json:"latency_probe_samples"`
	LatencyAuthorities  []string `json:"latency_authorities"`

	// P2C
	P2CLatencyWindow   Duration `json:"p2c_latency_window"`
	LatencyDecayWindow Duration `json:"latency_decay_window"`

	// Persistence
	CacheFlushInterval       Duration `json:"cache_flush_interval"`
	CacheFlushDirtyThreshold int      `json:"cache_flush_dirty_threshold"`
}

// MaxLatencyProbeSamples caps per-probe latency samples to bound probe cost.
const MaxLatencyProbeSamples = 5

var defaultMediaPlatforms = []string{"openai", "netflix", "youtube", "disney", "claude"}

// DefaultMediaPlatforms returns a copy of the built-in media platform list.
func DefaultMediaPlatforms() []string {
	return append([]string(nil), defaultMediaPlatforms...)
}

// NewDefaultRuntimeConfig returns a RuntimeConfig populated with the default
// values specified in DESIGN.md §运行时全局设置项.
func NewDefaultRuntimeConfig() *RuntimeConfig {
	return &RuntimeConfig{
		RequestLogEnabled:                  true,
		ReverseProxyLogDetailEnabled:       false,
		ReverseProxyLogReqHeadersMaxBytes:  4096,
		ReverseProxyLogReqBodyMaxBytes:     1024,
		ReverseProxyLogRespHeadersMaxBytes: 1024,
		ReverseProxyLogRespBodyMaxBytes:    1024,

		MaxConsecutiveFailures:          3,
		MaxLatencyTestInterval:          Duration(1 * time.Hour),
		MaxAuthorityLatencyTestInterval: Duration(3 * time.Hour),
		MaxEgressTestInterval:           Duration(24 * time.Hour),
		MaxMediaProbeInterval:           Duration(12 * time.Hour),
		MediaCheck:                      false,
		MediaPlatforms:                  DefaultMediaPlatforms(),

		LatencyTestURL:      "https://www.gstatic.com/generate_204",
		LatencyFallbackURLs: []string{},
		LatencyProbeSamples: 1,
		LatencyAuthorities:  []string{"gstatic.com", "google.com", "cloudflare.com", "github.com"},

		P2CLatencyWindow:   Duration(10 * time.Minute),
		LatencyDecayWindow: Duration(10 * time.Minute),

		CacheFlushInterval:       Duration(5 * time.Minute),
		CacheFlushDirtyThreshold: 1000,
	}
}

// Normalize fills defaults for fields that are absent in configs persisted
// before those fields existed. Call it after loading persisted state.
func (c *RuntimeConfig) Normalize() {
	if c == nil {
		return
	}
	if c.LatencyProbeSamples <= 0 {
		c.LatencyProbeSamples = 1
	}
	if c.LatencyProbeSamples > MaxLatencyProbeSamples {
		c.LatencyProbeSamples = MaxLatencyProbeSamples
	}
	if c.LatencyFallbackURLs == nil {
		c.LatencyFallbackURLs = []string{}
	}
	if c.MaxMediaProbeInterval <= 0 {
		c.MaxMediaProbeInterval = Duration(12 * time.Hour)
	}
	if c.MediaPlatforms == nil {
		c.MediaPlatforms = DefaultMediaPlatforms()
	}
}
