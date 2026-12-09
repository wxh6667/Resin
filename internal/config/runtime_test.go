package config

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNewDefaultRuntimeConfig(t *testing.T) {
	cfg := NewDefaultRuntimeConfig()

	if cfg.RequestLogEnabled != true {
		t.Errorf("RequestLogEnabled: got %v, want true", cfg.RequestLogEnabled)
	}
	if cfg.MaxConsecutiveFailures != 3 {
		t.Errorf("MaxConsecutiveFailures: got %d, want 3", cfg.MaxConsecutiveFailures)
	}
	if cfg.CacheFlushDirtyThreshold != 1000 {
		t.Errorf("CacheFlushDirtyThreshold: got %d, want 1000", cfg.CacheFlushDirtyThreshold)
	}
	if len(cfg.LatencyAuthorities) != 4 {
		t.Errorf("LatencyAuthorities: got %d items, want 4", len(cfg.LatencyAuthorities))
	}
}

func TestRuntimeConfig_JSONRoundTrip(t *testing.T) {
	original := NewDefaultRuntimeConfig()

	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	var decoded RuntimeConfig
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}

	// Spot-check key fields after round-trip
	if decoded.MaxConsecutiveFailures != original.MaxConsecutiveFailures {
		t.Errorf("MaxConsecutiveFailures: got %d, want %d", decoded.MaxConsecutiveFailures, original.MaxConsecutiveFailures)
	}
}

func TestDuration_JSON(t *testing.T) {
	d := Duration(5 * time.Minute)

	data, err := json.Marshal(d)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if string(data) != `"5m0s"` {
		t.Errorf("marshal: got %s, want %q", data, "5m0s")
	}

	var decoded Duration
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if time.Duration(decoded) != 5*time.Minute {
		t.Errorf("unmarshal: got %v, want 5m", time.Duration(decoded))
	}
}

func TestDuration_JSONInvalid(t *testing.T) {
	var d Duration
	err := json.Unmarshal([]byte(`"not-a-duration"`), &d)
	if err == nil {
		t.Fatal("expected error for invalid duration string")
	}

	err = json.Unmarshal([]byte(`123`), &d)
	if err == nil {
		t.Fatal("expected error for non-string duration")
	}
}

func TestRuntimeConfig_JSONFieldNames(t *testing.T) {
	cfg := NewDefaultRuntimeConfig()
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal to map error: %v", err)
	}

	// Check that JSON keys match the DESIGN.md GET /system/config response
	expectedKeys := []string{
		"request_log_enabled",
		"reverse_proxy_log_detail_enabled",
		"reverse_proxy_log_req_headers_max_bytes",
		"reverse_proxy_log_req_body_max_bytes",
		"reverse_proxy_log_resp_headers_max_bytes",
		"reverse_proxy_log_resp_body_max_bytes",
		"max_consecutive_failures",
		"max_latency_test_interval",
		"max_authority_latency_test_interval",
		"max_egress_test_interval",
		"latency_test_url",
		"latency_authorities",
		"p2c_latency_window",
		"latency_decay_window",
		"cache_flush_interval",
		"cache_flush_dirty_threshold",
	}

	for _, key := range expectedKeys {
		if _, ok := m[key]; !ok {
			t.Errorf("missing JSON key: %q", key)
		}
	}
}

func TestRuntimeConfig_NormalizeFillsNewFields(t *testing.T) {
	// Simulate a config persisted before latency_fallback_urls and
	// latency_probe_samples existed.
	cfg := &RuntimeConfig{}
	cfg.Normalize()
	if cfg.LatencyProbeSamples != 1 {
		t.Fatalf("latency_probe_samples: got %d, want 1", cfg.LatencyProbeSamples)
	}
	if cfg.LatencyFallbackURLs == nil {
		t.Fatal("latency_fallback_urls should be normalized to an empty slice")
	}

	cfg.LatencyProbeSamples = MaxLatencyProbeSamples + 1
	cfg.Normalize()
	if cfg.LatencyProbeSamples != MaxLatencyProbeSamples {
		t.Fatalf("latency_probe_samples clamp: got %d, want %d", cfg.LatencyProbeSamples, MaxLatencyProbeSamples)
	}
}

func TestRuntimeConfig_CoarseDialTimeoutDefault(t *testing.T) {
	cfg := NewDefaultRuntimeConfig()
	if got := time.Duration(cfg.CoarseDialTimeout); got != 5*time.Second {
		t.Fatalf("coarse_dial_timeout: got %v, want 5s", got)
	}
}

func TestRuntimeConfig_NormalizeCoarseDialTimeout(t *testing.T) {
	for _, in := range []Duration{0, Duration(-time.Second)} {
		cfg := &RuntimeConfig{CoarseDialTimeout: in}
		cfg.Normalize()
		if got := time.Duration(cfg.CoarseDialTimeout); got != 5*time.Second {
			t.Fatalf("coarse_dial_timeout normalize from %v: got %v, want 5s", time.Duration(in), got)
		}
	}

	// A configured timeout above the default must be preserved.
	cfg := &RuntimeConfig{CoarseDialTimeout: Duration(7 * time.Second)}
	cfg.Normalize()
	if got := time.Duration(cfg.CoarseDialTimeout); got != 7*time.Second {
		t.Fatalf("coarse_dial_timeout should preserve configured value, got %v", got)
	}
}

func TestRuntimeConfig_CoarseDialTimeoutShortAndProbeTotalBudgetDefaults(t *testing.T) {
	cfg := NewDefaultRuntimeConfig()
	if got := time.Duration(cfg.CoarseDialTimeoutShort); got != 2*time.Second {
		t.Fatalf("coarse_dial_timeout_short: got %v, want 2s", got)
	}
	if got := time.Duration(cfg.ProbeTotalBudget); got != 10*time.Second {
		t.Fatalf("probe_total_budget: got %v, want 10s", got)
	}
}

func TestRuntimeConfig_NormalizeCoarseDialTimeoutShortAndProbeTotalBudget(t *testing.T) {
	for _, in := range []Duration{0, Duration(-time.Second)} {
		cfg := &RuntimeConfig{CoarseDialTimeoutShort: in, ProbeTotalBudget: in}
		cfg.Normalize()
		if got := time.Duration(cfg.CoarseDialTimeoutShort); got != 2*time.Second {
			t.Fatalf("coarse_dial_timeout_short normalize from %v: got %v, want 2s", time.Duration(in), got)
		}
		if got := time.Duration(cfg.ProbeTotalBudget); got != 10*time.Second {
			t.Fatalf("probe_total_budget normalize from %v: got %v, want 10s", time.Duration(in), got)
		}
	}

	// Configured values above the defaults must be preserved.
	cfg := &RuntimeConfig{
		CoarseDialTimeoutShort: Duration(3 * time.Second),
		ProbeTotalBudget:       Duration(15 * time.Second),
	}
	cfg.Normalize()
	if got := time.Duration(cfg.CoarseDialTimeoutShort); got != 3*time.Second {
		t.Fatalf("coarse_dial_timeout_short should preserve configured value, got %v", got)
	}
	if got := time.Duration(cfg.ProbeTotalBudget); got != 15*time.Second {
		t.Fatalf("probe_total_budget should preserve configured value, got %v", got)
	}
}

func TestRuntimeConfig_NormalizeMediaDefaults(t *testing.T) {
	cfg := &RuntimeConfig{}
	cfg.Normalize()
	if time.Duration(cfg.MaxMediaProbeInterval) != 12*time.Hour {
		t.Fatalf("max_media_probe_interval: got %v, want 12h", time.Duration(cfg.MaxMediaProbeInterval))
	}
	if len(cfg.MediaPlatforms) == 0 {
		t.Fatal("media_platforms should be normalized to the default list")
	}
	if cfg.MediaCheck {
		t.Fatal("media_check should default to false")
	}
}
