package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/geoip"
	"github.com/Resinat/Resin/internal/media"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/proxy"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/topology"
	"github.com/Resinat/Resin/internal/verified"
)

// ServiceError wraps an error with a code for API response mapping.
type ServiceError struct {
	Code    string // INVALID_ARGUMENT, NOT_FOUND, CONFLICT, INTERNAL
	Message string
	Err     error
}

func (e *ServiceError) Error() string { return e.Message }
func (e *ServiceError) Unwrap() error { return e.Err }

func invalidArg(msg string) *ServiceError {
	return &ServiceError{Code: "INVALID_ARGUMENT", Message: msg}
}

func notFound(msg string) *ServiceError {
	return &ServiceError{Code: "NOT_FOUND", Message: msg}
}

func conflict(msg string) *ServiceError {
	return &ServiceError{Code: "CONFLICT", Message: msg}
}

func internal(msg string, err error) *ServiceError {
	return &ServiceError{Code: "INTERNAL", Message: msg, Err: err}
}

// --- ControlPlaneService ---

// ControlPlaneService provides all control plane operations.
// Handlers call its methods; business logic lives here, not in handlers.
type ControlPlaneService struct {
	Engine           *state.StateEngine
	Pool             *topology.GlobalNodePool
	SubMgr           *topology.SubscriptionManager
	Scheduler        *topology.SubscriptionScheduler
	Router           *routing.Router
	GeoIP            *geoip.Service
	ProbeMgr         *probe.ProbeManager
	MatcherRuntime   *proxy.AccountMatcherRuntime
	RuntimeCfg       *atomic.Pointer[config.RuntimeConfig]
	EnvCfg           *config.EnvConfig
	EndpointRuntime  EndpointRuntime
	VerifiedUploader *verified.Uploader

	configMu      sync.Mutex
	configVersion int
	endpointMu    sync.RWMutex
}

// ------------------------------------------------------------------
// System Config
// ------------------------------------------------------------------

// runtimeConfigAllowedFields is the set of JSON field names that can be patched.
var runtimeConfigAllowedFields = map[string]bool{
	"request_log_enabled":                      true,
	"reverse_proxy_log_detail_enabled":         true,
	"reverse_proxy_log_req_headers_max_bytes":  true,
	"reverse_proxy_log_req_body_max_bytes":     true,
	"reverse_proxy_log_resp_headers_max_bytes": true,
	"reverse_proxy_log_resp_body_max_bytes":    true,
	"max_consecutive_failures":                 true,
	"max_latency_test_interval":                true,
	"max_authority_latency_test_interval":      true,
	"max_egress_test_interval":                 true,
	"max_media_probe_interval":                 true,
	"healthy_probe_interval":                   true,
	"known_dead_probe_interval":                true,
	"egress_retry_interval":                    true,
	"egress_retry_interval_slow":               true,
	"dead_probe_max_interval":                  true,
	"coarse_dial_timeout":                      true,
	"coarse_dial_timeout_short":                true,
	"probe_total_budget":                       true,
	"coarse_fail_open_every":                   true,
	"media_check":                              true,
	"media_platforms":                          true,
	"latency_test_url":                         true,
	"latency_fallback_urls":                    true,
	"latency_probe_samples":                    true,
	"latency_authorities":                      true,
	"p2c_latency_window":                       true,
	"latency_decay_window":                     true,
	"cache_flush_interval":                     true,
	"cache_flush_dirty_threshold":              true,
}

var platformPatchAllowedFields = map[string]bool{
	"name":                                 true,
	"sticky_ttl":                           true,
	"regex_filters":                        true,
	"region_filters":                       true,
	"reverse_proxy_miss_action":            true,
	"reverse_proxy_empty_account_behavior": true,
	"reverse_proxy_fixed_account_header":   true,
	"allocation_policy":                    true,
	"passive_circuit_breaker_disabled":     true,
	"exclude_hosting":                      true,
	"asn_excludes":                         true,
}

var subscriptionPatchAllowedFields = map[string]bool{
	"chain_proxy":                true,
	"chain_relay":                true,
	"name":                       true,
	"url":                        true,
	"content":                    true,
	"update_interval":            true,
	"enabled":                    true,
	"ephemeral":                  true,
	"incremental_alive_nodes":    true,
	"ephemeral_node_evict_delay": true,
}

func parseRuntimeConfigPatch(patchJSON json.RawMessage, out *config.RuntimeConfig) *ServiceError {
	var rawPatch map[string]json.RawMessage
	if err := json.Unmarshal(patchJSON, &rawPatch); err != nil {
		return invalidArg("invalid JSON: " + err.Error())
	}
	if len(rawPatch) == 0 {
		return invalidArg("empty patch")
	}
	for key, raw := range rawPatch {
		if !runtimeConfigAllowedFields[key] {
			return invalidArg(fmt.Sprintf("unknown or read-only field: %q", key))
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return invalidArg(fmt.Sprintf("null value not allowed for field: %q", key))
		}
	}

	dec := json.NewDecoder(bytes.NewReader(patchJSON))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return invalidArg("validation failed: " + err.Error())
	}
	return nil
}

func copyRuntimeConfig(cfg *config.RuntimeConfig) *config.RuntimeConfig {
	if cfg == nil {
		return config.NewDefaultRuntimeConfig()
	}
	out := *cfg
	// Use an empty (non-nil) base slice so an intentionally empty list keeps
	// serializing as [] instead of null after a PATCH.
	out.LatencyAuthorities = append([]string{}, cfg.LatencyAuthorities...)
	out.LatencyFallbackURLs = append([]string{}, cfg.LatencyFallbackURLs...)
	out.MediaPlatforms = append([]string{}, cfg.MediaPlatforms...)
	return &out
}

// PatchRuntimeConfig applies a constrained partial patch to the runtime config.
// This is not RFC 7396 JSON Merge Patch: patch must be a non-empty object and
// null values are rejected.
// Pipeline: validate → persist → atomic swap.
func (s *ControlPlaneService) PatchRuntimeConfig(patchJSON json.RawMessage) (*config.RuntimeConfig, error) {
	s.configMu.Lock()
	defer s.configMu.Unlock()

	// 3. Deep-copy current config → apply patch.
	newCfg := copyRuntimeConfig(s.RuntimeCfg.Load())
	if verr := parseRuntimeConfigPatch(patchJSON, newCfg); verr != nil {
		return nil, verr
	}

	// 4. Additional validation.
	if err := validateRuntimeConfig(newCfg); err != nil {
		return nil, err
	}

	// On process start, initialize local configVersion from persisted state
	// so PATCH keeps monotonically increasing versions across restarts.
	if s.configVersion == 0 && s.Engine != nil {
		_, persistedVersion, err := s.Engine.GetSystemConfig()
		if err != nil {
			return nil, internal("load persisted config version", err)
		}
		if persistedVersion > s.configVersion {
			s.configVersion = persistedVersion
		}
	}

	// 5. Persist.
	newVersion := s.configVersion + 1
	if err := s.Engine.SaveSystemConfig(newCfg, newVersion, time.Now().UnixNano()); err != nil {
		return nil, internal("persist config", err)
	}

	// 6. Atomic swap.
	s.RuntimeCfg.Store(newCfg)
	s.configVersion = newVersion

	return newCfg, nil
}

func validateRuntimeConfig(cfg *config.RuntimeConfig) *ServiceError {
	latencyURL := strings.TrimSpace(cfg.LatencyTestURL)
	u, verr := parseHTTPAbsoluteURL("latency_test_url", latencyURL)
	if verr != nil {
		return verr
	}
	cfg.LatencyTestURL = latencyURL
	latencyDomain := strings.ToLower(netutil.ExtractDomain(u.Host))

	if cfg.LatencyProbeSamples < 1 || cfg.LatencyProbeSamples > config.MaxLatencyProbeSamples {
		return invalidArg(fmt.Sprintf("latency_probe_samples: must be between 1 and %d", config.MaxLatencyProbeSamples))
	}
	for i := range cfg.LatencyFallbackURLs {
		field := fmt.Sprintf("latency_fallback_urls[%d]", i)
		raw := strings.TrimSpace(cfg.LatencyFallbackURLs[i])
		if raw == "" {
			return invalidArg(field + ": must not be empty")
		}
		fallbackURL, verr := parseHTTPAbsoluteURL(field, raw)
		if verr != nil {
			return verr
		}
		cfg.LatencyFallbackURLs[i] = raw
		ensureLatencyAuthority(cfg, strings.ToLower(netutil.ExtractDomain(fallbackURL.Host)))
	}
	if cfg.MaxConsecutiveFailures < 0 {
		return invalidArg("max_consecutive_failures: must be non-negative")
	}
	if cfg.CacheFlushDirtyThreshold < 0 {
		return invalidArg("cache_flush_dirty_threshold: must be non-negative")
	}
	// Request log bytes fields must be non-negative.
	if cfg.ReverseProxyLogReqHeadersMaxBytes < 0 {
		return invalidArg("reverse_proxy_log_req_headers_max_bytes: must be non-negative")
	}
	if cfg.ReverseProxyLogReqBodyMaxBytes < 0 {
		return invalidArg("reverse_proxy_log_req_body_max_bytes: must be non-negative")
	}
	if cfg.ReverseProxyLogRespHeadersMaxBytes < 0 {
		return invalidArg("reverse_proxy_log_resp_headers_max_bytes: must be non-negative")
	}
	if cfg.ReverseProxyLogRespBodyMaxBytes < 0 {
		return invalidArg("reverse_proxy_log_resp_body_max_bytes: must be non-negative")
	}
	minProbeInterval := 30 * time.Second
	// Probe intervals must be at least 30s (DESIGN.md).
	if time.Duration(cfg.MaxLatencyTestInterval) < minProbeInterval {
		return invalidArg("max_latency_test_interval: must be >= 30s")
	}
	if time.Duration(cfg.MaxAuthorityLatencyTestInterval) < minProbeInterval {
		return invalidArg("max_authority_latency_test_interval: must be >= 30s")
	}
	if time.Duration(cfg.MaxEgressTestInterval) < minProbeInterval {
		return invalidArg("max_egress_test_interval: must be >= 30s")
	}
	if time.Duration(cfg.MaxMediaProbeInterval) < minProbeInterval {
		return invalidArg("max_media_probe_interval: must be >= 30s")
	}
	if time.Duration(cfg.HealthyProbeInterval) < minProbeInterval {
		return invalidArg("healthy_probe_interval: must be >= 30s")
	}
	if time.Duration(cfg.KnownDeadProbeInterval) < minProbeInterval {
		return invalidArg("known_dead_probe_interval: must be >= 30s")
	}
	if time.Duration(cfg.EgressRetryInterval) < minProbeInterval {
		return invalidArg("egress_retry_interval: must be >= 30s")
	}
	if time.Duration(cfg.EgressRetryIntervalSlow) < minProbeInterval {
		return invalidArg("egress_retry_interval_slow: must be >= 30s")
	}
	if time.Duration(cfg.DeadProbeMaxInterval) < minProbeInterval {
		return invalidArg("dead_probe_max_interval: must be >= 30s")
	}
	if time.Duration(cfg.CoarseDialTimeout) < time.Second {
		return invalidArg("coarse_dial_timeout: must be >= 1s")
	}
	if time.Duration(cfg.CoarseDialTimeoutShort) < time.Second {
		return invalidArg("coarse_dial_timeout_short: must be >= 1s")
	}
	if time.Duration(cfg.ProbeTotalBudget) < time.Second {
		return invalidArg("probe_total_budget: must be >= 1s")
	}
	if cfg.CoarseFailOpenEvery < 1 {
		return invalidArg("coarse_fail_open_every: must be >= 1")
	}
	if len(cfg.MediaPlatforms) > 0 {
		supported := make(map[string]bool)
		for _, platform := range media.Platforms() {
			supported[platform] = true
		}
		seen := make(map[string]bool, len(cfg.MediaPlatforms))
		cleaned := make([]string, 0, len(cfg.MediaPlatforms))
		for i, raw := range cfg.MediaPlatforms {
			platform := strings.ToLower(strings.TrimSpace(raw))
			if platform == "" {
				return invalidArg(fmt.Sprintf("media_platforms[%d]: must not be empty", i))
			}
			if !supported[platform] {
				return invalidArg(fmt.Sprintf("media_platforms[%d]: unsupported platform %q", i, raw))
			}
			if seen[platform] {
				continue
			}
			seen[platform] = true
			cleaned = append(cleaned, platform)
		}
		cfg.MediaPlatforms = cleaned
	}
	if cfg.P2CLatencyWindow < 0 {
		return invalidArg("p2c_latency_window: must be non-negative")
	}
	if cfg.LatencyDecayWindow < 0 {
		return invalidArg("latency_decay_window: must be non-negative")
	}
	minCacheFlushInterval := 5 * time.Second
	if time.Duration(cfg.CacheFlushInterval) < minCacheFlushInterval {
		return invalidArg("cache_flush_interval: must be >= 5s")
	}

	// Probe target domains must be in LatencyAuthorities.
	// If absent, append them instead of returning an error.
	ensureLatencyAuthority(cfg, latencyDomain)
	return nil
}

func ensureLatencyAuthority(cfg *config.RuntimeConfig, domain string) {
	if domain == "" {
		return
	}
	for _, authority := range cfg.LatencyAuthorities {
		if strings.EqualFold(strings.TrimSpace(authority), domain) {
			return
		}
	}
	cfg.LatencyAuthorities = append(cfg.LatencyAuthorities, domain)
}
