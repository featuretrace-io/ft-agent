package agent

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the whole FeatureTrace Agent configuration: where records come from,
// how long a trace is held, the policy, and where kept records go.
type Config struct {
	// Listen is the OTLP/HTTP source. It also serves /stats, /metrics and
	// /health.
	Listen string `yaml:"listen"`
	// GRPCListen is the OTLP/gRPC source. "off" turns it off.
	GRPCListen string `yaml:"grpc_listen"`
	// Docker and Kubernetes are the container log sources.
	Docker     DockerConfig     `yaml:"docker"`
	Kubernetes KubernetesConfig `yaml:"kubernetes"`

	// Upstream is an optional OTLP/HTTP comparison sidecar. Headers are sent
	// with every export. The destination of the agent is FeatureTrace.
	Upstream string            `yaml:"upstream"`
	Headers  map[string]string `yaml:"headers"`
	// FeatureTrace is the ingest API of the FeatureTrace platform.
	FeatureTrace FeatureTraceConfig `yaml:"featuretrace"`
	// ExportQueueMB bounds, per destination, the batches waiting to be sent
	// while that destination is slow or down.
	ExportQueueMB int `yaml:"export_queue_mb"`

	// DecisionWait is how long a trace with no finish mark is held.
	DecisionWait time.Duration `yaml:"decision_wait"`
	// FinishGrace is how long a trace must be quiet after its finish mark
	// before it is decided, so the last lines of other services arrive.
	FinishGrace time.Duration `yaml:"finish_grace"`
	MaxTraces   int           `yaml:"max_traces"`
	// DryRun exports everything, stamps what would have been dropped, and
	// counts it in /stats. Nothing is lost while a policy is being tried.
	DryRun bool `yaml:"dry_run"`

	// Features controls how each record gets its feature: propagation
	// across a trace, and rules for traffic that names none.
	Features FeatureConfig `yaml:"features"`

	// Metrics are counted from every span before the keep or drop
	// decision, and sent to FeatureTrace.
	Metrics MetricsConfig `yaml:"metrics"`

	// Labels describe this agent in FeatureTrace's fleet view, such as
	// env: prod or cluster: eu-1.
	Labels map[string]string `yaml:"labels"`

	Policy Policy `yaml:",inline"`
}

// MetricsConfig controls the RED metrics measured before sampling: requests,
// errors and a duration histogram per feature, service and route, and the
// traces kept and dropped per feature and rule. They make health correct
// whatever the policy keeps.
type MetricsConfig struct {
	// Enabled is true unless set to false.
	Enabled *bool `yaml:"enabled"`
	// Interval between flushes; each flush sends the deltas since the last.
	Interval time.Duration `yaml:"interval"`
	// MaxSeries caps the series of one interval. Past it, new routes are
	// folded into the route "__other__".
	MaxSeries int `yaml:"max_series"`
	// AppMaxSeries caps the series of application metrics (OTLP and
	// scraped) of one interval. Past it, counters and histograms are added
	// up in one series per metric and service, and new gauges are dropped.
	AppMaxSeries int `yaml:"app_max_series"`
	// Scrape are the Prometheus endpoints the agent reads.
	Scrape []ScrapeConfig `yaml:"scrape"`
}

// On reports whether metrics are measured and sent.
func (m MetricsConfig) On() bool { return m.Enabled == nil || *m.Enabled }

// DockerConfig controls the container log source. Only containers labelled
// featuretrace.io/enabled=true (or feature-trace.enabled=true) are tailed.
type DockerConfig struct {
	Enabled      bool          `yaml:"enabled"`
	LogRoot      string        `yaml:"log_root"`
	ScanInterval time.Duration `yaml:"scan_interval"`
}

// KubernetesConfig controls the pod log source. FeatureTrace Agent runs as a
// DaemonSet and reads the node's /var/log/pods.
type KubernetesConfig struct {
	Enabled bool `yaml:"enabled"`
	// Select is "annotated" (only pods annotated featuretrace.io/enabled=true)
	// or "all" (every pod, except those annotated featuretrace.io/enabled=false).
	Select string `yaml:"select"`
	// Namespaces, when set, limits the source to these namespaces.
	Namespaces []string `yaml:"namespaces"`
	// ExcludeNamespaces are never tailed.
	ExcludeNamespaces []string      `yaml:"exclude_namespaces"`
	LogRoot           string        `yaml:"log_root"`
	ScanInterval      time.Duration `yaml:"scan_interval"`
}

// FeatureTraceConfig is the gRPC ingest API of a FeatureTrace backend.
// An empty endpoint turns the destination off.
type FeatureTraceConfig struct {
	// Endpoint is the tenant's ingest host:port, such as
	// acme.ingest.featuretrace.io:443. TLS is used for port 443.
	Endpoint string `yaml:"endpoint"`
	// APIKey is the tenant's ingest API key (ftk_...), sent with every call
	// as "authorization: Bearer". Shown once when it is created.
	APIKey string `yaml:"api_key"`
	// Insecure sends without TLS, also to port 443. For a local stack.
	Insecure bool          `yaml:"insecure"`
	Timeout  time.Duration `yaml:"timeout"`
	// PolicyPull asks FeatureTrace for the tenant's sampling policy every
	// 30 s. When the tenant has one, it replaces the policies of this file
	// until it is removed. On unless set to false.
	PolicyPull *bool `yaml:"policy_pull"`
	// PolicyCache is a file where the last policy from FeatureTrace is
	// kept, so the agent starts with it while FeatureTrace is unreachable.
	// Empty: no cache.
	PolicyCache string `yaml:"policy_cache"`
}

// Pulls reports whether the agent pulls its policy from FeatureTrace.
func (f FeatureTraceConfig) Pulls() bool {
	return f.Endpoint != "" && (f.PolicyPull == nil || *f.PolicyPull)
}

const (
	defaultListen       = ":4318"
	defaultGRPCListen   = ":4317"
	defaultExportQueue  = 64
	defaultDecisionWait = 10 * time.Second
	defaultFinishGrace  = time.Second
	defaultMaxTraces    = 10_000
	defaultMetricsEvery = 15 * time.Second
	defaultMaxSeries    = 2000
	defaultAppMaxSeries = 5000
)

// DefaultConfig is the safe policy: keep errors, keep slow traces, sample the rest.
func DefaultConfig() Config {
	cfg := Config{Policy: DefaultPolicy()}
	cfg.applyDefaults()
	return cfg
}

func (cfg *Config) applyDefaults() {
	if cfg.Listen == "" {
		cfg.Listen = defaultListen
	}
	if cfg.GRPCListen == "" {
		cfg.GRPCListen = defaultGRPCListen
	}
	if cfg.ExportQueueMB <= 0 {
		cfg.ExportQueueMB = defaultExportQueue
	}
	if cfg.Kubernetes.Select == "" {
		cfg.Kubernetes.Select = "annotated"
	}
	if cfg.DecisionWait <= 0 {
		cfg.DecisionWait = defaultDecisionWait
	}
	if cfg.FinishGrace <= 0 {
		cfg.FinishGrace = defaultFinishGrace
	}
	if cfg.MaxTraces <= 0 {
		cfg.MaxTraces = defaultMaxTraces
	}
	if cfg.FeatureTrace.Timeout <= 0 {
		cfg.FeatureTrace.Timeout = 5 * time.Second
	}
	if cfg.Metrics.Interval <= 0 {
		cfg.Metrics.Interval = defaultMetricsEvery
	}
	if cfg.Metrics.Interval < time.Second {
		cfg.Metrics.Interval = time.Second
	}
	if cfg.Metrics.MaxSeries <= 0 {
		cfg.Metrics.MaxSeries = defaultMaxSeries
	}
	if cfg.Metrics.AppMaxSeries <= 0 {
		cfg.Metrics.AppMaxSeries = defaultAppMaxSeries
	}
	for i := range cfg.Metrics.Scrape {
		cfg.Metrics.Scrape[i].applyDefaults()
	}
}

// Load reads YAML from path, FEATURETRACE_AGENT_CONFIG, or ./featuretrace-agent.yaml.
// A missing file returns DefaultConfig. Environment variables override the
// file, so a container can be configured without mounting one:
//
//	FEATURETRACE_AGENT_LISTEN        OTLP/HTTP listen address
//	FEATURETRACE_AGENT_GRPC_LISTEN   OTLP/gRPC listen address, or off
//	FEATURETRACE_AGENT_UPSTREAM      OTLP destination
//	FEATURETRACE_AGENT_HEADERS       name=value,name=value sent to the upstream
//	FEATURETRACE_AGENT_ENDPOINT      FeatureTrace ingest host:port
//	FEATURETRACE_AGENT_API_KEY       FeatureTrace ingest API key (ftk_...)
//	FEATURETRACE_AGENT_INSECURE      true to send to FeatureTrace without TLS
//	FEATURETRACE_AGENT_DOCKER        true to tail labelled containers
//	FEATURETRACE_AGENT_KUBERNETES    true to tail pod logs on this node
//	FEATURETRACE_AGENT_DRY_RUN       true to export everything and only count
//	FEATURETRACE_AGENT_METRICS       false to stop sending metrics
//	FEATURETRACE_AGENT_SCRAPE        job=host:port,job=host:port to read Prometheus endpoints
//	FEATURETRACE_AGENT_POLICY_PULL   false to keep this file's policies only
//	FEATURETRACE_AGENT_POLICY_CACHE  file for the last policy from FeatureTrace
//	FEATURETRACE_AGENT_LABELS        name=value,name=value shown in the fleet view
func Load(path string) (Config, error) {
	cfg := DefaultConfig()
	if path == "" {
		path = os.Getenv("FEATURETRACE_AGENT_CONFIG")
	}
	if path == "" {
		path = "featuretrace-agent.yaml"
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return Config{}, fmt.Errorf("read config %s: %w", path, err)
		}
	} else if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}

	cfg.applyDefaults()
	if len(cfg.Policy.Rules) == 0 && !policyKeyPresent(data) {
		cfg.Policy = DefaultPolicy()
	}
	if s := cfg.Kubernetes.Select; s != "annotated" && s != "all" {
		return Config{}, fmt.Errorf("kubernetes.select: %q is not annotated or all", s)
	}
	if err := cfg.Features.validate(); err != nil {
		return Config{}, err
	}

	if v := os.Getenv("FEATURETRACE_AGENT_LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("FEATURETRACE_AGENT_GRPC_LISTEN"); v != "" {
		cfg.GRPCListen = v
	}
	if v := os.Getenv("FEATURETRACE_AGENT_UPSTREAM"); v != "" {
		cfg.Upstream = v
	}
	if v := os.Getenv("FEATURETRACE_AGENT_ENDPOINT"); v != "" {
		cfg.FeatureTrace.Endpoint = v
	}
	if v := os.Getenv("FEATURETRACE_AGENT_API_KEY"); v != "" {
		cfg.FeatureTrace.APIKey = strings.TrimSpace(v)
	}
	if err := envBool("FEATURETRACE_AGENT_INSECURE", &cfg.FeatureTrace.Insecure); err != nil {
		return Config{}, err
	}
	if v := os.Getenv("FEATURETRACE_AGENT_HEADERS"); v != "" {
		if cfg.Headers == nil {
			cfg.Headers = map[string]string{}
		}
		for _, pair := range strings.Split(v, ",") {
			name, value, ok := strings.Cut(pair, "=")
			if !ok || strings.TrimSpace(name) == "" {
				return Config{}, fmt.Errorf("FEATURETRACE_AGENT_HEADERS: %q is not name=value", pair)
			}
			cfg.Headers[strings.TrimSpace(name)] = strings.TrimSpace(value)
		}
	}
	if err := envBool("FEATURETRACE_AGENT_DOCKER", &cfg.Docker.Enabled); err != nil {
		return Config{}, err
	}
	if err := envBool("FEATURETRACE_AGENT_KUBERNETES", &cfg.Kubernetes.Enabled); err != nil {
		return Config{}, err
	}
	if err := envBool("FEATURETRACE_AGENT_DRY_RUN", &cfg.DryRun); err != nil {
		return Config{}, err
	}
	if err := envOptBool("FEATURETRACE_AGENT_METRICS", &cfg.Metrics.Enabled); err != nil {
		return Config{}, err
	}
	if v := os.Getenv("FEATURETRACE_AGENT_SCRAPE"); v != "" {
		jobs, err := parseScrapeList(v)
		if err != nil {
			return Config{}, err
		}
		cfg.Metrics.Scrape = jobs
		cfg.applyDefaults()
	}
	for _, job := range cfg.Metrics.Scrape {
		if err := job.validate(); err != nil {
			return Config{}, err
		}
	}
	if err := envOptBool("FEATURETRACE_AGENT_POLICY_PULL", &cfg.FeatureTrace.PolicyPull); err != nil {
		return Config{}, err
	}
	if v := os.Getenv("FEATURETRACE_AGENT_POLICY_CACHE"); v != "" {
		cfg.FeatureTrace.PolicyCache = v
	}
	if v := os.Getenv("FEATURETRACE_AGENT_LABELS"); v != "" {
		if cfg.Labels == nil {
			cfg.Labels = map[string]string{}
		}
		for _, pair := range strings.Split(v, ",") {
			name, value, ok := strings.Cut(pair, "=")
			if !ok || strings.TrimSpace(name) == "" {
				return Config{}, fmt.Errorf("FEATURETRACE_AGENT_LABELS: %q is not name=value", pair)
			}
			cfg.Labels[strings.TrimSpace(name)] = strings.TrimSpace(value)
		}
	}
	return cfg, nil
}

func envOptBool(name string, dst **bool) error {
	if os.Getenv(name) == "" {
		return nil
	}
	var b bool
	if err := envBool(name, &b); err != nil {
		return err
	}
	*dst = &b
	return nil
}

func envBool(name string, dst *bool) error {
	v := os.Getenv(name)
	if v == "" {
		return nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fmt.Errorf("%s: %q is not true or false", name, v)
	}
	*dst = b
	return nil
}

// policyKeyPresent reports whether the file explicitly set policies, including
// an empty list. An empty list drops everything that is not matched, which is
// different from omitting the key.
func policyKeyPresent(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	var raw map[string]any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return false
	}
	_, ok := raw["policies"]
	return ok
}
