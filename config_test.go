package agent

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadExamplePolicy(t *testing.T) {
	cfg, err := Load("config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != ":4318" || cfg.DecisionWait.String() != "10s" || cfg.FinishGrace.String() != "1s" {
		t.Fatalf("listen %s wait %s grace %s", cfg.Listen, cfg.DecisionWait, cfg.FinishGrace)
	}
	if cfg.Docker.Enabled || cfg.DryRun || cfg.Upstream != "" || cfg.FeatureTrace.Endpoint != "" {
		t.Fatalf("the shipped config must start with no source or destination switched on: %+v", cfg)
	}
	if len(cfg.Policy.Rules) != 3 {
		t.Fatalf("rules %+v", cfg.Policy.Rules)
	}
	if cfg.Policy.Rules[0].Type != RuleError || cfg.Policy.Rules[2].Rate != 0.05 {
		t.Fatalf("rules %+v", cfg.Policy.Rules)
	}
}

func TestEveryExampleLoads(t *testing.T) {
	files, err := filepath.Glob("examples/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("examples: %v %v", files, err)
	}
	for _, file := range files {
		cfg, err := Load(file)
		if err != nil {
			t.Errorf("%s: %v", file, err)
			continue
		}
		if cfg.Upstream == "" && cfg.FeatureTrace.Endpoint == "" {
			t.Errorf("%s has no destination", file)
		}
	}
}

func TestEnvironmentOverridesTheFile(t *testing.T) {
	t.Setenv("FEATURETRACE_AGENT_UPSTREAM", "https://otlp.example.com")
	t.Setenv("FEATURETRACE_AGENT_HEADERS", "dd-api-key=abc, x-team = payments")
	t.Setenv("FEATURETRACE_AGENT_ENDPOINT", "ingest:50051")
	t.Setenv("FEATURETRACE_AGENT_API_KEY", " ftk_7k2m9q4x8p1a_0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg\n")
	t.Setenv("FEATURETRACE_AGENT_INSECURE", "true")
	t.Setenv("FEATURETRACE_AGENT_DOCKER", "true")
	t.Setenv("FEATURETRACE_AGENT_DRY_RUN", "true")

	cfg, err := Load("config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Upstream != "https://otlp.example.com" || cfg.FeatureTrace.Endpoint != "ingest:50051" {
		t.Fatalf("destinations %+v", cfg)
	}
	if cfg.FeatureTrace.APIKey != "ftk_7k2m9q4x8p1a_0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg" || !cfg.FeatureTrace.Insecure {
		t.Fatalf("featuretrace %+v", cfg.FeatureTrace)
	}
	if cfg.Headers["dd-api-key"] != "abc" || cfg.Headers["x-team"] != "payments" {
		t.Fatalf("headers %+v", cfg.Headers)
	}
	if !cfg.Docker.Enabled || !cfg.DryRun {
		t.Fatalf("switches %+v", cfg)
	}

	t.Setenv("FEATURETRACE_AGENT_DRY_RUN", "maybe")
	if _, err := Load("config.yaml"); err == nil {
		t.Fatal("a dry-run value that is not a boolean must be an error, not a silent false")
	}
}

func TestKubernetesSelectIsValidated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "featuretrace-agent.yaml")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write("kubernetes:\n  enabled: true\n")
	cfg, err := Load(path)
	if err != nil || cfg.Kubernetes.Select != "annotated" {
		t.Fatalf("default select %q, err %v", cfg.Kubernetes.Select, err)
	}
	if cfg.GRPCListen != ":4317" || cfg.ExportQueueMB != 64 {
		t.Fatalf("defaults: grpc %q queue %d", cfg.GRPCListen, cfg.ExportQueueMB)
	}

	write("kubernetes:\n  enabled: true\n  select: everything\n")
	if _, err := Load(path); err == nil {
		t.Fatal("an unknown select must be an error, not a silent fallback")
	}
}
