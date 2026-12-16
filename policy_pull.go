package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "featuretrace.io/agent/internals/ingestpb"
)

// Where the running policy came from.
const (
	// PolicySourceFile: the policies of the config file (or the default).
	PolicySourceFile = "file"
	// PolicySourceBackend: the tenant's policy, pulled from FeatureTrace.
	PolicySourceBackend = "backend"
	// PolicySourceCache: the last policy from FeatureTrace, read from
	// featuretrace.policy_cache at start, until FeatureTrace answers.
	PolicySourceCache = "cache"
)

// Version is the agent's version, shown in FeatureTrace's fleet view. The
// release build sets it: -ldflags "-X featuretrace.io/agent.Version=0.2.0".
var Version = "0.2.0-dev"

// policyClient asks FeatureTrace for the tenant's policy.
type policyClient interface {
	GetPolicy(ctx context.Context, req *pb.GetPolicyRequest) (*pb.GetPolicyResponse, error)
}

const (
	defaultPolicyPoll = 30 * time.Second
	minPolicyPoll     = 5 * time.Second
	// confirmPolicyPull is the pause before reporting a policy just taken.
	confirmPolicyPull = time.Second
)

// pullPolicies asks FeatureTrace for the tenant's policy until ctx ends.
// A newer version replaces the running policy at once (the next decision
// uses it); version 0 means the tenant has none, and the file's policies
// come back. If FeatureTrace cannot be reached, the agent keeps what it
// runs.
func (p *Engine) pullPolicies(ctx context.Context) {
	p.loadPolicyCache()
	wait := defaultPolicyPoll
	failing := false
	for {
		resp, err := p.pullOnce(ctx)
		switch {
		case err == nil:
			if failing {
				log.Printf("featuretrace-agent policy pull works again")
				failing = false
			}
			if s := time.Duration(resp.GetPollIntervalS()) * time.Second; s >= minPolicyPoll {
				wait = s
			}
			// A policy just taken: report it at once, so FeatureTrace's
			// fleet view does not lag a poll behind. Not after a refused
			// one, which would come back every time.
			if resp.GetChanged() && p.PolicyVersion() == resp.GetVersion() {
				select {
				case <-ctx.Done():
					return
				case <-time.After(confirmPolicyPull):
				}
				continue
			}
		case status.Code(err) == codes.Unimplemented:
			log.Printf("featuretrace-agent: this FeatureTrace backend does not serve policies; running the file's policies")
			return
		case ctx.Err() != nil:
			return
		default:
			if !failing {
				log.Printf("featuretrace-agent policy pull: %v; keeping the %s policy (version %d)", err, p.PolicySource(), p.PolicyVersion())
				failing = true
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (p *Engine) pullOnce(ctx context.Context) (*pb.GetPolicyResponse, error) {
	p.mu.Lock()
	known := uint64(0)
	if p.policySource != PolicySourceFile {
		known = p.policyVersion
	}
	req := &pb.GetPolicyRequest{KnownVersion: known, Agent: p.agentInfoLocked()}
	p.mu.Unlock()

	callCtx, cancel := context.WithTimeout(ctx, p.cfg.FeatureTrace.Timeout)
	defer cancel()
	resp, err := p.policies.GetPolicy(callCtx, req)
	if err != nil {
		return nil, err
	}
	p.applyPulled(resp)
	return resp, nil
}

// applyPulled acts on FeatureTrace's answer.
func (p *Engine) applyPulled(resp *pb.GetPolicyResponse) {
	if !resp.GetChanged() {
		p.mu.Lock()
		if p.policySource == PolicySourceCache && resp.GetVersion() == p.policyVersion {
			p.policySource = PolicySourceBackend // the cache was current
		}
		p.mu.Unlock()
		return
	}
	if resp.GetVersion() == 0 {
		p.setPolicy(p.filePolicy, PolicySourceFile, 0)
		p.removePolicyCache()
		return
	}
	policy := policyFromRules(resp.GetRules())
	if err := policy.Validate(); err != nil {
		log.Printf("featuretrace-agent: policy version %d from FeatureTrace is invalid (%v); keeping the %s policy", resp.GetVersion(), err, p.PolicySource())
		return
	}
	p.setPolicy(policy, PolicySourceBackend, resp.GetVersion())
	p.savePolicyCache(resp.GetVersion(), policy)
}

// setPolicy swaps the running policy. Traces decided from now on use it.
func (p *Engine) setPolicy(policy Policy, source string, version uint64) {
	p.mu.Lock()
	changed := p.policySource != source || p.policyVersion != version
	p.cfg.Policy = policy
	p.policySource = source
	p.policyVersion = version
	p.mu.Unlock()
	if changed {
		log.Printf("featuretrace-agent policy now %s version %d: %s", source, version, describePolicy(policy))
	}
}

// PolicySource is where the running policy came from.
func (p *Engine) PolicySource() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.policySource
}

// PolicyVersion is the FeatureTrace version of the running policy, 0 for
// the file's.
func (p *Engine) PolicyVersion() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.policyVersion
}

func (p *Engine) agentInfoLocked() *pb.AgentInfo {
	host, _ := os.Hostname()
	return &pb.AgentInfo{
		Id:            p.agentID,
		Version:       Version,
		Hostname:      host,
		Labels:        p.cfg.Labels,
		PolicySource:  p.policySource,
		PolicyVersion: p.policyVersion,
		DryRun:        p.cfg.DryRun,
		StartedAtNs:   p.startedAt.UnixNano(),
	}
}

// newAgentID is the host name and a random suffix, new at each start.
func newAgentID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "agent"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return host + "-" + hex.EncodeToString(b)
}

func policyFromRules(rules []*pb.PolicyRule) Policy {
	out := Policy{Rules: make([]Rule, 0, len(rules))}
	for _, r := range rules {
		out.Rules = append(out.Rules, Rule{
			Name:      r.GetName(),
			Type:      r.GetType(),
			Threshold: time.Duration(r.GetThresholdMs()) * time.Millisecond,
			Key:       r.GetKey(),
			Values:    r.GetValues(),
			Rate:      r.GetRate(),
		})
	}
	return out
}

// Validate refuses a policy the agent should not run: no rules (which would
// drop everything), an unknown rule type, or a rule missing what it needs.
func (pol Policy) Validate() error {
	if len(pol.Rules) == 0 {
		return fmt.Errorf("no rules")
	}
	for i, r := range pol.Rules {
		switch strings.ToLower(strings.TrimSpace(r.Type)) {
		case RuleError:
		case RuleLatency:
			if r.Threshold <= 0 {
				return fmt.Errorf("rule %d (%s): latency needs a threshold", i+1, r.Name)
			}
		case RuleAttribute:
			if strings.TrimSpace(r.Key) == "" {
				return fmt.Errorf("rule %d (%s): attribute needs a key", i+1, r.Name)
			}
		case RuleSample:
			if r.Rate < 0 || r.Rate > 1 {
				return fmt.Errorf("rule %d (%s): rate must be 0 to 1", i+1, r.Name)
			}
		default:
			return fmt.Errorf("rule %d (%s): unknown type %q", i+1, r.Name, r.Type)
		}
	}
	return nil
}

func describePolicy(pol Policy) string {
	parts := make([]string, len(pol.Rules))
	for i, r := range pol.Rules {
		parts[i] = r.Name + ":" + r.Type
	}
	return strings.Join(parts, ", ")
}

// ── Last good policy on disk ────────────────────────────────────────

type policyCache struct {
	Version uint64 `json:"version"`
	Rules   []Rule `json:"rules"`
}

func (p *Engine) loadPolicyCache() {
	path := p.cfg.FeatureTrace.PolicyCache
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("featuretrace-agent policy cache %s: %v", path, err)
		}
		return
	}
	var c policyCache
	if err := json.Unmarshal(data, &c); err != nil || c.Version == 0 {
		log.Printf("featuretrace-agent policy cache %s is unreadable; ignored", path)
		return
	}
	policy := Policy{Rules: c.Rules}
	if err := policy.Validate(); err != nil {
		log.Printf("featuretrace-agent policy cache %s: %v; ignored", path, err)
		return
	}
	p.setPolicy(policy, PolicySourceCache, c.Version)
}

func (p *Engine) savePolicyCache(version uint64, policy Policy) {
	path := p.cfg.FeatureTrace.PolicyCache
	if path == "" {
		return
	}
	data, _ := json.MarshalIndent(policyCache{Version: version, Rules: policy.Rules}, "", "  ")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		log.Printf("featuretrace-agent policy cache: %v", err)
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		log.Printf("featuretrace-agent policy cache: %v", err)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		log.Printf("featuretrace-agent policy cache: %v", err)
	}
}

func (p *Engine) removePolicyCache() {
	if path := p.cfg.FeatureTrace.PolicyCache; path != "" {
		_ = os.Remove(path)
	}
}
