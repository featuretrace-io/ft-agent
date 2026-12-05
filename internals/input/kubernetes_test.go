package input

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fakePods map[string]PodInfo

func (f fakePods) ListPods(context.Context) (map[string]PodInfo, error) { return f, nil }

func writeLog(t *testing.T, root, podDir, container, file string, lines ...string) string {
	t.Helper()
	dir := filepath.Join(root, podDir, container)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, file)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, line := range lines {
		if _, err := f.WriteString(line + "\n"); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func collect(t *testing.T, out <-chan RawLog, n int) []RawLog {
	t.Helper()
	var got []RawLog
	timeout := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case raw := <-out:
			got = append(got, raw)
		case <-timeout:
			t.Fatalf("got %d lines, want %d: %+v", len(got), n, got)
		}
	}
	return got
}

func noMore(t *testing.T, out <-chan RawLog) {
	t.Helper()
	select {
	case raw := <-out:
		t.Fatalf("unexpected line from %s: %q", raw.Resource["k8s.pod.name"], raw.Data)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestKubernetesTailsOnlyAnnotatedPods(t *testing.T) {
	root := t.TempDir()
	const at = "2026-11-11T22:00:00.123456789Z"
	writeLog(t, root, "prod_shop-7d9f_uid-1", "api", "0.log")
	writeLog(t, root, "prod_quiet-55c4_uid-2", "api", "0.log")
	writeLog(t, root, "kube-system_coredns-1_uid-3", "coredns", "0.log")
	writeLog(t, root, "prod_featuretrace-agent-x_uid-4", "featuretrace-agent", "0.log")

	on := map[string]string{"featuretrace.io/enabled": "true"}
	k := &KubernetesInput{
		LogRoot:           root,
		ScanInterval:      20 * time.Millisecond,
		ExcludeNamespaces: []string{"kube-system"},
		NodeName:          "node-a",
		SelfPod:           "featuretrace-agent-x",
		Pods: fakePods{
			"prod/shop-7d9f":            {Annotations: on, Labels: map[string]string{"app.kubernetes.io/name": "shop"}},
			"prod/quiet-55c4":           {},
			"kube-system/coredns-1":     {Annotations: on},
			"prod/featuretrace-agent-x": {Annotations: on},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan RawLog, 16)
	done := make(chan error, 1)
	go func() { done <- k.Start(ctx, out) }()
	defer func() {
		cancel()
		<-done
	}()

	// The first scan starts at the end of each file. Write once it is tailing.
	time.Sleep(100 * time.Millisecond)
	writeLog(t, root, "prod_shop-7d9f_uid-1", "api", "0.log",
		at+` stdout F {"level":"info","message":"GET /cart"}`,
		at+` stderr P a very long line, `,
		at+` stderr F split in two by the runtime`,
	)
	writeLog(t, root, "prod_quiet-55c4_uid-2", "api", "0.log", at+" stdout F not annotated")
	writeLog(t, root, "kube-system_coredns-1_uid-3", "coredns", "0.log", at+" stdout F excluded namespace")
	writeLog(t, root, "prod_featuretrace-agent-x_uid-4", "featuretrace-agent", "0.log", at+" stdout F FeatureTrace Agent itself")

	got := collect(t, out, 2)
	first, second := got[0], got[1]
	if string(first.Data) != `{"level":"info","message":"GET /cart"}` || first.Stream != "stdout" || !first.Unwrapped {
		t.Fatalf("first %+v", first)
	}
	if first.Time.Format(time.RFC3339Nano) != at {
		t.Fatalf("time %s", first.Time)
	}
	if string(second.Data) != "a very long line, split in two by the runtime" || second.Stream != "stderr" {
		t.Fatalf("partial lines were not joined: %q", second.Data)
	}
	if first.Service != "shop" || first.ContainerName != "api" {
		t.Fatalf("service %q container %q", first.Service, first.ContainerName)
	}
	want := map[string]string{
		"k8s.namespace.name": "prod", "k8s.pod.name": "shop-7d9f", "k8s.pod.uid": "uid-1",
		"k8s.container.name": "api", "k8s.node.name": "node-a", "host.name": "node-a",
	}
	for key, value := range want {
		if first.Resource[key] != value {
			t.Errorf("resource %s = %q, want %q", key, first.Resource[key], value)
		}
	}
	noMore(t, out)

	// The container restarts: the kubelet starts 1.log. It is read from its
	// first line, and the old file is still followed.
	writeLog(t, root, "prod_shop-7d9f_uid-1", "api", "1.log", at+" stdout F back after a restart")
	if got := collect(t, out, 1); string(got[0].Data) != "back after a restart" {
		t.Fatalf("restart log %q", got[0].Data)
	}
}

func TestKubernetesSelectAllHonoursOptOut(t *testing.T) {
	k := &KubernetesInput{All: true, SelfPod: "featuretrace-agent-x", ExcludeNamespaces: []string{"kube-system"}}
	cases := []struct {
		namespace, pod string
		info           PodInfo
		want           bool
	}{
		{"prod", "shop", PodInfo{}, true},
		{"prod", "noisy", PodInfo{Annotations: map[string]string{"featuretrace.io/enabled": "false"}}, false},
		{"kube-system", "coredns", PodInfo{}, false},
		{"prod", "featuretrace-agent-x", PodInfo{}, false},
	}
	for _, c := range cases {
		if got, why := k.wants(c.namespace, c.pod, c.info); got != c.want {
			t.Errorf("%s/%s: tailed=%t (%s), want %t", c.namespace, c.pod, got, why, c.want)
		}
	}

	only := &KubernetesInput{All: true, Namespaces: []string{"prod"}}
	if got, _ := only.wants("staging", "shop", PodInfo{}); got {
		t.Error("a namespace outside the list was tailed")
	}
}

func TestAnnotatedSelectionNeedsTheAPI(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	k := &KubernetesInput{LogRoot: t.TempDir()}
	if err := k.Start(context.Background(), make(chan RawLog)); err == nil {
		t.Fatal("annotated selection with no API must fail, not tail nothing in silence")
	}
}

func TestParseCRIRejectsOtherFormats(t *testing.T) {
	for _, line := range []string{
		`{"log":"hello\n","stream":"stdout","time":"2026-11-11T22:00:00Z"}`,
		"plain text with no timestamp",
		"2026-11-11T22:00:00Z stdout X bad tag",
		"2026-11-11T22:00:00Z console F bad stream",
	} {
		if _, ok := parseCRI([]byte(line)); ok {
			t.Errorf("parsed %q as CRI", line)
		}
	}
	entry, ok := parseCRI([]byte("2026-11-11T22:00:00Z stdout F \n"))
	if !ok || !entry.full || len(entry.content) != 0 {
		t.Errorf("an empty line is still a line: %+v %t", entry, ok)
	}
}

func TestAPIPodsListsThisNodeAndFollowsPages(t *testing.T) {
	var queries []string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		if r.Header.Get("Authorization") != "Bearer sa-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get("fieldSelector") != "spec.nodeName=node-a" {
			http.Error(w, "missing node selector", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("continue") == "" {
			w.Write([]byte(`{"metadata":{"continue":"page-2"},"items":[{"metadata":{"name":"shop","namespace":"prod","annotations":{"featuretrace.io/enabled":"true"}}}]}`))
			return
		}
		w.Write([]byte(`{"metadata":{},"items":[{"metadata":{"name":"cart","namespace":"prod","labels":{"app":"cart"}}}]}`))
	}))
	defer server.Close()

	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("sa-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	api := &apiPods{base: server.URL, tokenPath: tokenPath, node: "node-a", client: server.Client()}

	pods, err := api.ListPods(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(pods) != 2 || len(queries) != 2 {
		t.Fatalf("pods %+v after %d requests", pods, len(queries))
	}
	if pods["prod/shop"].Annotations["featuretrace.io/enabled"] != "true" || pods["prod/cart"].Labels["app"] != "cart" {
		t.Fatalf("pods %+v", pods)
	}

	os.WriteFile(tokenPath, []byte("revoked"), 0o600)
	if _, err := api.ListPods(context.Background()); err == nil {
		t.Fatal("a 401 from the API must be an error")
	}
}
