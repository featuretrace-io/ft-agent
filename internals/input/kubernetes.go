package input

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultPodLogRoot = "/var/log/pods"

	// podAnnotation opts a pod in (select: annotated) or out (select: all):
	//
	//	metadata:
	//	  annotations:
	//	    featuretrace.io/enabled: "true"
	podAnnotation = "featuretrace.io/enabled"

	// maxPartialLine bounds a log line the runtime split into pieces.
	maxPartialLine = 1 << 20
)

// PodInfo is what the source needs to know about a pod beyond its log path.
type PodInfo struct {
	Labels      map[string]string
	Annotations map[string]string
}

// PodLister returns the pods on this node, keyed by "namespace/name".
type PodLister interface {
	ListPods(ctx context.Context) (map[string]PodInfo, error)
}

// KubernetesInput tails the pod log files the kubelet keeps on every node:
//
//	/var/log/pods/<namespace>_<pod>_<uid>/<container>/<restart>.log
//
// Run it as a DaemonSet with that directory mounted read-only. The namespace,
// pod and container come from the path. Annotations and labels come from the
// Kubernetes API, which is asked only for the pods of this node.
type KubernetesInput struct {
	LogRoot      string
	ScanInterval time.Duration

	// All tails every pod except those annotated featuretrace.io/enabled=false.
	// Otherwise only pods annotated featuretrace.io/enabled=true are tailed.
	All               bool
	Namespaces        []string
	ExcludeNamespaces []string

	// Pods is the pod metadata source. Nil means the in-cluster API.
	Pods PodLister
	// NodeName and SelfPod default to $NODE_NAME and the host name.
	NodeName string
	SelfPod  string
}

// Start satisfies the Input interface.
func (k *KubernetesInput) Start(ctx context.Context, out chan<- RawLog) error {
	root := k.LogRoot
	if root == "" {
		root = defaultPodLogRoot
	}
	interval := k.ScanInterval
	if interval <= 0 {
		interval = defaultDockerScanInterval
	}
	if k.NodeName == "" {
		k.NodeName = os.Getenv("NODE_NAME")
	}
	if k.SelfPod == "" {
		k.SelfPod, _ = os.Hostname()
	}
	if _, err := os.ReadDir(root); err != nil {
		return err
	}
	if k.Pods == nil {
		pods, err := newInClusterPods(k.NodeName)
		switch {
		case err == nil:
			k.Pods = pods
		case k.All:
			log.Printf("[kubernetes-input] no Kubernetes API (%v): tailing by path only, annotations and labels are not read", err)
		default:
			return fmt.Errorf("select: annotated needs the Kubernetes API to read pod annotations: %w", err)
		}
	}

	w := &podWatcher{
		k:       k,
		root:    root,
		out:     out,
		tailers: map[string]context.CancelFunc{},
		noted:   map[string]bool{},
		exited:  make(chan string),
	}
	w.scan(ctx, false)
	if len(w.tailers) == 0 {
		log.Printf("[kubernetes-input] no pod to tail under %s yet, rescanning every %s", root, interval)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.scan(ctx, true)
		case path := <-w.exited:
			delete(w.tailers, path)
		case <-ctx.Done():
			w.wg.Wait()
			return ctx.Err()
		}
	}
}

// podWatcher keeps one tailer per log file. Its maps are only touched from
// the Start goroutine.
type podWatcher struct {
	k       *KubernetesInput
	root    string
	out     chan<- RawLog
	tailers map[string]context.CancelFunc // by log file path
	noted   map[string]bool               // pod directories already logged
	exited  chan string
	wg      sync.WaitGroup
}

var containerLogName = regexp.MustCompile(`^\d+\.log$`)

func (w *podWatcher) scan(ctx context.Context, fromStart bool) {
	var pods map[string]PodInfo
	if w.k.Pods != nil {
		listed, err := w.k.Pods.ListPods(ctx)
		if err != nil {
			// Keep what is being tailed. Deciding with no metadata would
			// stop every tailer in annotated mode.
			log.Printf("[kubernetes-input] cannot list pods, keeping the current set: %v", err)
			return
		}
		pods = listed
	}

	dirs, err := os.ReadDir(w.root)
	if err != nil {
		log.Printf("[kubernetes-input] cannot scan %s: %v", w.root, err)
		return
	}

	wanted := map[string]podFile{}
	present := map[string]bool{}
	for _, dir := range dirs {
		namespace, pod, uid, ok := splitPodDir(dir.Name())
		if !ok || !dir.IsDir() {
			continue
		}
		present[dir.Name()] = true
		info := pods[namespace+"/"+pod]
		tail, why := w.k.wants(namespace, pod, info)
		if !w.noted[dir.Name()] {
			w.noted[dir.Name()] = true
			if !tail {
				log.Printf("[kubernetes-input] skipping %s/%s (%s)", namespace, pod, why)
			}
		}
		if !tail {
			continue
		}
		for _, file := range containerLogs(filepath.Join(w.root, dir.Name())) {
			file.namespace, file.pod, file.uid, file.info = namespace, pod, uid, info
			wanted[file.path] = file
		}
	}
	for name := range w.noted {
		if !present[name] {
			delete(w.noted, name)
		}
	}

	for path, stop := range w.tailers {
		if _, ok := wanted[path]; !ok {
			stop()
			delete(w.tailers, path)
		}
	}
	for path, file := range wanted {
		if _, ok := w.tailers[path]; !ok {
			w.startTailer(ctx, file, fromStart)
		}
	}
}

// podOptIn reads the opt-in annotation. The first match wins, so the current
// name overrides a pod that still carries counternoise.enabled or
// feature-trace.enabled.
func podOptIn(annotations map[string]string) (string, bool) {
	for _, key := range []string{podAnnotation, "counternoise.enabled", "feature-trace.enabled"} {
		if value, ok := annotations[key]; ok {
			return value, true
		}
	}
	return "", false
}

// wants reports whether a pod is tailed, and why not when it is not.
func (k *KubernetesInput) wants(namespace, pod string, info PodInfo) (bool, string) {
	for _, excluded := range k.ExcludeNamespaces {
		if namespace == excluded {
			return false, "namespace is excluded"
		}
	}
	if len(k.Namespaces) > 0 {
		listed := false
		for _, ns := range k.Namespaces {
			listed = listed || ns == namespace
		}
		if !listed {
			return false, "namespace is not listed"
		}
	}
	if pod == k.SelfPod {
		return false, "this is the agent"
	}
	annotation, set := podOptIn(info.Annotations)
	enabled, _ := strconv.ParseBool(annotation)
	switch {
	case set && !enabled:
		return false, podAnnotation + " is not true"
	case k.All || enabled:
		return true, ""
	default:
		return false, "no " + podAnnotation + "=true annotation"
	}
}

type podFile struct {
	path      string
	container string
	namespace string
	pod       string
	uid       string
	info      PodInfo
}

// containerLogs lists the current log file of every container of a pod, and
// of every restart of it. Rotated files (0.log.20261111-120000) are skipped:
// the tailer already read them while they were 0.log.
func containerLogs(podDir string) []podFile {
	containers, err := os.ReadDir(podDir)
	if err != nil {
		return nil
	}
	var out []podFile
	for _, c := range containers {
		if !c.IsDir() {
			continue
		}
		files, err := os.ReadDir(filepath.Join(podDir, c.Name()))
		if err != nil {
			continue
		}
		for _, f := range files {
			if containerLogName.MatchString(f.Name()) {
				out = append(out, podFile{path: filepath.Join(podDir, c.Name(), f.Name()), container: c.Name()})
			}
		}
	}
	return out
}

// splitPodDir parses "<namespace>_<pod>_<uid>". Neither a namespace nor a
// pod name can contain an underscore.
func splitPodDir(name string) (namespace, pod, uid string, ok bool) {
	parts := strings.Split(name, "_")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

func (w *podWatcher) startTailer(ctx context.Context, file podFile, fromStart bool) {
	tailCtx, stop := context.WithCancel(ctx)
	w.tailers[file.path] = stop

	template := RawLog{
		ContainerName: file.container,
		Service:       serviceOf(file),
		Resource: map[string]string{
			"k8s.namespace.name": file.namespace,
			"k8s.pod.name":       file.pod,
			"k8s.pod.uid":        file.uid,
			"k8s.container.name": file.container,
		},
	}
	if w.k.NodeName != "" {
		template.Resource["k8s.node.name"] = w.k.NodeName
		template.Resource["host.name"] = w.k.NodeName
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		defer stop()

		log.Printf("[kubernetes-input] tailing %s/%s %s (%s)", file.namespace, file.pod, file.container, file.path)
		var partial []byte
		err := tailLines(tailCtx, file.path, fromStart, func(line []byte) error {
			raw := template
			entry, ok := parseCRI(line)
			if !ok {
				// Not the CRI format: a node still on Docker's json-file
				// driver. The parser unwraps that envelope itself.
				raw.Data = line
				return send(tailCtx, w.out, raw)
			}
			if len(partial)+len(entry.content) > maxPartialLine {
				entry.full = true
			}
			if !entry.full {
				partial = append(partial, entry.content...)
				return nil
			}
			raw.Data = entry.content
			if len(partial) > 0 {
				raw.Data = append(partial, entry.content...)
				partial = nil
			}
			raw.Unwrapped, raw.Stream, raw.Time = true, entry.stream, entry.time
			return send(tailCtx, w.out, raw)
		})
		if err != nil && tailCtx.Err() == nil {
			log.Printf("[kubernetes-input] tail stopped for %s: %v", file.path, err)
		}

		select {
		case w.exited <- file.path:
		case <-ctx.Done():
		}
	}()
}

// serviceOf is the service name used when a log line does not name one: the
// app label, as Kubernetes recommends it or as most charts still write it,
// then the container name.
func serviceOf(file podFile) string {
	for _, label := range []string{"app.kubernetes.io/name", "app"} {
		if v := file.info.Labels[label]; v != "" {
			return v
		}
	}
	return file.container
}

type criEntry struct {
	time    time.Time
	stream  string
	full    bool // false when the runtime split the line and more follows
	content []byte
}

// parseCRI reads one line of the container runtime log format:
//
//	2026-11-11T22:00:00.123456789Z stdout F the line the container wrote
//
// The third field is F for a full line and P for a piece of a long one.
func parseCRI(line []byte) (criEntry, bool) {
	line = bytes.TrimRight(line, "\r\n")
	fields := bytes.SplitN(line, []byte(" "), 4)
	if len(fields) < 3 {
		return criEntry{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, string(fields[0]))
	if err != nil {
		return criEntry{}, false
	}
	stream := string(fields[1])
	if stream != "stdout" && stream != "stderr" {
		return criEntry{}, false
	}
	tag := string(fields[2])
	if tag != "F" && tag != "P" {
		return criEntry{}, false
	}
	entry := criEntry{time: at, stream: stream, full: tag == "F"}
	if len(fields) == 4 {
		entry.content = fields[3]
	}
	return entry, true
}
