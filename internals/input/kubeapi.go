package input

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// serviceAccountDir is where Kubernetes mounts a pod's API credentials.
const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// apiPods lists pods through the Kubernetes API with the pod's own service
// account. It needs one permission: list pods.
type apiPods struct {
	base      string
	tokenPath string
	node      string
	client    *http.Client
}

func newInClusterPods(node string) (*apiPods, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("not running in a pod: KUBERNETES_SERVICE_HOST is not set")
	}
	ca, err := os.ReadFile(filepath.Join(serviceAccountDir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("service account ca.crt holds no certificate")
	}
	if node == "" {
		log.Printf("[kubernetes-input] NODE_NAME is not set: listing the pods of every node")
	}
	return &apiPods{
		base:      "https://" + net.JoinHostPort(host, port),
		tokenPath: filepath.Join(serviceAccountDir, "token"),
		node:      node,
		client: &http.Client{
			Timeout:   15 * time.Second,
			Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}},
		},
	}, nil
}

type podList struct {
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []struct {
		Metadata struct {
			Name        string            `json:"name"`
			Namespace   string            `json:"namespace"`
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	} `json:"items"`
}

// ListPods satisfies PodLister.
func (a *apiPods) ListPods(ctx context.Context) (map[string]PodInfo, error) {
	// The token is rotated on disk, so it is read for every listing.
	token, err := os.ReadFile(a.tokenPath)
	if err != nil {
		return nil, err
	}

	pods := map[string]PodInfo{}
	next := ""
	for {
		query := url.Values{"limit": {"500"}}
		if a.node != "" {
			query.Set("fieldSelector", "spec.nodeName="+a.node)
		}
		if next != "" {
			query.Set("continue", next)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.base+"/api/v1/pods?"+query.Encode(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
		req.Header.Set("Accept", "application/json")

		resp, err := a.client.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("list pods: %s: %s", resp.Status, firstLine(body))
		}
		var page podList
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("list pods: %w", err)
		}
		for _, item := range page.Items {
			m := item.Metadata
			pods[m.Namespace+"/"+m.Name] = PodInfo{Labels: m.Labels, Annotations: m.Annotations}
		}
		if next = page.Metadata.Continue; next == "" {
			return pods, nil
		}
	}
}

func firstLine(body []byte) string {
	s := strings.TrimSpace(string(body))
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}
