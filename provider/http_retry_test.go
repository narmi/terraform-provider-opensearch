package provider

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

// flakyCluster answers the given calls to each "METHOD path" with a 503.
type flakyCluster struct {
	mu     sync.Mutex
	fail   map[string]calls
	seen   map[string]int
	bodies []string
}

type calls struct{ first, last int }

func (f *flakyCluster) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.Method + " " + req.URL.Path
	f.seen[key]++
	if req.Method == http.MethodPut {
		body, _ := io.ReadAll(req.Body)
		f.bodies = append(f.bodies, string(body))
	}
	if fail := f.fail[key]; f.seen[key] >= fail.first && f.seen[key] <= fail.last {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch {
	case req.URL.Path == "/":
		_, _ = io.WriteString(w, `{"version":{"number":"3.9.0","distribution":"opensearch"}}`)
	case req.Method == http.MethodGet:
		_, _ = io.WriteString(w, `{"reader":{"cluster_permissions":[],"index_permissions":[],"tenant_permissions":[]}}`)
	default:
		_, _ = io.WriteString(w, `{"status":"OK"}`)
	}
}

func newFlakyCluster(t *testing.T, fail map[string]calls) (*flakyCluster, *ProviderConf) {
	t.Helper()
	cluster := &flakyCluster{fail: fail, seen: map[string]int{}}
	server := httptest.NewServer(cluster)
	t.Cleanup(server.Close)
	parsed, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return cluster, &ProviderConf{rawUrl: server.URL, parsedUrl: parsed, healthchecking: true, pingTimeoutSeconds: 5}
}

func TestRoleCreateSurvivesUnavailableCluster(t *testing.T) {
	const role = "/_plugins/_security/api/roles/reader"
	for name, fail := range map[string]map[string]calls{
		"health check": {"HEAD /": {2, 2}},
		"version ping": {"GET /": {1, 1}},
		"write":        {"PUT " + role: {1, 2}},
		"read back":    {"GET " + role: {1, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, conf := newFlakyCluster(t, fail)
			r := resourceOpenSearchRole()
			d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{"role_name": "reader"})
			if err := resourceOpensearchOpenDistroRoleCreate(d, conf); err != nil {
				t.Fatalf("create failed: %v", err)
			}
			for _, body := range cluster.bodies {
				if body == "" || body != cluster.bodies[0] {
					t.Fatalf("retried write changed its body: %q", cluster.bodies)
				}
			}
		})
	}
}

func TestRetryUnavailable(t *testing.T) {
	for _, tc := range []struct {
		method   string
		failures int
		status   int
		requests int
	}{
		{http.MethodPut, 3, http.StatusOK, 4},
		{http.MethodPut, 100, http.StatusServiceUnavailable, unavailableRetries + 1},
		{http.MethodPost, 1, http.StatusServiceUnavailable, 1},
	} {
		cluster, conf := newFlakyCluster(t, map[string]calls{tc.method + " /x": {1, tc.failures}})
		var slept time.Duration
		client := &http.Client{Transport: retryUnavailable{
			rt:    http.DefaultTransport,
			sleep: func(_ *http.Request, d time.Duration) error { slept += d; return nil },
		}}
		req, _ := http.NewRequest(tc.method, conf.rawUrl+"/x", strings.NewReader("{}"))
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status || cluster.seen[tc.method+" /x"] != tc.requests {
			t.Errorf("%s with %d failures: status %d after %d requests, want %d after %d",
				tc.method, tc.failures, res.StatusCode, cluster.seen[tc.method+" /x"], tc.status, tc.requests)
		}
		if slept > 30*time.Second {
			t.Errorf("%s waited %s in total", tc.method, slept)
		}
	}
}
