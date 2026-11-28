package runpod

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func TestV2PagesAllOrError(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	fail := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "second" {
			if fail {
				w.WriteHeader(503)
				_, _ = w.Write([]byte(`{"title":"Service Unavailable","status":503,"detail":"try later"}`))
				return
			}
			_, _ = w.Write([]byte(`{"pods":[{"id":"b"}],"pagination":{"nextCursor":null,"hasNextPage":false}}`))
			return
		}
		_, _ = w.Write([]byte(`{"pods":[{"id":"a"}],"pagination":{"nextCursor":"second","hasNextPage":true}}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	items, err := v2Pages(context.Background(), "pods", "pods")
	if err != nil || len(items) != 2 || items[1]["id"] != "b" {
		t.Fatalf("full pages = %v, %v", items, err)
	}
	fail = true
	items, err = v2Pages(context.Background(), "pods", "pods")
	if items != nil || err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("partial pages = %v, %v", items, err)
	}
}

// The cleanup path must never use an incomplete page set to decide a pod
// has disappeared. A 404 from DELETE, in contrast, confirms absence.
func TestV2PagesRejectsIncompletePagination(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"pods":[{"id":"a"}],"pagination":{"nextCursor":null}}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	items, err := v2Pages(context.Background(), "pods", "pods")
	if items != nil || err == nil || !strings.Contains(err.Error(), "hasNextPage") {
		t.Fatalf("missing completion marker = %v, %v", items, err)
	}
}

func TestV2CleanupInventoryAndDelete(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	fail := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/pods" && r.URL.Query().Get("cursor") == "":
			_, _ = w.Write([]byte(`{"pods":[{"id":"pod-a","name":"weft/a","status":"RUNNING","cost":0.44,"dataCenterId":"US-KS-2","ssh":{"direct":{"host":"1.2.3.4","port":22000,"username":"root","command":"ssh root@1.2.3.4 -p 22000"}}}],"pagination":{"nextCursor":"second","hasNextPage":true}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/pods" && r.URL.Query().Get("cursor") == "second":
			if fail {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"title":"Service Unavailable","detail":"retry"}`))
				return
			}
			_, _ = w.Write([]byte(`{"pods":[{"id":"pod-b","name":"weft/b","status":"EXITED","cost":0}],"pagination":{"nextCursor":null,"hasNextPage":false}}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/pods/pod-a":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/pods/gone":
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"title":"Not Found","detail":"pod does not exist"}`))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	client := NewCloudClient()
	pods, err := client.ListInstancesForCleanup()
	if err != nil || len(pods) != 2 || pods[0].ProviderID != "pod-a" || pods[0].SSHPort != 22000 || pods[1].ProviderID != "pod-b" {
		t.Fatalf("complete inventory = %+v, %v", pods, err)
	}
	fail = true
	pods, err = client.ListInstancesForCleanup()
	if pods != nil || err == nil {
		t.Fatalf("partial inventory = %+v, %v; want only error", pods, err)
	}
	if err := client.DestroyInstance("pod-a"); err != nil {
		t.Fatalf("delete pod: %v", err)
	}
	if err := client.DestroyInstance("gone"); !errors.Is(err, cloud.ErrInstanceNotFound) {
		t.Fatalf("delete 404 = %v; want confirmed absence", err)
	}
}

func TestV2ShowInstance(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected request %s %s", r.Method, r.Header.Get("Authorization"))
		}
		if r.URL.Path == "/pods/gone" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"title":"Not Found","detail":"gone"}`))
			return
		}
		if r.URL.Path != "/pods/pod-a" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"id":"pod-a","name":"weft/a","status":"RUNNING","cost":0.44,"dataCenterId":"US-KS-2","ssh":{"proxy":null,"direct":{"host":"1.2.3.4","port":22000,"username":"root","command":"ssh root@1.2.3.4 -p 22000"}}}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	client := NewCloudClient()
	inst, err := client.ShowInstance("pod-a")
	if err != nil || inst == nil || inst.ProviderID != "pod-a" || inst.Status != "running" || inst.SSHPort != 22000 || inst.CostPerHour != 0.44 || inst.MachineID != "" {
		t.Fatalf("v2 pod = %+v, %v", inst, err)
	}
	if _, err := client.ShowInstance("gone"); !errors.Is(err, cloud.ErrInstanceNotFound) {
		t.Fatalf("show 404 = %v", err)
	}
}

func TestV2PodStatusMapping(t *testing.T) {
	for _, tc := range []struct {
		raw, normalized string
		terminal        bool
	}{
		{"PROVISIONING", "provisioning", false},
		{"STARTING", "starting", false},
		{"RUNNING", "running", false},
		{"EXITED", "exited", true},
		{"ERROR", "error", true},
		{"TERMINATED", "terminated", true},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			inst := podToInstance(podFromV2(map[string]any{"id": "pod-1", "status": tc.raw}))
			if inst.Status != tc.normalized {
				t.Fatalf("status %q, want %q", inst.Status, tc.normalized)
			}
			terminal := inst.Status == "exited" || inst.Status == "error" || inst.Status == "terminated"
			if terminal != tc.terminal {
				t.Fatalf("terminal %v, want %v", terminal, tc.terminal)
			}
		})
	}
}

func TestV2RetryAfter(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls < 3 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"title":"Too Many Requests","status":429,"detail":"rate limited"}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"pod-1"}`))
	}))
	defer server.Close()
	var pod struct {
		ID string `json:"id"`
	}
	if err := v2RequestTo(context.Background(), server.URL, http.MethodGet, "pods/pod-1", nil, &pod); err != nil || pod.ID != "pod-1" || calls != 3 {
		t.Fatalf("retry: calls=%d pod=%+v err=%v", calls, pod, err)
	}
}

func TestV2ProblemAndBearer(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pods/pod-1" || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected v2 request path=%q auth=%q", r.URL.Path, r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"title":"Not Found","status":404,"detail":"pod is gone"}`))
	}))
	defer server.Close()
	err := v2RequestTo(context.Background(), server.URL, http.MethodGet, "pods/pod-1", nil, nil)
	var problem *v2Problem
	if !errors.As(err, &problem) || problem.Status != 404 || problem.Detail != "pod is gone" {
		t.Fatalf("v2 error = %v; want 404 problem", err)
	}
}
