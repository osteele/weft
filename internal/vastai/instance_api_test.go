package vastai

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestInstanceAPIObservation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       string
		httpStatus int
		wantStatus string
		wantGone   bool
	}{
		{name: "running", body: `{"instances":{"id":12345,"actual_status":"running"}}`, wantStatus: "running"},
		{name: "paused is present", body: `{"instances":{"id":12345,"actual_status":"paused"}}`, wantStatus: "paused"},
		{name: "explicit per-ID absence", body: `{"instances":null}`, wantGone: true},
		{name: "missing field is unknown", body: `{}`},
		{name: "null body is unknown", body: `null`},
		{name: "bulk omission is unknown", body: `[]`},
		{name: "invalid ID is unknown", body: `{"instances":{"id":0}}`},
		{name: "wrong identity is unknown", body: `{"instances":{"id":54321}}`},
		{name: "rejected lookup is unknown", body: `{"success":false,"instances":null,"msg":"permission denied"}`},
		{name: "error envelope is unknown", body: `{"error":"unavailable","instances":null}`},
		{name: "HTTP not found is unknown", httpStatus: http.StatusNotFound, body: `{"instances":null}`},
		{name: "provider outage is unknown", httpStatus: http.StatusServiceUnavailable, body: `{"instances":null}`},
		{name: "malformed response is unknown", body: `{"instances":`},
		{name: "trailing response is unknown", body: `{"instances":null} {}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/instances/12345/" || r.URL.Query().Get("owner") != "me" || r.Header.Get("Authorization") != "Bearer test-instance-key" {
					t.Errorf("request has wrong identity, owner scope or authentication")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if tc.httpStatus != 0 {
					w.WriteHeader(tc.httpStatus)
				}
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			inst, err := showInstanceFromAPI(context.Background(), "test-instance-key", server.URL+"/instances/", 12345)
			if tc.wantStatus != "" {
				if err != nil || inst == nil || inst.ID != 12345 || inst.Status != tc.wantStatus {
					t.Fatalf("observation = %+v, %v; want present %s instance", inst, err, tc.wantStatus)
				}
				return
			}
			if inst != nil || err == nil || errors.Is(err, cloud.ErrInstanceNotFound) != tc.wantGone {
				t.Fatalf("observation = %+v, %v; want absent=%t and no instance", inst, err, tc.wantGone)
			}
		})
	}
}

func TestInstanceAPICancellationRemainsUnknown(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := showInstanceFromAPI(ctx, "test-instance-key", server.URL, 12345)
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP request did not reach provider")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || errors.Is(err, cloud.ErrInstanceNotFound) {
			t.Fatalf("cancelled lookup = %v; want unknown cancellation, not absence", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("lookup ignored cancellation")
	}
}
