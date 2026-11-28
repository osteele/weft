package secretprobe

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/r2"
)

func TestHFClassifiesValidInvalidAndUnknown(t *testing.T) {
	orig := hfProbe
	defer func() { hfProbe = orig }()

	hfProbe = func(token string) (string, int, error) {
		switch token {
		case "good":
			return "octocat", 200, nil
		case "stale":
			return "", 401, errFake("probe: HTTP 401: token rejected by the Hub")
		default:
			return "", 0, errFake("probe: request failed: connection refused")
		}
	}

	if got := HF("good"); got.Status != StatusValid || !strings.Contains(got.Detail, "octocat") {
		t.Fatalf("HF(good) = %+v", got)
	}
	if got := HF("stale"); got.Status != StatusInvalid {
		t.Fatalf("HF(stale) = %+v, want invalid", got)
	}
	// A transport failure is unknown, never invalid: an offline machine must
	// not read as holding a bad token.
	if got := HF("offline"); got.Status != StatusUnknown {
		t.Fatalf("HF(offline) = %+v, want unknown", got)
	}
	hfProbe = func(token string) (string, int, error) { return "", 0, errFake("provider echoed " + token) }
	echoed := HF("arbitrary credential with unusual format")
	if strings.Contains(echoed.Detail, "arbitrary credential with unusual format") {
		t.Fatalf("provider echoed credential leaked: %+v", echoed)
	}
}

func TestVastClassifiesStatuses(t *testing.T) {
	orig := vastProbe
	defer func() { vastProbe = orig }()

	vastProbe = func(apiKey string) (int, error) {
		switch apiKey {
		case "good":
			return 200, nil
		case "bad":
			return 403, errFake("probe: HTTP 403: forbidden")
		default:
			return 0, errFake("probe: request failed: timeout")
		}
	}
	if got := Vast("good"); got.Status != StatusValid {
		t.Fatalf("Vast(good) = %+v", got)
	}
	if got := Vast("bad"); got.Status != StatusUnknown {
		t.Fatalf("Vast(bad) = %+v, want unknown for generic scope denial", got)
	}
	// A timeout classifies as unknown, never invalid.
	if got := Vast("timeout"); got.Status != StatusUnknown {
		t.Fatalf("Vast(timeout) = %+v, want unknown", got)
	}
}

func TestOpenRouterClassifiesStatuses(t *testing.T) {
	origClient := openRouterProbeClient
	defer func() { openRouterProbeClient = origClient }()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/key" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") == "Bearer rejected" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Authorization") == "Bearer restricted" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data": {}}`))
	}))
	defer server.Close()
	openRouterProbeClient = server.Client()
	origBase := openRouterBaseURL
	openRouterBaseURL = server.URL
	defer func() { openRouterBaseURL = origBase }()

	if got := OpenRouter("key"); got.Status != StatusValid {
		t.Fatalf("OpenRouter(key) = %+v", got)
	}
	if got := OpenRouter("rejected"); got.Status != StatusInvalid {
		t.Fatalf("OpenRouter(rejected) = %+v", got)
	}
	if got := OpenRouter("restricted"); got.Status != StatusUnknown {
		t.Fatalf("OpenRouter(restricted) = %+v, want unknown for scope denial", got)
	}
}

func TestFlyClassifiesOutput(t *testing.T) {
	orig := flyWhoami
	defer func() { flyWhoami = orig }()

	flyWhoami = func(token string) (string, error) {
		switch token {
		case "good":
			return "Current user: octocat", nil
		case "stale":
			return "Error: unauthorized (401)", errFake("flyctl auth whoami failed: exit status 1")
		case "incidental":
			return "transport diagnostic code 4032", errFake("connection failed")
		default:
			return "Error: could not reach the API", errFake("flyctl auth whoami failed: exit status 1")
		}
	}
	if got := Fly("good"); got.Status != StatusValid {
		t.Fatalf("Fly(good) = %+v", got)
	}
	if got := Fly("stale"); got.Status != StatusInvalid {
		t.Fatalf("Fly(stale) = %+v, want invalid", got)
	}
	if got := Fly("flaky"); got.Status != StatusUnknown {
		t.Fatalf("Fly(flaky) = %+v, want unknown", got)
	}
	if got := Fly("incidental"); got.Status != StatusUnknown {
		t.Fatalf("incidental transport digits classified as auth failure: %+v", got)
	}
}

func TestR2PairProbesEndpointAndBucket(t *testing.T) {
	var sawPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawPath = r.URL.Path
		switch r.Header.Get("Authorization") {
		case "AWS4-HMAC-SHA256 Credential/rejected":
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(listBucketXML))
	}))
	defer server.Close()

	valid := R2Pair(context.Background(), r2.Config{
		Endpoint:        server.URL,
		Bucket:          "weft",
		AccessKeyID:     "id",
		SecretAccessKey: "secret",
	})
	if valid.Status != StatusValid {
		t.Fatalf("R2Pair = %+v, want valid", valid)
	}
	if !strings.Contains(sawPath, "weft") {
		t.Fatalf("probe hit %q, want the bucket in the path", sawPath)
	}

	// Generic permission-denied 403 can mean valid credentials with restricted scope.
	server2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code></Error>`))
	}))
	defer server2.Close()
	rejected := R2Pair(context.Background(), r2.Config{
		Endpoint:        server2.URL,
		Bucket:          "weft",
		AccessKeyID:     "id",
		SecretAccessKey: "secret",
	})
	if rejected.Status != StatusUnknown {
		t.Fatalf("permission-denied pair = %+v, want unknown", rejected)
	}

	badKeyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>InvalidAccessKeyId</Code><Message>unknown access key</Message></Error>`))
	}))
	defer badKeyServer.Close()
	explicitlyRejected := R2Pair(context.Background(), r2.Config{Endpoint: badKeyServer.URL, Bucket: "weft", AccessKeyID: "bad", SecretAccessKey: "secret"})
	if explicitlyRejected.Status != StatusInvalid {
		t.Fatalf("explicit R2 auth rejection = %+v, want invalid", explicitlyRejected)
	}

	server3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	defer server3.Close()
	authRejected := R2Pair(context.Background(), r2.Config{Endpoint: server3.URL, Bucket: "weft", AccessKeyID: "id", SecretAccessKey: "secret"})
	if authRejected.Status != StatusInvalid {
		t.Fatalf("explicit HTTP 401 = %+v, want invalid", authRejected)
	}

	server4 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) }))
	defer server4.Close()
	missingBucket := R2Pair(context.Background(), r2.Config{Endpoint: server4.URL, Bucket: "missing", AccessKeyID: "id", SecretAccessKey: "secret"})
	if missingBucket.Status != StatusUnknown || !strings.Contains(missingBucket.Detail, "authentication not verified") {
		t.Fatalf("404 must not prove auth: %+v", missingBucket)
	}

	// An unreachable endpoint is unknown.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closed.Close()
	unreachable := R2Pair(context.Background(), r2.Config{
		Endpoint:        closed.URL,
		Bucket:          "weft",
		AccessKeyID:     "id",
		SecretAccessKey: "secret",
	})
	if unreachable.Status != StatusUnknown {
		t.Fatalf("unreachable pair = %+v, want unknown", unreachable)
	}

	// An incomplete pair never probes.
	incomplete := R2Pair(context.Background(), r2.Config{Bucket: "weft", AccessKeyID: "id"})
	if incomplete.Status != StatusUnknown || incomplete.Detail == "" {
		t.Fatalf("incomplete pair = %+v", incomplete)
	}
}

const listBucketXML = `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>weft</Name>
  <Prefix></Prefix>
  <KeyCount>0</KeyCount>
  <MaxKeys>1</MaxKeys>
  <IsTruncated>false</IsTruncated>
</ListBucketResult>
`

type errFake string

func (e errFake) Error() string { return string(e) }
