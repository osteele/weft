package vastai

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/secrets"
)

func TestShowInstancePreservesHTTPAbsenceWhenCLIFormatterFails(t *testing.T) {
	for _, source := range []string{"stored", "environment"} {
		t.Run(source, func(t *testing.T) {
			isolateLauncherCredentialFixtures(t)
			if source == "stored" {
				if err := secrets.Set(VastLauncherKeySecret, "test-instance-client-key"); err != nil {
					t.Fatal(err)
				}
			} else {
				t.Setenv("VAST_API_KEY", "test-instance-client-key")
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v0/instances/12345/" || r.URL.Query().Get("owner") != "me" || r.Header.Get("Authorization") != "Bearer test-instance-client-key" {
					t.Error("provider lookup has wrong identity, owner or authentication")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				fmt.Fprint(w, `{"instances":null}`)
			}))
			defer server.Close()
			client := server.Client()
			transport := client.Transport.(*http.Transport)
			transport.TLSClientConfig.ServerName = "example.com"
			transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				if address != "console.vast.ai:443" {
					return nil, fmt.Errorf("unexpected provider destination %s", address)
				}
				return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
			}
			originalHTTPClient := http.DefaultClient
			http.DefaultClient = client
			t.Cleanup(func() { http.DefaultClient = originalHTTPClient; transport.CloseIdleConnections() })
			stub := filepath.Join(t.TempDir(), "vastai")
			writeExecutableStub(t, stub, "#!/bin/sh\nprintf 'TypeError: NoneType object is not subscriptable\\n' >&2\nexit 1\n")
			instance, err := (&Client{CLIPath: stub, CLITimeout: 5 * time.Second}).ShowInstance(12345)
			if instance != nil || !errors.Is(err, cloud.ErrInstanceNotFound) {
				t.Fatalf("per-ID absence = %+v, %v; want confirmed absence despite incompatible CLI formatter", instance, err)
			}
		})
	}
}
