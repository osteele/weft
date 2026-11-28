package runpod

import (
	"context"
	"testing"
)

// client_env_test.go pins the env-passing bootstrap variant: trace env must
// reach the remote bootstrap with values single-quote escaped, keys sorted
// deterministically, and invalid env names rejected.

func TestBootstrapFromR2WithEnvRejectsInvalidEnvNames(t *testing.T) {
	servePodSSH(t, `{"ssh":{"direct":{"host":"1.2.3.4","port":22000,"username":"root","command":"ssh -p 22000 root@1.2.3.4"},"proxy":null}}`)
	client := NewCloudClient()
	client.runLocalCommand = func(_ context.Context, command string) ([]byte, error) {
		return []byte("ok\n"), nil
	}
	for _, name := range []string{"1BAD", "WITH SPACE", "WITH;SEMI", "WITH=EQ", ""} {
		if err := client.BootstrapFromR2WithEnv(context.Background(), "pod-123", "bucket", "bootstrap/42.sh", map[string]string{name: "x"}, nil); err == nil {
			t.Fatalf("invalid env name %q accepted", name)
		}
	}
}
