package vastai

import (
	"os"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/secrets"
)

func TestAccountIdentityStableAcrossClientsAndSeparatesAccounts(t *testing.T) {
	useFileSecretStore(t)
	t.Setenv("HOME", t.TempDir())
	t.Setenv(vastCredentialEnv, "")

	if _, err := NewCloudClient(NewClient()).AccountIdentity(); err == nil {
		t.Fatal("no configured credential produced an account identity")
	}

	if err := secrets.Set(VastLauncherKeySecret, "launcher-key-a"); err != nil {
		t.Fatal(err)
	}
	a1, err := NewCloudClient(NewClient()).AccountIdentity()
	if err != nil {
		t.Fatal(err)
	}
	a2, err := NewCloudClient(NewClient()).AccountIdentity()
	if err != nil || a1 != a2 {
		t.Fatalf("fresh clients for one account disagree: %q %q %v", a1, a2, err)
	}
	if strings.Contains(a1, "launcher-key-a") || !strings.HasPrefix(a1, "vastai:") {
		t.Fatalf("identity is not an opaque fingerprint: %q", a1)
	}
	other, err := NewCloudClient(&Client{CLIPath: "/opt/other/vastai"}).AccountIdentity()
	if err != nil || other == a1 {
		t.Fatalf("different CLI configuration shared an identity: %q %v", other, err)
	}

	if err := secrets.Set(VastLauncherKeySecret, "launcher-key-b"); err != nil {
		t.Fatal(err)
	}
	b, err := NewCloudClient(NewClient()).AccountIdentity()
	if err != nil || b == a1 {
		t.Fatalf("different accounts shared an identity: %q %v", b, err)
	}

	if err := os.WriteFile(os.Getenv("WEFT_SECRET_STORE"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewCloudClient(NewClient()).AccountIdentity(); err == nil {
		t.Fatal("unreadable credential store produced an account identity")
	}
}

func TestAccountIdentityUnknownForInnerWithoutIdentity(t *testing.T) {
	var client cloud.Client = NewCloudClient(&MockClient{})
	identifier, ok := client.(cloud.AccountIdentifier)
	if !ok {
		t.Fatal("vastai cloud client does not expose AccountIdentifier")
	}
	if id, err := identifier.AccountIdentity(); err == nil || id != "" {
		t.Fatalf("inner client without identity produced %q, %v", id, err)
	}
}
