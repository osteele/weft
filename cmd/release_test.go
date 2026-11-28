package cmd

import "testing"

// just install runs `weft release install --binary ./weft`; a release command
// that stops registering its subcommands fails every install.
func TestReleaseCommandRegistersInstallAndAdopt(t *testing.T) {
	parent := newReleaseCommand()
	for _, name := range []string{"install", "adopt"} {
		sub, _, err := parent.Find([]string{name})
		if err != nil || sub == parent || sub.Name() != name {
			t.Fatalf("release %s is not registered: found %v, err %v", name, sub, err)
		}
	}
	install, _, _ := parent.Find([]string{"install"})
	if install.Flags().Lookup("binary") == nil {
		t.Fatal("release install lacks --binary, which just install passes")
	}
}
