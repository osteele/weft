package secrets

import (
	"errors"
	"strings"
	"testing"
)

func TestRefHelpers(t *testing.T) {
	if !IsRef("secret:hf") {
		t.Fatal("secret:hf should be a reference")
	}
	if IsRef("literal-token") {
		t.Fatal("literal-token should not be a reference")
	}
	name, ok := RefName("secret:r2-access-key-id")
	if !ok || name != "r2-access-key-id" {
		t.Fatalf("RefName = %q, %v", name, ok)
	}
	if _, ok := RefName("plain"); ok {
		t.Fatal("plain value reported as reference")
	}
}

func TestResolveRefPassesLiteralsThrough(t *testing.T) {
	useTestStore(t)
	value, err := ResolveRef("not-a-reference")
	if err != nil {
		t.Fatalf("ResolveRef literal: %v", err)
	}
	if value != "not-a-reference" {
		t.Fatalf("value = %q", value)
	}
}

func TestResolveRefResolvesStoredValue(t *testing.T) {
	useTestStore(t)
	if err := Set("hf", "token-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	value, err := ResolveRef("secret:hf")
	if err != nil {
		t.Fatalf("ResolveRef: %v", err)
	}
	if value != "token-value" {
		t.Fatalf("value = %q", value)
	}
}

func TestResolveRefMissingSecretFailsClosed(t *testing.T) {
	useTestStore(t)
	_, err := ResolveRef("secret:absent")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestResolveEnvVarsErrorCarriesNoValue(t *testing.T) {
	useTestStore(t)
	if err := Set("hf", "super-secret-token-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := Remove("hf"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	_, err := ResolveEnvVars([]string{"HF_TOKEN=secret:hf"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if strings.Contains(err.Error(), "super-secret-token-value") {
		t.Fatalf("error %q carries the secret value", err)
	}
}
