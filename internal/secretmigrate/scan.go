package secretmigrate

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/secrets"
	toml "github.com/pelletier/go-toml"
)

// ConfigReference is one secret:NAME reference in a config credential field.
type ConfigReference struct {
	// Location is the dotted field path, e.g. "r2.rental.access_key_id".
	Location string
	// SecretName is the referenced store name.
	SecretName string
	// File names the config file holding the reference: "config.toml" or
	// "config.yaml".
	File string
	// Provider is the configured [llm] provider for llm.api_key references.
	// An empty provider on that field means the configured default, Anthropic.
	Provider string
}

// ScanConfigReferences returns the secret:NAME references in the config
// credential fields of both supported config formats: the live config.toml
// and the legacy config.yaml that Load falls back to (each when present, so
// references in a shadowed file still surface). An empty path means the live
// locations; a non-empty path scans exactly that file.
func ScanConfigReferences(path string) ([]ConfigReference, error) {
	if path != "" {
		return scanConfigFileReferences(path)
	}
	var refs []ConfigReference
	for _, live := range []struct{ file, path string }{
		{"config.toml", configPath()},
		{"config.yaml", yamlConfigPath()},
	} {
		if live.path == "" {
			continue
		}
		fileRefs, err := scanConfigFileReferences(live.path)
		if err != nil {
			return nil, err
		}
		refs = append(refs, fileRefs...)
	}
	return refs, nil
}

func scanConfigFileReferences(path string) ([]ConfigReference, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	file := filepath.Base(path)
	var refs []ConfigReference
	if strings.HasSuffix(file, ".toml") {
		tree, err := toml.LoadBytes(data)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", displayPath(path), err)
		}
		for _, field := range configCredentialFields {
			name, ok := secrets.RefName(treeValue(tree, field.path))
			if !ok {
				continue
			}
			ref := ConfigReference{Location: field.label, SecretName: name, File: file}
			if field.label == "llm.api_key" {
				ref.Provider = strings.ToLower(treeValue(tree, []string{"llm", "provider"}))
			}
			refs = append(refs, ref)
		}
		return refs, nil
	}
	doc, err := loadYAMLDocument(data, displayPath(path))
	if err != nil {
		return nil, err
	}
	lookup := yamlConfigLookup(doc)
	for _, field := range configCredentialFields {
		name, ok := secrets.RefName(lookup(field.path))
		if !ok {
			continue
		}
		ref := ConfigReference{Location: field.label, SecretName: name, File: file}
		if field.label == "llm.api_key" {
			ref.Provider = strings.ToLower(strings.TrimSpace(lookup([]string{"llm", "provider"})))
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

// LineReference is one secret:NAME reference found in a line-oriented
// credential file.
type LineReference struct {
	// Location names the file and the KEY holding the reference, e.g.
	// "~/.config/weft/config ANTHROPIC_API_KEY".
	Location string
	// SecretName is the referenced store name.
	SecretName string
}

// LegacyConfigReferences returns the secret:NAME references in the legacy
// KEY=VALUE config file, read with the same line convention its consumers
// use. An empty path means the live location.
func LegacyConfigReferences(path string) ([]LineReference, error) {
	if path == "" {
		path = defaultLegacyConfigPath()
	}
	return scanEnvFileLines(path, legacyConfigCredentialKeys)
}

// EnvFileReferences returns the secret:NAME references in fly-builder.env,
// parsed with the same env-file rules the loader uses. An empty path means
// the live location.
func EnvFileReferences(path string) ([]LineReference, error) {
	if path == "" {
		path = defaultBuilderEnvPath()
	}
	lines, err := agentdeploy.ParseEnvFileLines(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	var refs []LineReference
	for _, line := range lines {
		name, ok := secrets.RefName(line.Value)
		if !ok {
			continue
		}
		refs = append(refs, LineReference{
			Location:   fmt.Sprintf("%s %s", displayPath(path), line.Key),
			SecretName: name,
		})
	}
	return refs, nil
}

func scanEnvFileLines(path string, keys []string) ([]LineReference, error) {
	if path == "" {
		return nil, nil
	}
	lines, _, err := readLines(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	var refs []LineReference
	for _, line := range lines {
		for _, key := range keys {
			prefix := key + "="
			if !strings.HasPrefix(line, prefix) {
				continue
			}
			name, ok := secrets.RefName(strings.TrimSpace(strings.TrimPrefix(line, prefix)))
			if !ok {
				continue
			}
			refs = append(refs, LineReference{
				Location:   fmt.Sprintf("%s %s", displayPath(path), key),
				SecretName: name,
			})
		}
	}
	return refs, nil
}

// R2CredentialPair is one R2 key pair the config references, with the
// account and bucket the pair is configured against and the store names of
// both halves.
type R2CredentialPair struct {
	AccountID string
	Bucket    string
	// AccessKeyIDRef and SecretAccessKeyRef are the store names referenced
	// by the pair's two fields. Empty when that half is a literal.
	AccessKeyIDRef     string
	SecretAccessKeyRef string
	// Table describes the config table, e.g. "r2" or "r2.rental".
	Table string
}

// r2PairTables are the config tables that can carry an R2 pair, in the order
// the doctor reports them. endpointPrefix is the table whose account_id and
// bucket the pair acts against: rental and inventory tables hold only a key
// pair (config.R2Credentials has no endpoint fields) and inherit their parent
// R2 table's endpoint, exactly as config.R2Settings/Resolved consume them.
// edge.inbound and edge.view carry their own endpoint and stay independent —
// a scoped pair is never joined across table families.
var r2PairTables = []struct {
	prefix         string
	label          string
	endpointPrefix string
}{
	{"r2", "r2", "r2"},
	{"r2.rental", "r2.rental", "r2"},
	{"r2.inventory", "r2.inventory", "r2"},
	{"vastai.r2", "vastai.r2", "vastai.r2"},
	{"vastai.r2.rental", "vastai.r2.rental", "vastai.r2"},
	{"vastai.r2.inventory", "vastai.r2.inventory", "vastai.r2"},
	{"edge.inbound", "edge.inbound", "edge.inbound"},
	{"edge.view", "edge.view", "edge.view"},
}

// R2CredentialPairs returns every config R2 pair whose two halves are
// referenced through the secret store, together with the account and bucket
// each pair is configured against. An empty path means the active config
// location: config.toml when it exists, else the legacy config.yaml, the
// same precedence Load uses. Pairs with a literal half are skipped: the
// doctor validates store-held credentials.
func R2CredentialPairs(path string) ([]R2CredentialPair, error) {
	if path == "" {
		path = activeConfigPath()
	}
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	var lookup func([]string) string
	if strings.HasSuffix(path, ".toml") {
		tree, err := toml.LoadBytes(data)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", displayPath(path), err)
		}
		lookup = func(path []string) string { return treeValue(tree, path) }
	} else {
		doc, err := loadYAMLDocument(data, displayPath(path))
		if err != nil {
			return nil, err
		}
		lookup = yamlConfigLookup(doc)
	}
	var pairs []R2CredentialPair
	for _, table := range r2PairTables {
		account := lookup(splitFieldPath(table.endpointPrefix + ".account_id"))
		bucket := lookup(splitFieldPath(table.endpointPrefix + ".bucket"))
		accessRef, hasAccess := secrets.RefName(lookup(splitFieldPath(table.prefix + ".access_key_id")))
		secretRef, hasSecret := secrets.RefName(lookup(splitFieldPath(table.prefix + ".secret_access_key")))
		if !hasAccess && !hasSecret {
			continue
		}
		pairs = append(pairs, R2CredentialPair{
			AccountID:          account,
			Bucket:             bucket,
			AccessKeyIDRef:     accessRef,
			SecretAccessKeyRef: secretRef,
			Table:              table.label,
		})
	}
	return pairs, nil
}

// activeConfigPath returns the config file Load would read: config.toml when
// it exists, else the legacy config.yaml, else "".
func activeConfigPath() string {
	if p := configPath(); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	if p := yamlConfigPath(); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

func splitFieldPath(label string) []string {
	return strings.Split(label, ".")
}

func defaultLegacyConfigPath() string {
	if dir := configDir(); dir != "" {
		return dir + "/config"
	}
	return ""
}

func defaultBuilderEnvPath() string {
	if dir := configDir(); dir != "" {
		return dir + "/fly-builder.env"
	}
	return ""
}
