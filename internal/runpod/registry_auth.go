package runpod

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/osteele/weft/internal/cloud"
)

type registryAuthRecord struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func ensureRegistryAuth(ctx context.Context, auth *cloud.RegistryAuth) (string, error) {
	if auth == nil {
		return "", nil
	}
	name := strings.TrimSpace(auth.Name)
	if name == "" {
		name = "weft-" + strings.TrimPrefix(strings.ReplaceAll(auth.Host, ".", "-"), "-")
	}
	// v2 has no registryUrl: the caller selects a credential by its
	// host-derived (or explicitly supplied) name, then sends its ID with the pod.
	records, err := listRegistryAuths(ctx)
	if err != nil {
		return "", err
	}
	for _, record := range records {
		if record.Name == name && record.ID != "" {
			return record.ID, nil
		}
	}
	return createRegistryAuth(ctx, name, auth)
}

func listRegistryAuths(ctx context.Context) ([]registryAuthRecord, error) {
	var result struct {
		Registries []registryAuthRecord `json:"registries"`
	}
	if err := v2Request(ctx, http.MethodGet, "registries", nil, &result); err != nil {
		return nil, fmt.Errorf("list registries: %w", err)
	}
	if result.Registries == nil {
		return nil, fmt.Errorf("list registries: missing registries")
	}
	for _, record := range result.Registries {
		if record.ID == "" || record.Name == "" {
			return nil, fmt.Errorf("list registries: missing id or name")
		}
	}
	return result.Registries, nil
}

func createRegistryAuth(ctx context.Context, name string, auth *cloud.RegistryAuth) (string, error) {
	body := struct {
		Name     string `json:"name"`
		Username string `json:"username"`
		Password string `json:"password"`
	}{name, auth.Username, auth.Password}
	var record registryAuthRecord
	if err := v2Request(ctx, http.MethodPost, "registries", body, &record); err != nil {
		return "", fmt.Errorf("create registry auth: %w", err)
	}
	if record.ID == "" {
		return "", fmt.Errorf("create registry auth returned no id")
	}
	return record.ID, nil
}
