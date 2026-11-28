package runpod

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/osteele/weft/internal/cloud"
)

// createPodBody uses the names and nesting of CreatePodRequest, not CLI flags.
type createPodBody struct {
	Name       string            `json:"name"`
	Cloud      string            `json:"cloud"`
	GPU        createPodGPU      `json:"gpu"`
	TemplateID string            `json:"templateId,omitempty"`
	Image      string            `json:"image,omitempty"`
	Mounts     *createPodMounts  `json:"mounts,omitempty"`
	Registry   string            `json:"registry,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Ports      []string          `json:"ports"`
	StartSSH   bool              `json:"startSsh"`
}

type createPodGPU struct {
	ID             string `json:"id"`
	Count          int    `json:"count"`
	MinCudaVersion string `json:"minCudaVersion,omitempty"`
}
type createPodMounts struct {
	Persistent createPodPersistent `json:"persistent"`
}
type createPodPersistent struct {
	Size int    `json:"size"`
	Path string `json:"path"`
}

func buildCreatePodBody(offerID string, opts cloud.CreateOpts) (createPodBody, error) {
	var body createPodBody
	if strings.TrimSpace(offerID) == "" {
		return body, fmt.Errorf("runpod create requires a GPU id")
	}
	cloudType, err := cloud.NormalizeRunpodCloudType(opts.RunpodCloudType)
	if err != nil {
		return body, err
	}
	body.Cloud = strings.ToUpper(cloudType)
	body.Name = opts.Label
	if strings.TrimSpace(body.Name) == "" {
		body.Name = "weft-pod"
	}
	body.GPU = createPodGPU{ID: offerID, Count: opts.GPUCount, MinCudaVersion: opts.MinCUDAVersion}
	if body.GPU.Count <= 0 {
		body.GPU.Count = 1
	}
	if opts.TemplateID != "" {
		if opts.OnStartCmd != "" {
			return body, fmt.Errorf("runpod templates manage startup commands; remove OnStartCmd when using template %q", opts.TemplateID)
		}
		body.TemplateID = opts.TemplateID
		body.Image = opts.Image
	} else if opts.OnStartCmd != "" {
		return body, fmt.Errorf("%w; configure runpod.bootstrap_template_id or run `weft runpod setup`", ErrPerPodStartupUnsupported)
	} else if opts.Image == cloud.DefaultRunpodImage {
		body.TemplateID = officialRunpodUbuntuTemplateID
	} else if opts.Image != "" {
		body.Image = opts.Image
	} else {
		return body, fmt.Errorf("runpod create requires either TemplateID or Image")
	}
	// The former --volume-in-gb is host-local persistent storage, not the
	// ephemeral container disk. Its v2 counterpart requires a mount path.
	if opts.DiskGB > 0 {
		if opts.DiskGB < 10 {
			return body, fmt.Errorf("runpod persistent volume requires at least 10 GB")
		}
		body.Mounts = &createPodMounts{Persistent: createPodPersistent{Size: opts.DiskGB, Path: "/workspace"}}
	}
	body.Registry = opts.RunpodRegistryID
	body.Env = opts.EnvVars
	body.Ports = []string{"22/tcp"}
	body.StartSSH = true
	return body, nil
}

// PUT replaces the *entire* account key set; preserve all existing keys.
func ensureSSHKeyV2(ctx context.Context, publicKeyFile string) error {
	keyBytes, err := os.ReadFile(publicKeyFile)
	if err != nil {
		return fmt.Errorf("read %s: %w", publicKeyFile, err)
	}
	key := strings.TrimSpace(string(keyBytes))
	if key == "" {
		return fmt.Errorf("%s is empty", publicKeyFile)
	}
	var keys struct {
		Keys []string `json:"keys"`
	}
	if err := v2Request(ctx, http.MethodGet, "account/ssh-keys", nil, &keys); err != nil {
		return fmt.Errorf("list keys: %w", err)
	}
	if keys.Keys == nil {
		return fmt.Errorf("list keys: missing keys")
	}
	for _, existing := range keys.Keys {
		if existing == key {
			return nil
		}
	}
	keys.Keys = append(keys.Keys, key)
	var updated struct {
		Keys []string `json:"keys"`
	}
	if err := v2Request(ctx, http.MethodPut, "account/ssh-keys", keys, &updated); err != nil {
		return fmt.Errorf("register key: %w", err)
	}
	return nil
}
