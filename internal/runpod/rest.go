package runpod

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/osteele/weft/internal/cloud"
)

var fetchPodDetailFunc = fetchPodDetail

// FetchPodDetail fetches a v2 pod. The v2 Pod schema does not expose a physical machine ID.
func FetchPodDetail(ctx context.Context, podID string) (*Pod, error) {
	return fetchPodDetail(ctx, podID)
}

func fetchPodDetail(ctx context.Context, podID string) (*Pod, error) {
	var obj map[string]any
	err := v2RequestTo(ctx, v2EndpointURL, http.MethodGet, v2ResourcePath("pods", podID), nil, &obj)
	if err != nil {
		var problem *v2Problem
		if errors.As(err, &problem) && problem.Status == http.StatusNotFound {
			return nil, fmt.Errorf("%w: runpod pod %s", cloud.ErrInstanceNotFound, podID)
		}
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("runpod pod decode: response is null")
	}
	pod := podFromV2(obj)
	if strings.TrimSpace(pod.ID) == "" {
		return nil, fmt.Errorf("runpod pod decode: response missing id")
	}
	return &pod, nil
}

func unwrapPodObject(obj map[string]any) map[string]any {
	for _, key := range []string{"pod", "data"} {
		nested, ok := obj[key].(map[string]any)
		if !ok {
			continue
		}
		if strings.TrimSpace(firstString(nested, "id", "podId")) != "" {
			return nested
		}
	}
	return obj
}
