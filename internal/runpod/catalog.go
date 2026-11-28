package runpod

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
)

type catalogGPU struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Memory    int    `json:"memory"`
	Secure    bool   `json:"secure"`
	Community bool   `json:"community"`
	Price     struct {
		Secure    float64 `json:"secure"`
		Community float64 `json:"community"`
	} `json:"price"`
	MaxCount struct {
		Secure    int `json:"secure"`
		Community int `json:"community"`
	} `json:"maxCount"`
	Availability string `json:"availability"`
}

func offersFromCatalog(gpus []catalogGPU, constraints cloud.OfferConstraints) ([]cloud.Offer, error) {
	cloudType, err := cloud.NormalizeRunpodCloudType(constraints.RunpodCloudType)
	if err != nil {
		return nil, err
	}
	count := constraints.NumGPUs
	if count < 1 {
		count = 1
	}
	var constraint placement.GPUConstraint
	if constraints.GPUClass != "" {
		constraint = placement.ParseGPUConstraint(constraints.GPUClass)
	}
	offers := make([]cloud.Offer, 0, len(gpus))
	for _, gpu := range gpus {
		if gpu.ID == "" {
			return nil, fmt.Errorf("runpod catalog: GPU missing id")
		}
		var price float64
		var maximum int
		var supported bool
		reliability := CommunityCloudReliability
		if cloudType == cloud.RunpodCloudTypeSecure {
			price, maximum, supported, reliability = gpu.Price.Secure, gpu.MaxCount.Secure, gpu.Secure, SecureCloudReliability
		} else {
			price, maximum, supported = gpu.Price.Community, gpu.MaxCount.Community, gpu.Community
		}
		if !supported || maximum < count || price <= 0 || gpu.Memory < constraints.MinGPUMemGB || (constraints.MaxGPUMemGB > 0 && gpu.Memory > constraints.MaxGPUMemGB) || reliability < constraints.MinReliability {
			continue
		}
		// NONE is not purchasable, and absent/unknown availability is not evidence of stock.
		if gpu.Availability != "LOW" && gpu.Availability != "MEDIUM" && gpu.Availability != "HIGH" {
			continue
		}
		name := gpu.Name
		if name == "" {
			name = gpu.ID
		}
		if constraints.GPUClass != "" && !constraint.MatchesGPUFullName(name) && !constraint.MatchesGPU(inventory.NormalizeGPUClass(name)) && !constraint.MatchesGPUFullName(gpu.ID) && !constraint.MatchesGPU(inventory.NormalizeGPUClass(gpu.ID)) {
			continue
		}
		offers = append(offers, cloud.Offer{ProviderID: gpu.ID, Provider: cloud.ProviderRunpod, GPUName: name, NumGPUs: count, GPUMemGB: float64(gpu.Memory), CostPerHour: price * float64(count), Verified: gpu.Secure, Reliability: reliability, StockStatus: gpu.Availability[:1] + strings.ToLower(gpu.Availability[1:])})
	}
	return offers, nil
}

func fetchCatalogGPUs(ctx context.Context, cloudType string, count int, minCUDAVersion string) ([]catalogGPU, error) {
	if count < 1 {
		count = 1
	}
	q := url.Values{
		"include": {"AVAILABILITY"},
		"product": {"POD"},
		"cloud":   {strings.ToUpper(cloudType)},
		"count":   {strconv.Itoa(count)},
	}
	if minCUDAVersion = strings.TrimSpace(minCUDAVersion); minCUDAVersion != "" {
		q.Set("minCudaVersion", minCUDAVersion)
	}
	var result struct {
		GPUs []catalogGPU `json:"gpus"`
	}
	if err := v2Request(ctx, http.MethodGet, "catalog/gpus?"+q.Encode(), nil, &result); err != nil {
		return nil, err
	}
	if result.GPUs == nil {
		return nil, fmt.Errorf("runpod catalog: missing gpus")
	}
	return result.GPUs, nil
}
