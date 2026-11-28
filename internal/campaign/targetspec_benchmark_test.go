package campaign

import (
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func BenchmarkTargetSpecOfferAliases(b *testing.B) {
	for _, gpuName := range []string{"RTX 3090", "A100 SXM4"} {
		b.Run(gpuName, func(b *testing.B) {
			offer := cloud.Offer{
				Provider:   cloud.ProviderVastai,
				ProviderID: "alias-benchmark",
				GPUName:    gpuName,
				GPUMemGB:   80,
				NumGPUs:    1,
			}
			b.ReportAllocs()
			for range b.N {
				target := TargetSpecFromOffer(offer)
				if len(target.Devices) != 1 {
					b.Fatal("offer must produce one aggregate GPU device")
				}
			}
		})
	}
}
