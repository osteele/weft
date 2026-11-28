package artifacts

import (
	"errors"
	"testing"

	"github.com/osteele/weft/internal/config"
)

func TestCacheAdmissionUsesMeasuredFreeHeadroom(t *testing.T) {
	old := availableBytesFunc
	t.Cleanup(func() { availableBytesFunc = old })
	availableBytesFunc = func(string) (int64, error) { return 120, nil }
	entry, budget, reserve := int64(100), int64(0), int64(20)
	cfg := &config.Config{}
	cfg.Data.ArtifactCacheMaxEntryBytes = &entry
	cfg.Data.ArtifactCacheMaxBytes = &budget
	cfg.Data.ArtifactCacheMinFreeBytes = &reserve
	p, err := NewCacheAdmissionPolicy(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Admit(50) {
		t.Fatalf("positive headroom refused: %s", p.Reason())
	}
	if p.Admit(51) {
		t.Fatal("cumulative reservations exceeded available-minus-reserve")
	}
	if !p.Admit(50) {
		t.Fatalf("exact reserve boundary refused: %s", p.Reason())
	}
}

func TestCacheAdmissionFailsClosedWhenFreeSpaceUnknown(t *testing.T) {
	old := availableBytesFunc
	t.Cleanup(func() { availableBytesFunc = old })
	availableBytesFunc = func(string) (int64, error) { return 0, errors.New("unavailable") }
	entry, budget, reserve := int64(100), int64(0), int64(1)
	cfg := &config.Config{}
	cfg.Data.ArtifactCacheMaxEntryBytes = &entry
	cfg.Data.ArtifactCacheMaxBytes = &budget
	cfg.Data.ArtifactCacheMinFreeBytes = &reserve
	p, err := NewCacheAdmissionPolicy(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if p.Admit(1) {
		t.Fatal("unknown free-space evidence authorized optional cache admission")
	}
	if p.Reason() == "" {
		t.Fatal("unknown availability had no visible reason")
	}
}

func TestCacheAdmissionRefusesAtReserve(t *testing.T) {
	old := availableBytesFunc
	t.Cleanup(func() { availableBytesFunc = old })
	availableBytesFunc = func(string) (int64, error) { return 20, nil }
	entry, budget, reserve := int64(100), int64(0), int64(20)
	cfg := &config.Config{}
	cfg.Data.ArtifactCacheMaxEntryBytes = &entry
	cfg.Data.ArtifactCacheMaxBytes = &budget
	cfg.Data.ArtifactCacheMinFreeBytes = &reserve
	p, err := NewCacheAdmissionPolicy(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if p.Admit(0) {
		t.Fatal("admission occurred at reserve")
	}
}
