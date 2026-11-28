package campaign

import (
	"errors"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/secrets"
)

// RentalVastKeySecret names the stored weft secret holding the rental-scoped
// Vast.ai key that a rental's self-destruct command falls back on. The account
// key the launcher uses to create instances is never sent to a rental.
const RentalVastKeySecret = "vast-rental"

// hfSecret names the stored weft secret holding the Hugging Face token that
// rentals receive (see `weft secret set hf`).
const hfSecret = "hf"

// rentalR2Env returns the R2 environment a rental instance receives, using the
// rental key when one is configured.
func rentalR2Env(r2Cfg cloud.R2Config, endpoint string) (map[string]string, error) {
	accessKeyID, secretAccessKey, err := r2Cfg.InstanceCredentials()
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"R2_ACCESS_KEY_ID":     accessKeyID,
		"R2_SECRET_ACCESS_KEY": secretAccessKey,
		"R2_ENDPOINT":          endpoint,
		"R2_BUCKET":            r2Cfg.Bucket,
	}, nil
}

// rentalVastAPIKey returns the stored rental-scoped Vast.ai key, or "" when
// none is stored. Any other store failure is returned: a launch should not
// proceed on an unreadable credential store as though the key were absent.
func rentalVastAPIKey() (string, error) {
	return optionalSecret(RentalVastKeySecret)
}

// donorHFToken returns the Hugging Face token a donor instance needs to stage
// its HF downloads: the stored `hf` secret, and only when the donor has HF
// models, datasets, or files to fetch.
func donorHFToken(cfg *DonorConfig) (string, error) {
	if cfg == nil || len(cfg.HFModels)+len(cfg.HFDatasets)+len(cfg.HFFiles) == 0 {
		return "", nil
	}
	return optionalSecret(hfSecret)
}

// donorInstanceEnv returns the credential env for a donor instance: the rental
// R2 key, plus the stored HF token when the donor stages HF assets.
func donorInstanceEnv(r2Cfg cloud.R2Config, endpoint string, cfg *DonorConfig) (map[string]string, error) {
	env, err := rentalR2Env(r2Cfg, endpoint)
	if err != nil {
		return nil, err
	}
	token, err := donorHFToken(cfg)
	if err != nil {
		return nil, err
	}
	if token != "" {
		env["HF_TOKEN"] = token
		env["HUGGING_FACE_HUB_TOKEN"] = token
	}
	return env, nil
}

func optionalSecret(name string) (string, error) {
	value, err := secrets.Get(name)
	if errors.Is(err, secrets.ErrNotFound) {
		return "", nil
	}
	return value, err
}
