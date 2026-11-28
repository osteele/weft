//go:build !darwin

package cmd

import (
	"context"
	"errors"
)

type presenceResult int

const (
	presenceApproved presenceResult = iota
	presenceDenied
	presenceUnavailable
)

type presenceChecker interface {
	Check(context.Context, string) (presenceResult, error)
}

type localAuthenticationPresence struct{}

func (localAuthenticationPresence) Check(context.Context, string) (presenceResult, error) {
	return presenceUnavailable, errors.New("Touch ID user presence requires macOS LocalAuthentication")
}
