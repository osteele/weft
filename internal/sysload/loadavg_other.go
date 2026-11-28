//go:build !darwin

package sysload

func platformLoadAvg1() float64 { return 0 }
