// Package sysload reads this machine's load average.
package sysload

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// LoadAvg1 returns the system 1-minute load average (the same value surfaced
// by `uptime`). Returns 0 if it cannot be determined.
func LoadAvg1() float64 {
	if runtime.GOOS == "linux" {
		data, err := os.ReadFile("/proc/loadavg")
		if err != nil {
			return 0
		}
		fields := strings.Fields(string(data))
		if len(fields) == 0 {
			return 0
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return 0
		}
		return v
	}
	return platformLoadAvg1()
}

// MaxBudgetFactor caps how far a load-scaled time budget stretches, so a
// command that is truly hung still releases its caller.
const MaxBudgetFactor = 6

// LoadPerCPU returns the 1-minute load average per CPU, or 0 when either is
// unknown.
func LoadPerCPU() float64 {
	cpus := runtime.NumCPU()
	if cpus <= 0 {
		return 0
	}
	return LoadAvg1() / float64(cpus)
}

// BudgetFactor returns clamp(perCPU, 1, MaxBudgetFactor): an idle-machine time
// budget is multiplied by it once the machine is oversubscribed. Below one
// runnable task per CPU, or when the load is unknown, it is 1.
func BudgetFactor(perCPU float64) float64 {
	if !(perCPU > 1) {
		return 1
	}
	return min(perCPU, MaxBudgetFactor)
}

// ScaleBudget returns the time budget for a local command whose idle-machine
// budget is idle, reading the load now: idle × clamp(load₁ ÷ CPUs, 1, 6).
// Scale only a code default when the command starts; a budget a caller chose,
// or the time remaining in a running deadline, is not scaled.
func ScaleBudget(idle time.Duration) time.Duration {
	return ScaleBudgetFor(idle, LoadPerCPU())
}

// ScaleBudgetFor scales idle by BudgetFactor(perCPU).
func ScaleBudgetFor(idle time.Duration, perCPU float64) time.Duration {
	return time.Duration(float64(idle) * BudgetFactor(perCPU))
}
