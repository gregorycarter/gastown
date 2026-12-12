//go:build !darwin && !linux && !windows

package daemon

// loadAverage5Sysctl is a no-op on unsupported platforms.
func loadAverage5Sysctl() (float64, bool) {
	return 0, false
}

// availableMemoryGB is a no-op on unsupported platforms.
func availableMemoryGB() float64 {
	return 0
}
