//go:build !darwin && !linux

package artifacts

import (
	"fmt"
	"os"
	"runtime"
)

func getPayloadDirectoryPage(*os.File, int64, int) (payloadDirectoryPage, error) {
	return payloadDirectoryPage{}, fmt.Errorf("bounded payload directory paging is unavailable on %s; use explicit full prune", runtime.GOOS)
}
