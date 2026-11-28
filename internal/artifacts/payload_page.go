package artifacts

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"syscall"
)

type payloadDirectoryPage struct {
	Names      []string
	Next       int64
	Enumerated int
	End        bool
}

// One fixed-size page is retained until every unit is inspected. The filesystem
// cookie then resumes the next page without rescanning a protected front window.
// Cursor contents choose work, never establish custody or removal eligibility.
type payloadDirectoryCursor struct {
	Offset int64    `json:"offset,omitempty"`
	Units  []string `json:"units,omitempty"`
	Index  int      `json:"index,omitempty"`
	Device uint64   `json:"device,omitempty"`
	Inode  uint64   `json:"inode,omitempty"`
}

func (c payloadDirectoryCursor) valid() bool {
	if c.Offset < 0 || c.Index < 0 || c.Index > len(c.Units) || len(c.Units) > automaticPayloadMaxEnumerated {
		return false
	}
	for _, unit := range c.Units {
		if unit == "" || unit == "." || unit == ".." || strings.ContainsAny(unit, `/\`) {
			return false
		}
	}
	return true
}

func (c *payloadCollector) sweepBounded(region payloadRegion, dir string, cursor payloadDirectoryCursor) (bool, payloadDirectoryCursor) {
	file, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return true, payloadDirectoryCursor{}
	}
	if err != nil {
		c.directoryError(region, dir, err)
		return false, payloadDirectoryCursor{}
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		c.directoryError(region, dir, err)
		return false, payloadDirectoryCursor{}
	}
	identity := info.Sys().(*syscall.Stat_t)
	if cursor.Device != uint64(identity.Dev) || cursor.Inode != identity.Ino {
		cursor = payloadDirectoryCursor{Device: uint64(identity.Dev), Inode: identity.Ino}
	}
	// Legacy-body custody can use pending captures only if this pass saw the
	// entire staging directory, not merely the end of a multi-pass traversal.
	fullScan := cursor.Offset == 0 && len(cursor.Units) == 0
	enumerated, inspected := 0, 0
	for inspected < c.opts.MaxInspected {
		if c.ctx.Err() != nil {
			return false, cursor
		}
		if cursor.Index < len(cursor.Units) {
			unit := cursor.Units[cursor.Index]
			c.report.Inspected++
			if region == payloadRegionStaging {
				c.inspectStaging(dir, unit)
			} else {
				c.inspectRoot(dir, unit)
			}
			cursor.Index++
			inspected++
			continue
		}
		remaining := c.opts.MaxEnumerated - enumerated
		if remaining < 16 {
			if enumerated == 0 {
				c.directoryError(region, dir, fmt.Errorf("bounded directory enumeration requires at least 16 entries"))
			}
			return false, cursor
		}
		page, err := getPayloadDirectoryPage(file, cursor.Offset, remaining)
		if err != nil {
			c.directoryError(region, dir, err)
			return false, payloadDirectoryCursor{}
		}
		enumerated += page.Enumerated
		c.report.Enumerated += page.Enumerated
		if page.End {
			return fullScan, payloadDirectoryCursor{}
		}
		units := page.Names[:0]
		for _, name := range page.Names {
			if unit := payloadUnitName(region, name); unit != "" {
				units = append(units, unit)
			}
		}
		sort.Strings(units)
		cursor.Units = slices.Compact(units)
		cursor.Index = 0
		cursor.Offset = page.Next
	}
	return false, cursor
}
