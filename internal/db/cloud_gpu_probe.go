package db

import (
	"database/sql"
	"encoding/json"

	"github.com/osteele/weft/internal/compat"
)

// RecordLaunchGPUProbe saves only an actual bootstrap observation. An offer's
// advertised driver remains separate from the observed driver in this record.
func RecordLaunchGPUProbe(database *sql.DB, id int64, probe compat.GPUProbe) error {
	if err := probe.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(probe)
	if err != nil {
		return err
	}
	_, err = database.Exec(`UPDATE launches SET gpu_probe_json = ? WHERE id = ?`, string(data), id)
	return err
}
