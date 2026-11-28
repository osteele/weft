package cmd

import (
	"database/sql"
	"time"

	"github.com/osteele/weft/internal/db"
)

func recordAgentDeployFailure(database *sql.DB, host, targetVersion string, err error) {
	if database == nil || err == nil {
		return
	}
	_ = db.RecordHostAgentDeployFailure(database, host, targetVersion, err.Error(), time.Now())
}

func clearAgentDeployFailure(database *sql.DB, host string, expected *db.HostAgentState) {
	if database == nil {
		return
	}
	_ = db.ClearHostAgentDeployFailure(database, host, expected, time.Now())
}

// finishAgentDeployRecovery does not treat an existing tmux session as proof
// that it is running the deployed binary or has recovered from a failed restart.
func finishAgentDeployRecovery(database *sql.DB, host, targetVersion string, expected *db.HostAgentState, restartRequired, started bool, restart func() error) error {
	if !started && (restartRequired || expected != nil && expected.DeployLastError != "") {
		if err := restart(); err != nil {
			recordAgentDeployFailure(database, host, targetVersion, err)
			return err
		}
	}
	clearAgentDeployFailure(database, host, expected)
	return nil
}
