package orchestration

import (
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
)

func createAutoPilotReusableLaunch(t *testing.T, database *sql.DB, launch *db.Launch) (int64, error) {
	t.Helper()
	id, err := db.CreateLaunch(database, launch)
	if err != nil {
		return 0, err
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      id,
		HeartbeatTS:   time.Now().Unix(),
		AgentProtocol: controlplane.AgentProtocolVersion,
	}); err != nil {
		return 0, err
	}
	return id, nil
}
