package cmd

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/queueblock"
)

func TestRunRepeatedDependencyFlagsKeepEveryPrerequisite(t *testing.T) {
	for _, route := range []string{"host-alpha", ""} {
		for _, tc := range []struct {
			name         string
			flags        []string
			jobIDs       []int64
			allowFailure bool
		}{
			{name: "single", flags: []string{"--after", "wj123"}, jobIDs: []int64{123}},
			{name: "repeated success", flags: []string{"--after", "wj123", "--after", "124"}, jobIDs: []int64{123, 124}},
			{name: "interleaved aliases", flags: []string{"--after", "wj123", "--depends-on", "124", "--after", "wj125"}, jobIDs: []int64{123, 124, 125}},
			{name: "repeated alias", flags: []string{"--depends-on", "wj123", "--depends-on", "wj124"}, jobIDs: []int64{123, 124}},
			{name: "duplicate across aliases", flags: []string{"--after", "wj123", "--depends-on", "123", "--after", "wj124"}, jobIDs: []int64{123, 124}},
			{name: "repeated completion", flags: []string{"--after-any", "wj123", "--after-any", "wj124"}, jobIDs: []int64{123, 124}, allowFailure: true},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				database := dependencyQueueTestDB(t, 123)
				for _, jobID := range tc.jobIDs[1:] {
					if err := db.RecordQueuedWithGPUAndID(database, jobID, "host-alpha", "/tmp/dependency", "true", "", ""); err != nil {
						t.Fatal(err)
					}
					exitCode := 0
					if tc.allowFailure {
						exitCode = 1
					}
					if err := db.RecordCompletionByID(database, jobID, exitCode, time.Now().Unix()); err != nil {
						t.Fatal(err)
					}
				}
				database.Close()

				inventory.UseTestHosts(t)
				resetRunGlobals(t)
				runDir, runHost, runNoSync = t.TempDir(), route, true
				if route == "" {
					runTags = []string{db.TagRental}
				}
				previousProbe := validateRentalJobImageFunc
				validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
				t.Cleanup(func() { validateRentalJobImageFunc = previousProbe })
				command := newRunTestCommand()
				for _, name := range []string{"after", "depends-on", "after-any"} {
					command.Flags().AddFlag(runCmd.Flags().Lookup(name))
				}
				if err := command.ParseFlags(tc.flags); err != nil {
					t.Fatal(err)
				}
				var output bytes.Buffer
				command.SetOut(&output)
				command.SetErr(&output)
				if err := runRun(command, []string{"echo consumer"}); err != nil {
					t.Fatalf("submission: %v\n%s", err, output.String())
				}

				readDB, err := db.Open()
				if err != nil {
					t.Fatal(err)
				}
				defer readDB.Close()
				var consumerID int64
				if err := readDB.QueryRow(`SELECT id FROM jobs WHERE command = 'echo consumer'`).Scan(&consumerID); err != nil {
					t.Fatal(err)
				}
				consumer, err := db.GetJobByID(readDB, consumerID)
				if err != nil {
					t.Fatal(err)
				}
				dependencies := queueblock.ParseJobDependencies(consumer.DepSpec)
				if len(dependencies) != len(tc.jobIDs) {
					t.Fatalf("recorded dependencies %q do not preserve %v", consumer.DepSpec, tc.jobIDs)
				}
				for _, jobID := range tc.jobIDs {
					if !slices.ContainsFunc(dependencies, func(dep queueblock.JobDependency) bool {
						return dep.JobID == jobID && dep.AllowFailure == tc.allowFailure
					}) {
						t.Fatalf("missing prerequisite %d with allowFailure=%t in %q", jobID, tc.allowFailure, consumer.DepSpec)
					}
				}
				if reason, ready := queueblock.JobDependenciesSatisfied(readDB, dependencies); ready {
					t.Fatalf("consumer became eligible while first prerequisite remained queued: %s", reason)
				}
				exitCode := 0
				if tc.allowFailure {
					exitCode = 1
				}
				if err := db.RecordCompletionByID(readDB, tc.jobIDs[0], exitCode, time.Now().Unix()); err != nil {
					t.Fatal(err)
				}
				if reason, ready := queueblock.JobDependenciesSatisfied(readDB, dependencies); !ready {
					t.Fatalf("consumer remained blocked after every prerequisite met its condition: %s", reason)
				}
			})
		}
	}
}

func TestRunInvalidLaterDependencyDoesNotAdmitConsumer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags []string
	}{
		{name: "invalid later ID", flags: []string{"--after", "wj123", "--after", "not-a-job"}},
		{name: "missing later predecessor", flags: []string{"--after", "wj123", "--depends-on", "wj999"}},
		{name: "cross-host later predecessor", flags: []string{"--after", "wj123", "--after", "wj124"}},
		{name: "mixed success and completion modes", flags: []string{"--after", "wj123", "--after-any", "wj123"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := dependencyQueueTestDB(t, 123)
			if err := db.RecordQueuedWithGPUAndID(database, 124, "host-beta", "/tmp/dependency", "true", "", ""); err != nil {
				t.Fatal(err)
			}
			inventory.UseTestHosts(t)
			resetRunGlobals(t)
			runDir, runHost, runNoSync = t.TempDir(), "host-alpha", true
			command := newRunTestCommand()
			for _, name := range []string{"after", "depends-on", "after-any"} {
				command.Flags().AddFlag(runCmd.Flags().Lookup(name))
			}
			if err := command.ParseFlags(tc.flags); err != nil {
				t.Fatal(err)
			}
			if err := runRun(command, []string{"echo must-not-be-admitted"}); err == nil {
				t.Fatal("invalid prerequisite was accepted")
			}
			if count := countJobs(t, database); count != 2 {
				t.Fatalf("refused submission changed job set: count=%d, want two original producers", count)
			}
		})
	}
}
