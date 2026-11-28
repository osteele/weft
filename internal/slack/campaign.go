package slack

import (
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/logcache"
)

// SendCampaignNotification sends a Slack message summarizing a completed campaign.
// Errors are logged but not returned — notification failure should not affect the campaign lifecycle.
func SendCampaignNotification(database *sql.DB, campaign db.Campaign) {
	instances, err := db.GetCampaignInstances(database, campaign.ID)
	if err != nil {
		slog.Warn("failed to get campaign instances", "component", "slack", "campaign_id", campaign.ID, "error", err)
		return
	}

	// Collect job logs for LLM summarization
	jobLogs := collectJobLogs(database, instances)

	msg := FormatCampaignMessage(campaign, instances)
	if summary := summarizeJobLogs(jobLogs); summary != "" {
		msg += "\n\n" + summary
	}
	if err := Post(msg); err != nil {
		slog.Warn("failed to send campaign notification", "component", "slack", "campaign_id", campaign.ID, "error", err)
	}
}

// FormatCampaignMessage builds the Slack notification text for a completed campaign.
func FormatCampaignMessage(campaign db.Campaign, instances []*db.Launch) string {
	var succeeded, failed, cancelled int
	for _, inst := range instances {
		switch inst.Status {
		case db.LaunchStatusCompleted:
			succeeded++
		case db.LaunchStatusFailed:
			failed++
		case db.LaunchStatusCancelled:
			cancelled++
		}
	}

	elapsed := campaignDuration(campaign)

	var b strings.Builder
	fmt.Fprintf(&b, "Campaign %d %s", campaign.ID, campaign.Status)

	var counts []string
	if succeeded > 0 {
		counts = append(counts, fmt.Sprintf("%d succeeded", succeeded))
	}
	if failed > 0 {
		counts = append(counts, fmt.Sprintf("%d failed", failed))
	}
	if cancelled > 0 {
		counts = append(counts, fmt.Sprintf("%d cancelled", cancelled))
	}
	if len(counts) > 0 {
		fmt.Fprintf(&b, " (%s", strings.Join(counts, ", "))
		if elapsed != "" {
			fmt.Fprintf(&b, ", %s elapsed", elapsed)
		}
		b.WriteString(")")
	} else if elapsed != "" {
		fmt.Fprintf(&b, " (%s elapsed)", elapsed)
	}

	for _, inst := range instances {
		icon := "✓"
		if inst.Status == db.LaunchStatusFailed {
			icon = "✗"
		} else if inst.Status == db.LaunchStatusCancelled {
			icon = "–"
		}

		gpu := inst.DisplayGPUSpec()
		if gpu == "" {
			gpu = "unknown GPU"
		}

		dur := instanceDuration(inst)
		durStr := ""
		if dur != "" {
			durStr = " — " + dur
		}

		fmt.Fprintf(&b, "\n  %s instance %d on %s%s", icon, inst.ID, gpu, durStr)
	}

	return b.String()
}

// collectJobLogs gathers cached log content for all jobs across the campaign's instances.
func collectJobLogs(database *sql.DB, instances []*db.Launch) map[int64]string {
	logs := make(map[int64]string)
	for _, inst := range instances {
		jobs, err := db.GetLaunchJobsIncludingAttempts(database, inst.ID)
		if err != nil {
			continue
		}
		for _, job := range jobs {
			if _, exists := logs[job.ID]; exists {
				continue
			}
			var content string
			if job.LatestRunID != nil && *job.LatestRunID > 0 {
				content, err = logcache.ReadForRun(job.ID, *job.LatestRunID)
			} else if hedged, hedgeErr := db.IsHedgedJob(database, job.ID); hedgeErr == nil && !hedged {
				content, err = logcache.Read(job.ID)
			} else {
				continue
			}
			if err != nil || content == "" {
				continue
			}
			logs[job.ID] = content
		}
	}
	return logs
}

func campaignDuration(c db.Campaign) string {
	if c.EndedAt == nil {
		return ""
	}
	d := time.Duration(*c.EndedAt-c.CreatedAt) * time.Second
	return formatDuration(d)
}

func instanceDuration(inst *db.Launch) string {
	if inst.EndedAt == nil {
		return ""
	}
	start := inst.CreatedAt
	if inst.LaunchedAt != nil {
		start = *inst.LaunchedAt
	}
	d := time.Duration(*inst.EndedAt-start) * time.Second
	return formatDuration(d)
}

func formatDuration(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh%dm", h, m)
}
