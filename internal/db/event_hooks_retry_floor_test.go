package db

import (
	"context"
	"testing"
	"time"
)

func TestLifecycleHookRetryHonorsFullDelay(t *testing.T) {
	for _, kind := range []string{"retry", "failure", "finish"} {
		for _, fraction := range []time.Duration{0, 900 * time.Millisecond} {
			t.Run(kind+"/"+fraction.String(), func(t *testing.T) {
				database := SetupTestDB(t)
				jobID, err := RecordQueued(database, "host-alpha", t.TempDir(), "true", "retry timing")
				if err != nil {
					t.Fatal(err)
				}
				now := time.Now().Truncate(time.Second).Add(fraction)
				claims, err := ClaimLifecycleHookDeliveries(context.Background(), database, "retry-floor", jobID, 0, now, time.Minute, 1)
				if err != nil || len(claims) != 1 {
					t.Fatalf("initial claim = %v, %v; want one real delivery", claims, err)
				}
				delivery := claims[0]
				var won bool
				switch kind {
				case "retry":
					won, err = RecordLifecycleHookRetry(database, delivery, "acknowledged", now, time.Second)
				case "failure":
					won, err = RecordLifecycleHookFailure(database, delivery, "failed", now, time.Second)
				case "finish":
					won, err = FinishLifecycleHookDelivery(database, delivery.Event.EventID, delivery.HookID, delivery.LeaseToken, "retry", "acknowledged", now, time.Second)
				}
				if err != nil || !won {
					t.Fatalf("release claimed delivery = %v, %v", won, err)
				}
				deadline := now.Add(time.Second)
				early, err := ClaimLifecycleHookDeliveries(context.Background(), database, "retry-floor", jobID, 0, deadline.Add(-time.Nanosecond), time.Minute, 1)
				if err != nil || len(early) != 0 {
					t.Fatalf("claim before full delay = %v, %v; want no early redispatch", early, err)
				}
				due := deadline.Truncate(time.Second)
				if deadline.Nanosecond() != 0 {
					due = due.Add(time.Second)
				}
				after, err := ClaimLifecycleHookDeliveries(context.Background(), database, "retry-floor", jobID, 0, due, time.Minute, 1)
				if err != nil || len(after) != 1 || after[0].Event.EventID != delivery.Event.EventID {
					t.Fatalf("claim at representable deadline = %v, %v; want original delivery", after, err)
				}
			})
		}
	}
}
