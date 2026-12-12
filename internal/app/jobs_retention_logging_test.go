package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/logging"
	"energy-mk/internal/privacy"
)

func seedRetentionSetting(t *testing.T, f *pipelineFixture, key, value string) {
	t.Helper()
	if _, err := f.db.ExecContext(context.Background(),
		`INSERT INTO settings(key,value,updated_at) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at`,
		key, value, formatTime(f.now.Now())); err != nil {
		t.Fatalf("seed retention setting %s: %v", key, err)
	}
}

// TestRetentionPolicyMalformedOverrideLogsOneWarning proves an unparseable
// stored override yields exactly one bounded warning and leaves the policy in
// force.
func TestRetentionPolicyMalformedOverrideLogsOneWarning(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  string
	}{
		{name: "syntax", value: "not-a-number", want: "unparseable"},
		{name: "range", value: "999999999999999999999999", want: "parse_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPipelineFixture(t)
			log, buf := newPollCaptureLogger()
			f.pipe.logger = log
			seedRetentionSetting(t, f, settingDeliveryDays, tc.value)

			policy, err := f.pipe.retentionPolicy(context.Background())
			if err != nil {
				t.Fatalf("retentionPolicy = %v", err)
			}
			if policy.DeliveryRetention != privacy.DefaultRetentionPolicy().DeliveryRetention {
				t.Fatalf("DeliveryRetention = %v, want the default after a malformed override", policy.DeliveryRetention)
			}
			records := recordsForMessage(t, buf, logging.MsgRetentionOverrideMalformed)
			if len(records) != 1 {
				t.Fatalf("malformed override records = %d, want 1", len(records))
			}
			if records[0]["action"] != settingDeliveryDays {
				t.Errorf("action = %v, want %s", records[0]["action"], settingDeliveryDays)
			}
			if records[0]["reason"] != tc.want {
				t.Errorf("reason = %v, want %s", records[0]["reason"], tc.want)
			}
		})
	}
}

// TestRetentionPolicyValidAndMissingOverridesStayQuiet proves valid and absent
// overrides emit nothing while a valid one still applies.
func TestRetentionPolicyValidAndMissingOverridesStayQuiet(t *testing.T) {
	f := newPipelineFixture(t)
	log, buf := newPollCaptureLogger()
	f.pipe.logger = log

	if _, err := f.pipe.retentionPolicy(context.Background()); err != nil {
		t.Fatalf("retentionPolicy without overrides: %v", err)
	}
	seedRetentionSetting(t, f, settingDeliveryDays, "30")
	policy, err := f.pipe.retentionPolicy(context.Background())
	if err != nil {
		t.Fatalf("retentionPolicy with a valid override: %v", err)
	}
	if policy.DeliveryRetention != 30*24*time.Hour {
		t.Fatalf("DeliveryRetention = %v, want 30 days", policy.DeliveryRetention)
	}
	if got := recordsForMessage(t, buf, logging.MsgRetentionOverrideMalformed); len(got) != 0 {
		t.Fatalf("malformed override records = %d, want 0", len(got))
	}
}

// TestRetentionPolicySQLFailureStaysQuiet proves a storage fault is returned
// without a misleading malformed-override record.
func TestRetentionPolicySQLFailureStaysQuiet(t *testing.T) {
	f := newPipelineFixture(t)
	log, buf := newPollCaptureLogger()
	f.pipe.logger = log
	if _, err := f.db.ExecContext(context.Background(), `DROP TABLE settings`); err != nil {
		t.Fatalf("drop settings: %v", err)
	}
	if _, err := f.pipe.retentionPolicy(context.Background()); err == nil {
		t.Fatal("retentionPolicy = nil, want a storage error")
	}
	if got := recordsForMessage(t, buf, logging.MsgRetentionOverrideMalformed); len(got) != 0 {
		t.Fatalf("malformed override records = %d, want 0", len(got))
	}
}

// TestPurgeRetentionFailureLogsOnce proves a failing purge yields one
// classified error record with an unchanged returned job outcome.
func TestPurgeRetentionFailureLogsOnce(t *testing.T) {
	f := newPipelineFixture(t)
	log, buf := newPollCaptureLogger()
	f.pipe.logger = log
	if _, err := f.db.ExecContext(context.Background(), `DROP TABLE aggregates`); err != nil {
		t.Fatalf("drop aggregates: %v", err)
	}
	if err := f.pipe.purgeRetention(context.Background()); err == nil {
		t.Fatal("purgeRetention = nil, want the injected purge failure")
	}
	records := recordsForMessage(t, buf, logging.MsgRetentionPurgeFailed)
	if len(records) != 1 {
		t.Fatalf("purge failure records = %d, want 1", len(records))
	}
	if records[0]["stage"] != "purge" || records[0]["operation"] != "retention" {
		t.Errorf("purge record stage/operation = %v/%v, want purge/retention",
			records[0]["stage"], records[0]["operation"])
	}
	if class, _ := records[0]["error_class"].(string); class == "" {
		t.Error("purge record has no bounded error_class")
	}
}

// TestPurgeRetentionSuccessStaysQuiet proves a successful purge emits nothing.
func TestPurgeRetentionSuccessStaysQuiet(t *testing.T) {
	f := newPipelineFixture(t)
	log, buf := newPollCaptureLogger()
	f.pipe.logger = log
	if err := f.pipe.purgeRetention(context.Background()); err != nil {
		t.Fatalf("purgeRetention: %v", err)
	}
	if got := recordsForMessage(t, buf, logging.MsgRetentionPurgeFailed); len(got) != 0 {
		t.Fatalf("purge failure records = %d, want 0", len(got))
	}
}
