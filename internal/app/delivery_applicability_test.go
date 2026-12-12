package app

import (
	"testing"

	"energy-mk/internal/schedule/model"
)

func TestDeliveryRejectsUnknownApplicableSnapshot(t *testing.T) {
	snapshots := []model.Snapshot{
		{ID: "today", Region: "dnipro", Operator: "dnem", UnavailableReason: "schedule_may_not_apply"},
		{ID: "other", Region: "dnipro", Operator: "cek"},
	}
	if deliverySnapshotApplicable(snapshots, "today") {
		t.Fatal("unknown applicability permitted delivery")
	}
	if !deliverySnapshotApplicable(snapshots, "other") {
		t.Fatal("unrelated operator was suppressed")
	}
	if deliverySnapshotApplicable(snapshots, "missing") {
		t.Fatal("missing current publication permitted delivery")
	}
}
