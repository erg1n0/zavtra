package app

import (
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
	"testing"
)

func TestSelectedRevisionRequiresUniqueMatchingSnapshot(t *testing.T) {
	view := telegram.DayView{Region: "mykolaiv", Operator: "offenergy", Queue: "4.1", Source: "official", Label: "2026-12-08"}
	s := model.Snapshot{Region: view.Region, Operator: view.Operator, Queue: view.Queue, Source: view.Source, DateLabel: view.Label, Provenance: model.Provenance{Digest: "abc"}}
	if got := selectedRevisionSnapshot([]model.Snapshot{s}, view); got == nil || got.Provenance.Digest != "abc" {
		t.Fatal("matching provenance missing")
	}
	if got := selectedRevisionSnapshot([]model.Snapshot{s, s}, view); got != nil {
		t.Fatal("ambiguous provenance accepted")
	}
	s.Source = "other"
	if got := selectedRevisionSnapshot([]model.Snapshot{s}, view); got != nil {
		t.Fatal("wrong source accepted")
	}
}
