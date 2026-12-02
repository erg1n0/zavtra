package model_test

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func kyiv(t *testing.T, value string) time.Time {
	t.Helper()
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Europe/Kyiv: %v", err)
	}
	parsed, err := time.ParseInLocation("2006-01-02 15:04", value, loc)
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed
}

func TestPublicationStateValues(t *testing.T) {
	tests := map[model.PublicationState]bool{
		model.StateScheduled:            true,
		model.StateNoScheduledOutages:   true,
		model.StateUnpublished:          true,
		model.StateUnknown:              true,
		model.PublicationState(""):      false,
		model.PublicationState("other"): false,
	}

	for state, want := range tests {
		if got := state.Valid(); got != want {
			t.Errorf("PublicationState(%q).Valid() = %v, want %v", state, got, want)
		}
	}

	for state, want := range map[model.PublicationState]string{
		model.StateScheduled:          "scheduled",
		model.StateNoScheduledOutages: "no_scheduled_outages",
		model.StateUnpublished:        "unpublished",
		model.StateUnknown:            "unknown",
	} {
		if string(state) != want {
			t.Errorf("publication state = %q, want %q", state, want)
		}
	}
}

func TestCertaintyValues(t *testing.T) {
	tests := map[model.Certainty]bool{
		model.CertaintyDefinite:   true,
		model.CertaintyPossible:   true,
		model.Certainty(""):       false,
		model.Certainty("likely"): false,
	}

	for certainty, want := range tests {
		if got := certainty.Valid(); got != want {
			t.Errorf("Certainty(%q).Valid() = %v, want %v", certainty, got, want)
		}
	}

	if model.CertaintyDefinite != "definite" {
		t.Errorf("CertaintyDefinite = %q, want %q", model.CertaintyDefinite, "definite")
	}
	if model.CertaintyPossible != "possible" {
		t.Errorf("CertaintyPossible = %q, want %q", model.CertaintyPossible, "possible")
	}
}

func TestIntervalValidate(t *testing.T) {
	valid := model.Interval{
		ID:        "mykolaiv-1.1-2026-11-17-330-360",
		Queue:     "1.1",
		DateLabel: "2026-11-17",
		Start:     kyiv(t, "2026-11-17 05:30"),
		End:       kyiv(t, "2026-11-17 06:00"),
		Certainty: model.CertaintyDefinite,
	}

	tests := []struct {
		name    string
		mutate  func(*model.Interval)
		wantErr bool
	}{
		{"valid", func(*model.Interval) {}, false},
		{"valid possible", func(i *model.Interval) { i.Certainty = model.CertaintyPossible }, false},
		{"missing queue", func(i *model.Interval) { i.Queue = "" }, true},
		{"missing id", func(i *model.Interval) { i.ID = "" }, true},
		{"missing date label", func(i *model.Interval) { i.DateLabel = "" }, true},
		{"missing start", func(i *model.Interval) { i.Start = time.Time{} }, true},
		{"missing end", func(i *model.Interval) { i.End = time.Time{} }, true},
		{"end before start", func(i *model.Interval) { i.End = i.Start.Add(-time.Minute) }, true},
		{"end equal start", func(i *model.Interval) { i.End = i.Start }, true},
		{"unknown certainty", func(i *model.Interval) { i.Certainty = "maybe" }, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			interval := valid
			tt.mutate(&interval)

			err := interval.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Interval.Validate() = nil, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Interval.Validate() = %v, want nil", err)
			}
			if err != nil {
				assertMessageShape(t, err)
			}
		})
	}
}

func TestSnapshotValidate(t *testing.T) {
	interval := model.Interval{
		ID:        "mykolaiv-1.1-2026-11-17-330-360",
		Queue:     "1.1",
		DateLabel: "2026-11-17",
		Start:     kyiv(t, "2026-11-17 05:30"),
		End:       kyiv(t, "2026-11-17 06:00"),
		Certainty: model.CertaintyDefinite,
	}
	published := kyiv(t, "2026-11-16 18:00")

	valid := model.Snapshot{
		ID:        "snapshot-1",
		Source:    "ranok",
		Region:    "mykolaiv",
		Operator:  "mykolaivoblenergo",
		Queue:     "1.1",
		DateLabel: "2026-11-17",
		State:     model.StateScheduled,
		Intervals: []model.Interval{interval},
		Provenance: model.Provenance{
			Source:          "ranok",
			PayloadVersion:  "ranok-v1",
			Digest:          "abc123",
			FetchedAt:       kyiv(t, "2026-11-16 18:05"),
			FirstObservedAt: kyiv(t, "2026-11-16 18:05"),
			PublishedAt:     published,
			HasPublishedAt:  true,
		},
	}

	tests := []struct {
		name    string
		mutate  func(*model.Snapshot)
		wantErr bool
	}{
		{"valid scheduled", func(*model.Snapshot) {}, false},
		{"valid explicit empty publication", func(s *model.Snapshot) {
			s.State = model.StateNoScheduledOutages
			s.Intervals = nil
		}, false},
		{"missing source", func(s *model.Snapshot) { s.Source = "" }, true},
		{"missing region", func(s *model.Snapshot) { s.Region = "" }, true},
		{"missing operator", func(s *model.Snapshot) { s.Operator = "" }, true},
		{"missing queue", func(s *model.Snapshot) { s.Queue = "" }, true},
		{"unknown state", func(s *model.Snapshot) { s.State = "loading" }, true},
		{"scheduled without intervals", func(s *model.Snapshot) { s.Intervals = nil }, true},
		{"empty state with intervals", func(s *model.Snapshot) {
			s.State = model.StateNoScheduledOutages
		}, true},
		{"interval queue differs", func(s *model.Snapshot) { s.Intervals[0].Queue = "2.1" }, true},
		{"interval date label differs", func(s *model.Snapshot) { s.Intervals[0].DateLabel = "2026-11-18" }, true},
		{"interval invalid", func(s *model.Snapshot) { s.Intervals[0].End = s.Intervals[0].Start }, true},
		{"publication time without flag", func(s *model.Snapshot) { s.Provenance.HasPublishedAt = false }, true},
		{"flag without publication time", func(s *model.Snapshot) { s.Provenance.PublishedAt = time.Time{} }, true},
		{"missing payload version", func(s *model.Snapshot) { s.Provenance.PayloadVersion = "" }, true},
		{"missing digest", func(s *model.Snapshot) { s.Provenance.Digest = "" }, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snapshot := valid
			snapshot.Intervals = append([]model.Interval(nil), valid.Intervals...)
			tt.mutate(&snapshot)

			err := snapshot.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Snapshot.Validate() = nil, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Snapshot.Validate() = %v, want nil", err)
			}
			if err != nil {
				assertMessageShape(t, err)
			}
		})
	}
}

func TestSourceHealthValidate(t *testing.T) {
	valid := model.SourceHealth{Source: "ranok", Region: "mykolaiv"}

	tests := []struct {
		name    string
		mutate  func(*model.SourceHealth)
		wantErr bool
	}{
		{"valid", func(*model.SourceHealth) {}, false},
		{"degrades with failures", func(h *model.SourceHealth) { h.ConsecutiveFailures = 3 }, false},
		{"missing source", func(h *model.SourceHealth) { h.Source = "" }, true},
		{"missing region", func(h *model.SourceHealth) { h.Region = "" }, true},
		{"negative failures", func(h *model.SourceHealth) { h.ConsecutiveFailures = -1 }, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			health := valid
			tt.mutate(&health)

			err := health.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("SourceHealth.Validate() = nil, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("SourceHealth.Validate() = %v, want nil", err)
			}
			if err != nil {
				assertMessageShape(t, err)
			}
		})
	}
}

func assertMessageShape(t *testing.T, err error) {
	t.Helper()
	message := err.Error()
	if message == "" {
		t.Fatal("error message is empty")
	}
	if strings.HasSuffix(message, ".") || strings.HasSuffix(message, "!") || strings.HasSuffix(message, "?") {
		t.Errorf("error message %q has trailing punctuation", message)
	}
	if message != strings.ToLower(message) {
		t.Errorf("error message %q is not lowercase", message)
	}
}
