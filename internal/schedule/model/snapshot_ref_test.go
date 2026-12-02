package model_test

import (
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func snapshotRefFixture() model.Snapshot {
	published := time.Date(2026, 11, 16, 18, 0, 0, 0, time.UTC)
	return model.Snapshot{
		ID:        "snap-1",
		DateLabel: "2026-11-17",
		Provenance: model.Provenance{
			Source:          "ranok",
			PayloadVersion:  "ranok-v1",
			Digest:          "digest-1",
			FetchedAt:       published.Add(5 * time.Minute),
			FirstObservedAt: published.Add(5 * time.Minute),
			PublishedAt:     published,
			HasPublishedAt:  true,
			OffsetMismatch:  true,
		},
	}
}

func TestSnapshotRefCarriesIdentityAndFullProvenance(t *testing.T) {
	snap := snapshotRefFixture()

	got := snap.Ref()
	want := model.SnapshotRef{ID: "snap-1", DateLabel: "2026-11-17", Provenance: snap.Provenance}
	if got != want {
		t.Fatalf("Ref() = %+v, want %+v", got, want)
	}
	if got.Provenance != snap.Provenance {
		t.Fatalf("provenance = %+v, want the complete provenance copied", got.Provenance)
	}
}

func TestSnapshotRefIdentityComparesWholeProvenance(t *testing.T) {
	base := snapshotRefFixture()
	other := base
	other.ID = "snap-2"
	if base.Ref() == other.Ref() {
		t.Fatal("distinct snapshot ids compare equal, want distinct identities")
	}

	samePublicationAndId := base
	samePublicationAndId.Provenance.FetchedAt = base.Provenance.FetchedAt.Add(time.Minute)
	if base.Ref() == samePublicationAndId.Ref() {
		t.Fatal("a differing fetch time compares equal, want full-provenance identity")
	}
}

func TestZeroSnapshotRefIsUnknown(t *testing.T) {
	if got := (model.Snapshot{}).Ref(); got != (model.SnapshotRef{}) {
		t.Fatalf("zero snapshot Ref() = %+v, want the zero unknown identity", got)
	}
}
