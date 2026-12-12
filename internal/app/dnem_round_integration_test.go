package app

import (
	"context"
	"strings"
	"testing"

	"energy-mk/internal/store"
)

func TestDNEMRoundPublishesDynamicQueueWithSnapshots(t *testing.T) {
	f := newPipelineFixture(t)
	body := string(f.fake.pages["dnipro"])
	body = strings.ReplaceAll(body, `data-q="1.1"`, `data-q="91.7"`)
	f.fake.pages["dnipro"] = []byte(body)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll: %v", err)
	}
	publication, err := store.CurrentDNEMPublication(context.Background(), f.db)
	if err != nil {
		t.Fatalf("publication: %v", err)
	}
	found := false
	for _, q := range publication.QueueIDs {
		if q == "91.7" {
			found = true
		}
	}
	if !found {
		t.Fatalf("dynamic queue absent from publication: %v", publication.QueueIDs)
	}
	if n := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id='dnipro' AND operator_id='dnem' AND queue_key='91.7'`); n == 0 {
		t.Fatal("dynamic queue snapshots missing")
	}
}

func TestDNEMRemovedQueueIsNotLoaded(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	f.fake.pages["dnipro"] = []byte(strings.ReplaceAll(string(f.fake.pages["dnipro"]), `data-q="1.1"`, `data-q="91.7"`))
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	snapshots, err := f.pipe.loadSnapshots(ctx, "dnipro", "dnem", "1.1")
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 0 {
		t.Fatalf("removed queue returned %d historical snapshots", len(snapshots))
	}
}
