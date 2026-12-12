package app

import (
	"context"
	"strings"
	"testing"

	"energy-mk/internal/telegram"
)

func TestDNEMWarningReachesAllStatusAdapters(t *testing.T) {
	f := newPipelineFixture(t)
	f.fake.pages["dnipro"] = []byte(strings.Replace(string(f.fake.pages["dnipro"]), `<ul class="queues"`, `<p>Графік погодинних відключень може не діяти</p><ul class="queues"`, 1))
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatal(err)
	}
	adapter := &telegramStatus{pipeline: f.pipe}
	scope := telegram.Scope{Region: "dnipro", Operator: "dnem", Queue: "1.1"}
	now, err := adapter.Now(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	day, err := adapter.Day(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	region, err := adapter.Region(context.Background(), "dnipro")
	if err != nil {
		t.Fatal(err)
	}
	if now.Trust != telegram.TrustApplicabilityUnknown || day.Trust != telegram.TrustApplicabilityUnknown {
		t.Fatalf("now trust %q, day trust %q", now.Trust, day.Trust)
	}
	found := false
	for _, group := range region.Groups {
		for _, view := range group.Queues {
			if group.Operator == "dnem" && view.Queue == "1.1" {
				found = true
				if view.Trust != telegram.TrustApplicabilityUnknown {
					t.Fatalf("region trust %q", view.Trust)
				}
			}
			if group.Operator == "tsek" && view.Trust == telegram.TrustApplicabilityUnknown {
				t.Fatal("warning leaked to tsek")
			}
		}
	}
	if !found {
		t.Fatal("queue missing from region")
	}
}
