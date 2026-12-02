package alert

import (
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func deltaWindow(t *testing.T, startLocal, endLocal string, certainty model.Certainty) model.Interval {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	start, err := time.ParseInLocation("2006-01-02 15:04", "2026-11-17 "+startLocal, location)
	if err != nil {
		t.Fatalf("parse start: %v", err)
	}
	end, err := time.ParseInLocation("2006-01-02 15:04", "2026-11-17 "+endLocal, location)
	if err != nil {
		t.Fatalf("parse end: %v", err)
	}
	return model.Interval{
		DateLabel: "2026-11-17",
		Start:     start,
		End:       end,
		Certainty: certainty,
	}
}

func deltaWindowRange(iv model.Interval) (string, string) {
	return iv.Start.In(time.FixedZone("EET", 2*60*60)).Format("15:04"),
		iv.End.In(time.FixedZone("EET", 2*60*60)).Format("15:04")
}

type deltaEventShape struct {
	kind string
	from string
	to   string
}

func shapesOf(edits []WindowEdit) []deltaEventShape {
	shapes := make([]deltaEventShape, 0, len(edits))
	for _, edit := range edits {
		shape := deltaEventShape{kind: string(edit.Kind)}
		if edit.Previous != nil {
			shape.from = rangeText(*edit.Previous)
		}
		if edit.Current != nil {
			shape.to = rangeText(*edit.Current)
		}
		shapes = append(shapes, shape)
	}
	return shapes
}

func rangeText(iv model.Interval) string {
	start, end := deltaWindowRange(iv)
	return start + "–" + end
}

func TestDiffWindowsExactDelta(t *testing.T) {
	definite := model.CertaintyDefinite
	possible := model.CertaintyPossible

	t.Run("identical tuples produce nothing", func(t *testing.T) {
		old := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		now := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		if got := DiffWindows(old, now); len(got) != 0 {
			t.Fatalf("edits = %+v, want none", shapesOf(got))
		}
	})

	t.Run("identical instants in different representations produce nothing", func(t *testing.T) {
		kyiv, err := time.LoadLocation("Europe/Kyiv")
		if err != nil {
			t.Fatalf("load Kyiv: %v", err)
		}
		// A monotonic reading and distinct location pointers describe the same
		// instants; only the instants may decide equality.
		base := time.Now().Add(48 * time.Hour)
		old := []model.Interval{{
			DateLabel: "2026-11-17",
			Start:     base,
			End:       base.Add(time.Hour),
			Certainty: definite,
		}}
		now := []model.Interval{{
			DateLabel: "2026-11-17",
			Start:     base.In(time.FixedZone("UTC+2", 2*60*60)),
			End:       base.Add(time.Hour).In(kyiv),
			Certainty: definite,
		}}
		if got := DiffWindows(old, now); len(got) != 0 {
			t.Fatalf("edits = %+v, want none", shapesOf(got))
		}
	})

	t.Run("certainty change compares instants, not representations", func(t *testing.T) {
		base := time.Now().Add(48 * time.Hour)
		other := time.FixedZone("UTC+2", 2*60*60)
		old := []model.Interval{{
			DateLabel: "2026-11-17",
			Start:     base,
			End:       base.Add(time.Hour),
			Certainty: definite,
		}}
		now := []model.Interval{{
			DateLabel: "2026-11-17",
			Start:     base.In(other),
			End:       base.Add(time.Hour).In(other),
			Certainty: possible,
		}}
		got := DiffWindows(old, now)
		if len(got) != 1 || got[0].Kind != status.ChangeCertainty {
			t.Fatalf("edits = %+v, want one certainty edit", shapesOf(got))
		}
	})

	t.Run("same range certainty change is one edit", func(t *testing.T) {
		old := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		now := []model.Interval{deltaWindow(t, "10:00", "11:00", possible)}
		got := DiffWindows(old, now)
		want := []deltaEventShape{{kind: string(status.ChangeCertainty), from: "10:00–11:00", to: "10:00–11:00"}}
		if diff := shapesOf(got); len(diff) != 1 || diff[0] != want[0] {
			t.Fatalf("edits = %+v, want %+v", diff, want)
		}
	})

	t.Run("shared start moves the end", func(t *testing.T) {
		old := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		now := []model.Interval{deltaWindow(t, "10:00", "12:00", definite)}
		got := DiffWindows(old, now)
		want := []deltaEventShape{{kind: string(status.ChangeRescheduled), from: "10:00–11:00", to: "10:00–12:00"}}
		if diff := shapesOf(got); len(diff) != 1 || diff[0] != want[0] {
			t.Fatalf("edits = %+v, want %+v", diff, want)
		}
	})

	t.Run("shared end moves the start", func(t *testing.T) {
		old := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		now := []model.Interval{deltaWindow(t, "09:00", "11:00", definite)}
		got := DiffWindows(old, now)
		want := []deltaEventShape{{kind: string(status.ChangeRescheduled), from: "10:00–11:00", to: "09:00–11:00"}}
		if diff := shapesOf(got); len(diff) != 1 || diff[0] != want[0] {
			t.Fatalf("edits = %+v, want %+v", diff, want)
		}
	})

	t.Run("mixed current removal and distant addition stay two edits", func(t *testing.T) {
		old := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		now := []model.Interval{deltaWindow(t, "20:00", "21:00", definite)}
		got := DiffWindows(old, now)
		want := []deltaEventShape{
			{kind: string(status.ChangeRemoved), from: "10:00–11:00"},
			{kind: string(status.ChangeAdded), to: "20:00–21:00"},
		}
		diff := shapesOf(got)
		if len(diff) != len(want) {
			t.Fatalf("edits = %+v, want %+v", diff, want)
		}
		for i := range want {
			if diff[i] != want[i] {
				t.Fatalf("edit %d = %+v, want %+v", i, diff[i], want[i])
			}
		}
	})

	t.Run("ambiguous boundary pairing stays standalone", func(t *testing.T) {
		old := []model.Interval{deltaWindow(t, "10:00", "11:00", definite)}
		now := []model.Interval{
			deltaWindow(t, "10:00", "12:00", definite),
			deltaWindow(t, "09:00", "11:00", definite),
		}
		got := DiffWindows(old, now)
		diff := shapesOf(got)
		if len(diff) != 3 {
			t.Fatalf("edits = %+v, want three standalone edits", diff)
		}
		for _, edit := range diff {
			if edit.kind == string(status.ChangeRescheduled) {
				t.Fatalf("ambiguous pair produced a moved event: %+v", diff)
			}
		}
	})

	t.Run("one added window shared by two removals stays standalone", func(t *testing.T) {
		old := []model.Interval{
			deltaWindow(t, "10:00", "11:00", definite),
			deltaWindow(t, "10:00", "12:00", definite),
		}
		now := []model.Interval{deltaWindow(t, "10:00", "13:00", definite)}
		got := DiffWindows(old, now)
		diff := shapesOf(got)
		if len(diff) != 3 {
			t.Fatalf("edits = %+v, want three standalone edits", diff)
		}
		for _, edit := range diff {
			if edit.kind == string(status.ChangeRescheduled) {
				t.Fatalf("ambiguous pair produced a moved event: %+v", diff)
			}
		}
	})

	t.Run("deterministic chronological order", func(t *testing.T) {
		old := []model.Interval{
			deltaWindow(t, "20:00", "21:00", definite),
			deltaWindow(t, "10:00", "11:00", definite),
		}
		now := []model.Interval{
			deltaWindow(t, "22:00", "23:00", definite),
			deltaWindow(t, "12:00", "13:00", definite),
		}
		first := shapesOf(DiffWindows(old, now))
		second := shapesOf(DiffWindows(now, old))
		if len(first) != 4 || len(second) != 4 {
			t.Fatalf("edits = %+v / %+v, want two added and two removed", first, second)
		}
		for i := 1; i < len(first); i++ {
			if first[i-1].to != "" && first[i-1].to > first[i].to && first[i].to != "" {
				t.Fatalf("added edits are not chronological: %+v", first)
			}
		}
	})
}
