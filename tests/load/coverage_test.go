package load_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/testutil"
)

// wantTrialQueues returns the verified trial identifiers 1.1–6.2 built from
// scratch so the expectation is independent of the registry implementation.
func wantTrialQueues() []string {
	queues := make([]string, 0, 12)
	for group := 1; group <= 6; group++ {
		for half := 1; half <= 2; half++ {
			queues = append(queues, fmt.Sprintf("%d.%d", group, half))
		}
	}
	return queues
}

// TestTrialCoverageAndMappingAcceptance records the private-trial coverage
// contract: exactly the two agreed regions are enabled and polled, their
// verified queue identifiers resolve, every other declared region stays
// disabled and unpolled, and unmapped identifiers surface as health gaps.
func TestTrialCoverageAndMappingAcceptance(t *testing.T) {
	registry, err := source.NewRegionRegistry(source.DefaultRegions())
	if err != nil {
		t.Fatalf("build default region registry: %v", err)
	}

	t.Run("only the two agreed regions are declared enabled", func(t *testing.T) {
		regions := source.DefaultRegions()
		if len(regions) != 26 {
			t.Fatalf("declared regions = %d, want 26", len(regions))
		}

		enabled := make([]string, 0, len(regions))
		for _, region := range regions {
			if region.Enabled {
				enabled = append(enabled, string(region.ID))
			}
			if got := registry.Enabled(region.ID); got != region.Enabled {
				t.Fatalf("registry.Enabled(%s) = %v, want %v", region.ID, got, region.Enabled)
			}
			if region.Enabled {
				continue
			}
			if len(region.Operators) != 0 {
				t.Fatalf("disabled region %s declares operators %v, want none", region.ID, region.Operators)
			}
			if _, err := registry.ResolveQueue(region.ID, "any", "1.1"); !errors.Is(err, apperr.ErrRegionUnsupported) {
				t.Fatalf("resolve queue in disabled region %s: error = %v, want ErrRegionUnsupported", region.ID, err)
			}
			if gaps := registry.MappingGaps(region.ID, []source.ObservedQueue{{OperatorName: "any", External: "1.1"}}); len(gaps) != 0 {
				t.Fatalf("mapping gaps for disabled region %s = %v, want none", region.ID, gaps)
			}
		}
		slices.Sort(enabled)
		if !slices.Equal(enabled, []string{"dnipro", "mykolaiv"}) {
			t.Fatalf("enabled regions = %v, want [dnipro mykolaiv]", enabled)
		}

		polled := make([]string, 0, len(enabled))
		for _, region := range registry.EnabledRegions() {
			polled = append(polled, string(region.ID))
		}
		slices.Sort(polled)
		if !slices.Equal(polled, []string{"dnipro", "mykolaiv"}) {
			t.Fatalf("pollable regions = %v, want [dnipro mykolaiv]", polled)
		}
		if registry.RequiresOperator("dnipro") != true {
			t.Fatal("dnipro must require an operator choice")
		}
		if registry.RequiresOperator("mykolaiv") != false {
			t.Fatal("mykolaiv must not require an operator choice")
		}
		if got := len(registry.Operators("dnipro")); got != 2 {
			t.Fatalf("dnipro operators = %d, want 2", got)
		}
		if got := len(registry.Operators("mykolaiv")); got != 1 {
			t.Fatalf("mykolaiv operators = %d, want 1", got)
		}
	})

	h := newHarness(t, map[string][]byte{
		"mykolaiv": gapPageMykolaiv(t),
		"dnipro":   gapPageDnipro(t),
		// Installed so an accidental poll of a disabled region would be
		// observable rather than failing on a missing fixture.
		"lviv": trialPage(t),
	}, nil)

	cases := []struct {
		region     string
		operator   string
		operatorID string
	}{
		{region: "mykolaiv", operator: "Миколаївобленерго", operatorID: "mykolaivoblenergo"},
		{region: "dnipro", operator: "ДнЕМ (ДТЕК)", operatorID: "dnem"},
		{region: "dnipro", operator: "ЦЕК", operatorID: "tsek"},
	}

	t.Run("every trial queue resolves for every operator", func(t *testing.T) {
		expected := wantTrialQueues()
		for _, testCase := range cases {
			if !registry.Enabled(model.RegionID(testCase.region)) {
				t.Fatalf("region %s is not enabled", testCase.region)
			}
			for _, queue := range expected {
				resolved, err := registry.ResolveQueue(model.RegionID(testCase.region), testCase.operator, queue)
				if err != nil {
					t.Fatalf("resolve %s/%s/%s: %v", testCase.region, testCase.operator, queue, err)
				}
				if resolved.Region != model.RegionID(testCase.region) ||
					resolved.Operator != model.OperatorID(testCase.operatorID) ||
					resolved.Queue != model.QueueKey(queue) {
					t.Fatalf("resolve %s/%s/%s = %+v", testCase.region, testCase.operator, queue, resolved)
				}
			}

			// The seeded catalogue must agree with the registry.
			if got := testutil.MustCount(t, h.db,
				`SELECT COUNT(*) FROM queue_mappings WHERE source_id='ranok' AND region_id=? AND operator_id=?`,
				testCase.region, testCase.operatorID); got != len(expected) {
				t.Fatalf("%s/%s mapping rows = %d, want %d", testCase.region, testCase.operatorID, got, len(expected))
			}
			externals := queryStrings(t, h.db,
				`SELECT external_id FROM queue_mappings WHERE source_id='ranok' AND region_id=? AND operator_id=? ORDER BY external_id`,
				testCase.region, testCase.operatorID)
			if !slices.Equal(externals, expected) {
				t.Fatalf("%s/%s mapped identifiers = %v, want %v", testCase.region, testCase.operatorID, externals, expected)
			}
			queueKeys := queryStrings(t, h.db,
				`SELECT queue_key FROM queues WHERE region_id=? AND operator_id=? ORDER BY queue_key`,
				testCase.region, testCase.operatorID)
			if !slices.Equal(queueKeys, expected) {
				t.Fatalf("%s/%s declared queues = %v, want %v", testCase.region, testCase.operatorID, queueKeys, expected)
			}
		}
	})

	t.Run("unmapped identifiers are gaps and never guessed", func(t *testing.T) {
		for _, testCase := range cases {
			for _, external := range []string{"6.3", "7.1", "60"} {
				if _, err := registry.ResolveQueue(model.RegionID(testCase.region), testCase.operator, external); !errors.Is(err, apperr.ErrUnmappedQueue) {
					t.Fatalf("resolve %s/%s/%s: error = %v, want ErrUnmappedQueue",
						testCase.region, testCase.operator, external, err)
				}
			}
		}

		observed := []source.ObservedQueue{
			{OperatorName: "ДнЕМ (ДТЕК)", External: "7.1"},
			{OperatorName: "ЦЕК", External: "7.2"},
			{OperatorName: "ДнЕМ (ДТЕК)", External: "7.1"},
			{OperatorName: "ДнЕМ (ДТЕК)", External: "1.1"},
		}
		gaps := registry.MappingGaps("dnipro", observed)
		if want := []string{"ДнЕМ (ДТЕК)/7.1", "ЦЕК/7.2"}; !slices.Equal(gaps, want) {
			t.Fatalf("dnipro mapping gaps = %v, want %v", gaps, want)
		}
		if gaps := registry.MappingGaps("mykolaiv", []source.ObservedQueue{{OperatorName: "Миколаївобленерго", External: "1.1"}}); len(gaps) != 0 {
			t.Fatalf("mykolaiv mapping gaps for mapped identifiers = %v, want none", gaps)
		}
	})

	t.Run("a polling round touches enabled regions once and records gaps", func(t *testing.T) {
		if err := h.pipe.PollRound(context.Background()); err != nil {
			t.Fatalf("poll round: %v", err)
		}

		hits := h.rec.ranokHits()
		if len(hits) != 2 {
			t.Fatalf("source requests = %d, want 2", len(hits))
		}
		perRegion := make(map[string]int, 2)
		for _, hit := range hits {
			perRegion[hit.region]++
		}
		for _, region := range []string{"mykolaiv", "dnipro"} {
			if perRegion[region] != 1 {
				t.Fatalf("requests for %s = %d, want 1 (per-region counts: %v)", region, perRegion[region], perRegion)
			}
		}
		if perRegion["lviv"] != 0 {
			t.Fatalf("disabled region lviv was polled %d times", perRegion["lviv"])
		}

		// Health is recorded only for polled regions, with the published
		// unmapped identifiers as gaps.
		if got := testutil.MustCount(t, h.db, `SELECT COUNT(*) FROM source_health`); got != 2 {
			t.Fatalf("source health rows = %d, want 2", got)
		}
		for region, wantGaps := range map[string][]string{
			"mykolaiv": {"Миколаївобленерго/7.1"},
			"dnipro":   {"ДнЕМ (ДТЕК)/7.1", "ЦЕК/7.2"},
		} {
			var declared, enabled int
			var raw string
			if err := h.db.QueryRow(
				`SELECT declared, enabled, mapping_gaps FROM source_health WHERE source_id='ranok' AND region_id=?`,
				region).Scan(&declared, &enabled, &raw); err != nil {
				t.Fatalf("read health for %s: %v", region, err)
			}
			if declared != 1 || enabled != 1 {
				t.Fatalf("%s health declared/enabled = %d/%d, want 1/1", region, declared, enabled)
			}
			var gaps []string
			if err := json.Unmarshal([]byte(raw), &gaps); err != nil {
				t.Fatalf("decode mapping gaps for %s: %v", region, err)
			}
			if !slices.Equal(gaps, wantGaps) {
				t.Fatalf("%s mapping gaps = %v, want %v", region, gaps, wantGaps)
			}
		}

		// Only enabled regions and verified operators produced snapshots.
		regions := queryStrings(t, h.db, `SELECT DISTINCT region_id FROM snapshots ORDER BY region_id`)
		if want := []string{"dnipro", "mykolaiv"}; !slices.Equal(regions, want) {
			t.Fatalf("snapshot regions = %v, want %v", regions, want)
		}
		operators := queryStrings(t, h.db, `SELECT DISTINCT operator_id FROM snapshots WHERE region_id='dnipro' ORDER BY operator_id`)
		if want := []string{"dnem", "tsek"}; !slices.Equal(operators, want) {
			t.Fatalf("dnipro snapshot operators = %v, want %v", operators, want)
		}
	})
}

// queryStrings returns one string column for every matching row.
func queryStrings(t *testing.T, db *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(query, args...)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatalf("scan %q: %v", query, err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read %q: %v", query, err)
	}
	return values
}
