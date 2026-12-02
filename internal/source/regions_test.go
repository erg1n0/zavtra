package source_test

import (
	"errors"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func TestDefaultRegionsDeclareAllUkrainianRegionsAndEnableOnlyTheTrial(t *testing.T) {
	regions := source.DefaultRegions()
	if got, want := len(regions), 26; got != want {
		t.Fatalf("declared regions = %d, want %d", got, want)
	}

	seen := make(map[model.RegionID]bool, len(regions))
	var enabled []model.RegionID
	for _, region := range regions {
		if region.ID == "" || region.Name == "" {
			t.Fatalf("region %+v must have an id and a name", region)
		}
		if seen[region.ID] {
			t.Fatalf("duplicate region id %q", region.ID)
		}
		seen[region.ID] = true
		if region.Enabled {
			enabled = append(enabled, region.ID)
		}
	}

	if len(enabled) != 2 || !seen[model.RegionID("mykolaiv")] || !seen[model.RegionID("dnipro")] {
		t.Fatalf("initially enabled regions = %v, want [mykolaiv dnipro]", enabled)
	}
	for id, isEnabled := range map[model.RegionID]bool{"kyiv": false, "lviv": false, "dnipro": true, "mykolaiv": true} {
		if seen[id] != true {
			t.Fatalf("region %q is not declared", id)
		}
		if got := source.RegionEnabled(regions, id); got != isEnabled {
			t.Fatalf("region %q enabled = %v, want %v", id, got, isEnabled)
		}
	}
}

func TestEnabledRegionRequiresVerifiedOperatorAndQueueMappings(t *testing.T) {
	_, err := source.NewRegionRegistry([]source.Region{{ID: "lviv", Name: "Львівська область", Enabled: true}})
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("enabled region without mappings error = %v, want ErrRegionUnsupported", err)
	}

	registry, err := source.NewRegionRegistry([]source.Region{
		{ID: "lviv", Name: "Львівська область", Enabled: false},
	})
	if err != nil {
		t.Fatalf("disabled region without mappings must be accepted: %v", err)
	}
	if registry.Enabled("lviv") {
		t.Fatal("disabled region must not be enabled")
	}
}

func TestMykolaivResolvesItsSingleOperatorWithoutChoosing(t *testing.T) {
	registry := newDefaultRegistry(t)

	if registry.RequiresOperator("mykolaiv") {
		t.Fatal("mykolaiv has one operator, so no operator choice is required")
	}
	operators := registry.Operators("mykolaiv")
	if len(operators) != 1 || operators[0].Name != "Миколаївобленерго" {
		t.Fatalf("mykolaiv operators = %+v, want one Миколаївобленерго", operators)
	}

	resolved, err := registry.ResolveQueue("mykolaiv", "Миколаївобленерго", "3.2")
	if err != nil {
		t.Fatalf("resolve 3.2: %v", err)
	}
	want := source.ResolvedQueue{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "3.2"}
	if resolved != want {
		t.Fatalf("resolved = %+v, want %+v", resolved, want)
	}
}

func TestDniproRequiresOperatorAndScopesQueuesPerOperator(t *testing.T) {
	registry := newDefaultRegistry(t)

	if !registry.RequiresOperator("dnipro") {
		t.Fatal("dnipro has two operators, so an operator choice is required")
	}
	if got := len(registry.Operators("dnipro")); got != 2 {
		t.Fatalf("dnipro operators = %d, want 2", got)
	}

	dnem, err := registry.ResolveQueue("dnipro", "ДнЕМ (ДТЕК)", "1.1")
	if err != nil {
		t.Fatalf("resolve ДнЕМ 1.1: %v", err)
	}
	tsek, err := registry.ResolveQueue("dnipro", "ЦЕК", "1.1")
	if err != nil {
		t.Fatalf("resolve ЦЕК 1.1: %v", err)
	}
	if dnem.Operator == tsek.Operator {
		t.Fatalf("queue 1.1 resolved to the same operator %q for both Dnipro operators", dnem.Operator)
	}
	if dnem.Region != "dnipro" || tsek.Region != "dnipro" || dnem.Queue != "1.1" || tsek.Queue != "1.1" {
		t.Fatalf("unexpected resolutions: %+v and %+v", dnem, tsek)
	}
}

func TestEnabledRegionsPublishAllTwelveQueuesOneOneThroughSixTwo(t *testing.T) {
	registry := newDefaultRegistry(t)
	want := []string{"1.1", "1.2", "2.1", "2.2", "3.1", "3.2", "4.1", "4.2", "5.1", "5.2", "6.1", "6.2"}

	for _, operator := range registry.Operators("mykolaiv") {
		assertQueueSet(t, operator, want)
	}
	operators := registry.Operators("dnipro")
	if len(operators) != 2 {
		t.Fatalf("dnipro operators = %d, want 2", len(operators))
	}
	for _, operator := range operators {
		assertQueueSet(t, operator, want)
	}
}

func TestUnmappedIdentifierIsUnknownAndBecomesAHealthGap(t *testing.T) {
	registry := newDefaultRegistry(t)

	if _, err := registry.ResolveQueue("mykolaiv", "Миколаївобленерго", "7.1"); !errors.Is(err, apperr.ErrUnmappedQueue) {
		t.Fatalf("unmapped queue error = %v, want ErrUnmappedQueue", err)
	}
	if _, err := registry.ResolveQueue("mykolaiv", "Невідомий оператор", "1.1"); !errors.Is(err, apperr.ErrUnmappedQueue) {
		t.Fatalf("unmapped operator error = %v, want ErrUnmappedQueue", err)
	}

	gaps := registry.MappingGaps("mykolaiv", []source.ObservedQueue{
		{OperatorName: "Миколаївобленерго", External: "1.1"},
		{OperatorName: "Миколаївобленерго", External: "7.1"},
		{OperatorName: "Невідомий оператор", External: "2.2"},
	})
	want := []string{"Миколаївобленерго/7.1", "Невідомий оператор/2.2"}
	if len(gaps) != len(want) || gaps[0] != want[0] || gaps[1] != want[1] {
		t.Fatalf("mapping gaps = %v, want %v", gaps, want)
	}
}

func TestDisabledRegionIsNotPollableAndReportsNoGaps(t *testing.T) {
	registry := newDefaultRegistry(t)

	if !registry.Enabled("mykolaiv") || !registry.Enabled("dnipro") {
		t.Fatal("trial regions must be enabled")
	}
	for _, id := range []model.RegionID{"kyiv", "lviv", "crimea"} {
		if registry.Enabled(id) {
			t.Fatalf("region %q must stay disabled", id)
		}
		if _, err := registry.ResolveQueue(id, "anything", "1.1"); !errors.Is(err, apperr.ErrRegionUnsupported) {
			t.Fatalf("resolve in disabled region %q error = %v, want ErrRegionUnsupported", id, err)
		}
		if gaps := registry.MappingGaps(id, []source.ObservedQueue{{OperatorName: "x", External: "1.1"}}); len(gaps) != 0 {
			t.Fatalf("disabled region %q must not report mapping gaps, got %v", id, gaps)
		}
	}

	enabled := registry.EnabledRegions()
	if len(enabled) != 2 {
		t.Fatalf("enabled regions = %v, want two trial regions", enabled)
	}
}

func TestEnablingAnotherRegionIsConfigurationOnly(t *testing.T) {
	regions := source.DefaultRegions()
	enabled := false
	for index := range regions {
		if regions[index].ID != "lviv" {
			continue
		}
		regions[index].Enabled = true
		regions[index].Operators = []source.Operator{{
			ID:         "lvivoblenergo",
			Name:       "Львівобленерго",
			SourceName: "Львівобленерго",
			Queues: []source.Queue{
				{External: "1.1", Key: "1.1"},
				{External: "1.2", Key: "1.2"},
			},
		}}
		enabled = true
	}
	if !enabled {
		t.Fatal("lviv is not declared in the default registry")
	}

	registry, err := source.NewRegionRegistry(regions)
	if err != nil {
		t.Fatalf("enable lviv by configuration: %v", err)
	}
	if !registry.Enabled("lviv") {
		t.Fatal("lviv must be enabled after configuration")
	}
	if _, err := registry.ResolveQueue("lviv", "Львівобленерго", "1.2"); err != nil {
		t.Fatalf("resolve newly enabled queue: %v", err)
	}
	if got := len(registry.EnabledRegions()); got != 3 {
		t.Fatalf("enabled regions = %d, want 3", got)
	}

	// Enabling a region in a caller-owned slice must not mutate the defaults.
	if source.RegionEnabled(source.DefaultRegions(), "lviv") {
		t.Fatal("default registry must keep lviv disabled")
	}
}

func TestQueueMappingValidationRejectsIncompleteEnabledMappings(t *testing.T) {
	tests := map[string][]source.Region{
		"operator without source name": {{
			ID: "lviv", Name: "Львівська область", Enabled: true,
			Operators: []source.Operator{{ID: "op", Name: "op", Queues: []source.Queue{{External: "1.1", Key: "1.1"}}}},
		}},
		"operator without queues": {{
			ID: "lviv", Name: "Львівська область", Enabled: true,
			Operators: []source.Operator{{ID: "op", Name: "op", SourceName: "op"}},
		}},
		"queue without key": {{
			ID: "lviv", Name: "Львівська область", Enabled: true,
			Operators: []source.Operator{{ID: "op", Name: "op", SourceName: "op", Queues: []source.Queue{{External: "1.1"}}}},
		}},
		"duplicate external identifier": {{
			ID: "lviv", Name: "Львівська область", Enabled: true,
			Operators: []source.Operator{{ID: "op", Name: "op", SourceName: "op", Queues: []source.Queue{
				{External: "1.1", Key: "1.1"},
				{External: "1.1", Key: "1.2"},
			}}},
		}},
	}
	for name, regions := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := source.NewRegionRegistry(regions); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func newDefaultRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	registry, err := source.NewRegionRegistry(source.DefaultRegions())
	if err != nil {
		t.Fatalf("new region registry: %v", err)
	}
	return registry
}

func assertQueueSet(t *testing.T, operator source.Operator, want []string) {
	t.Helper()
	got := make([]string, 0, len(operator.Queues))
	for _, queue := range operator.Queues {
		if queue.External != string(queue.Key) {
			t.Fatalf("trial queue %q maps to unexpected key %q", queue.External, queue.Key)
		}
		got = append(got, queue.External)
	}
	if len(got) != len(want) {
		t.Fatalf("operator %s queues = %v, want %v", operator.Name, got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("operator %s queues = %v, want %v", operator.Name, got, want)
		}
	}
}
