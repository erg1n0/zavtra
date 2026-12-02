package source_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

type fakeSource struct {
	id       model.SourceID
	caps     []source.Capability
	payload  source.RawPayload
	err      error
	calls    int
	request  source.FetchRequest
	requests int
}

func (f *fakeSource) ID() model.SourceID { return f.id }

func (f *fakeSource) Capabilities() []source.Capability { return f.caps }

func (f *fakeSource) Fetch(_ context.Context, request source.FetchRequest) (source.RawPayload, error) {
	f.calls++
	f.requests++
	f.request = request
	if f.err != nil {
		return source.RawPayload{}, f.err
	}
	return f.payload, nil
}

func trialCapability(official bool) source.Capability {
	return source.Capability{
		Region:   "mykolaiv",
		Kind:     source.CapabilitySchedules,
		Official: official,
		Operators: []model.OperatorID{
			"mykolaivoblenergo",
		},
	}
}

func TestOfficialSourceIsPreferredAndStampedAsProvenance(t *testing.T) {
	fallback := &fakeSource{
		id:      "ranok",
		caps:    []source.Capability{trialCapability(false)},
		payload: source.RawPayload{Body: []byte("fallback")},
	}
	official := &fakeSource{
		id:       "off-energy-mk-ua",
		caps:     []source.Capability{trialCapability(true)},
		payload:  source.RawPayload{Body: []byte("official"), Source: "spoofed", FetchedAt: time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)},
		requests: 0,
	}

	registry, err := source.NewRegistry(fallback, official)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	selection, ok := registry.Select("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv schedules must select a source")
	}
	if selection.Source.ID() != "off-energy-mk-ua" {
		t.Fatalf("selected source = %s, want the official source", selection.Source.ID())
	}
	if !selection.Capability.Official {
		t.Fatal("selected capability must record official coverage")
	}

	payload, err := selection.Fetch(context.Background())
	if err != nil {
		t.Fatalf("fetch selected capability: %v", err)
	}
	if payload.Source != "off-energy-mk-ua" || payload.Region != "mykolaiv" || payload.Kind != source.CapabilitySchedules {
		t.Fatalf("payload provenance = %+v, want official source, mykolaiv, schedules", payload)
	}
	if string(payload.Body) != "official" {
		t.Fatalf("payload body = %q, want the official body", payload.Body)
	}
	if !payload.FetchedAt.Equal(time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)) {
		t.Fatalf("fetch time = %s, want the source's fetch time", payload.FetchedAt)
	}
	if fallback.calls != 0 || official.calls != 1 {
		t.Fatalf("calls: fallback=%d official=%d, want 0 and 1", fallback.calls, official.calls)
	}
	if official.request.Region != "mykolaiv" || official.request.Kind != source.CapabilitySchedules {
		t.Fatalf("fetch request = %+v, want mykolaiv schedules", official.request)
	}
}

func TestFallbackSourceIsUsedWhenNoOfficialPluginExists(t *testing.T) {
	fallback := &fakeSource{
		id:      "ranok",
		caps:    []source.Capability{trialCapability(false)},
		payload: source.RawPayload{Body: []byte("<html></html>")},
	}
	registry, err := source.NewRegistry(fallback)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	selection, ok := registry.Select("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv schedules must select the fallback")
	}
	if selection.Source.ID() != "ranok" || selection.Capability.Official {
		t.Fatalf("selection = %s official=%v, want the Ranok fallback", selection.Source.ID(), selection.Capability.Official)
	}
}

func TestUncoveredCapabilityIsNotSelected(t *testing.T) {
	fallback := &fakeSource{id: "ranok", caps: []source.Capability{trialCapability(false)}}
	registry, err := source.NewRegistry(fallback)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	if _, ok := registry.Select("dnipro", source.CapabilitySchedules); ok {
		t.Fatal("dnipro is not covered by the fake source")
	}
	if _, ok := registry.Select("mykolaiv", source.CapabilityKind("lookup")); ok {
		t.Fatal("an unimplemented capability kind must not be selected")
	}
}

func TestFailedOfficialFetchIsNotReplacedByTheFallback(t *testing.T) {
	fallback := &fakeSource{
		id:   "ranok",
		caps: []source.Capability{trialCapability(false)},
	}
	official := &fakeSource{
		id:   "off-energy-mk-ua",
		caps: []source.Capability{trialCapability(true)},
		err:  apperr.ErrSourceUnavailable,
	}
	registry, err := source.NewRegistry(fallback, official)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	selection, ok := registry.Select("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv schedules must select a source")
	}

	payload, err := selection.Fetch(context.Background())
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("fetch error = %v, want ErrSourceUnavailable", err)
	}
	if len(payload.Body) != 0 || payload.Source != "" {
		t.Fatalf("failed fetch returned a payload: %+v", payload)
	}
	var sourceErr *apperr.SourceError
	if !errors.As(err, &sourceErr) {
		t.Fatalf("fetch error = %v, want a SourceError", err)
	}
	if sourceErr.Source != "off-energy-mk-ua" || sourceErr.Region != "mykolaiv" || sourceErr.Op != "fetch" {
		t.Fatalf("source error context = %+v, want official source, mykolaiv, fetch", sourceErr)
	}
	if fallback.calls != 0 {
		t.Fatalf("fallback was called %d times; sources for one queue must never be merged or substituted", fallback.calls)
	}
}

func TestAmbiguousSameTierCoverageIsRejected(t *testing.T) {
	first := &fakeSource{id: "one", caps: []source.Capability{trialCapability(false)}}
	second := &fakeSource{id: "two", caps: []source.Capability{trialCapability(false)}}
	if _, err := source.NewRegistry(first, second); !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("duplicate fallback coverage error = %v, want ErrConflict", err)
	}

	officialOne := &fakeSource{id: "one", caps: []source.Capability{trialCapability(true)}}
	officialTwo := &fakeSource{id: "two", caps: []source.Capability{trialCapability(true)}}
	if _, err := source.NewRegistry(officialOne, officialTwo); !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("duplicate official coverage error = %v, want ErrConflict", err)
	}
}

func TestRegistryRejectsInvalidSourceDeclarations(t *testing.T) {
	tests := map[string]source.Source{
		"nil source":          nil,
		"missing source id":   &fakeSource{caps: []source.Capability{trialCapability(false)}},
		"missing region":      &fakeSource{id: "ranok", caps: []source.Capability{{Kind: source.CapabilitySchedules}}},
		"missing kind":        &fakeSource{id: "ranok", caps: []source.Capability{{Region: "mykolaiv"}}},
		"duplicate source id": &fakeSource{id: "ranok", caps: []source.Capability{trialCapability(false)}},
	}
	for name, candidate := range tests {
		t.Run(name, func(t *testing.T) {
			var sources []source.Source
			if name == "nil source" {
				sources = []source.Source{nil}
			} else {
				sources = []source.Source{candidate}
				if name == "duplicate source id" {
					sources = append(sources, &fakeSource{id: "ranok"})
				}
			}
			if _, err := source.NewRegistry(sources...); err == nil {
				t.Fatal("expected a registry configuration error")
			}
		})
	}
}

// fakeOperatorSource is an active-pipeline plugin double: it returns the
// supplied per-operator outcomes without any network access.
type fakeOperatorSource struct {
	id      model.SourceID
	caps    []source.Capability
	fetches []source.OperatorFetch
	err     error
	calls   int
	request source.FetchRequest
}

func (f *fakeOperatorSource) ID() model.SourceID { return f.id }

func (f *fakeOperatorSource) Capabilities() []source.Capability { return f.caps }

func (f *fakeOperatorSource) Fetch(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
	f.calls++
	f.request = request
	return f.fetches, f.err
}

func operatorDniproCapability() source.Capability {
	return source.Capability{
		Region:    "dnipro",
		Kind:      source.CapabilitySchedules,
		Official:  true,
		Operators: []model.OperatorID{"dnem", "tsek"},
	}
}

// TestOperatorSelectionStampsProvenanceAndKeepsOperatorFailuresIndependent
// proves the active-pipeline selection stamps dnipro provenance on each
// successful operator payload and wraps, without replacing or merging, the
// failing operator's error (task 1.2).
func TestOperatorSelectionStampsProvenanceAndKeepsOperatorFailuresIndependent(t *testing.T) {
	plugin := &fakeOperatorSource{
		id:   "miyinvertor",
		caps: []source.Capability{operatorDniproCapability()},
		fetches: []source.OperatorFetch{
			{
				Operator:     "dnem",
				OperatorName: "ДнЕМ (ДТЕК)",
				Payload:      source.RawPayload{Body: []byte("dnem page")},
			},
			{
				Operator: "tsek",
				Err:      apperr.ErrSourceUnavailable,
			},
		},
	}
	registry, err := source.NewOperatorRegistry(plugin)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	selection, ok := registry.Select("dnipro", source.CapabilitySchedules)
	if !ok {
		t.Fatal("dnipro schedules must be selected")
	}

	fetches, err := selection.Fetch(context.Background())
	if err != nil {
		t.Fatalf("selection fetch error = %v, want per-operator outcomes", err)
	}
	if plugin.calls != 1 {
		t.Fatalf("source calls = %d, want exactly one fetch per selection", plugin.calls)
	}
	if plugin.request.Region != "dnipro" || plugin.request.Kind != source.CapabilitySchedules {
		t.Fatalf("request = %+v, want dnipro schedules", plugin.request)
	}
	if len(fetches) != 2 {
		t.Fatalf("outcomes = %d, want one per operator", len(fetches))
	}

	healthy := fetches[0]
	if healthy.Operator != "dnem" || healthy.Err != nil {
		t.Fatalf("healthy outcome = %+v", healthy)
	}
	if healthy.Payload.Source != "miyinvertor" || healthy.Payload.Region != "dnipro" || healthy.Payload.Kind != source.CapabilitySchedules {
		t.Fatalf("payload provenance = %s/%s/%s", healthy.Payload.Source, healthy.Payload.Region, healthy.Payload.Kind)
	}
	if string(healthy.Payload.Body) != "dnem page" {
		t.Fatalf("payload body = %q, want the operator's own body", healthy.Payload.Body)
	}

	failed := fetches[1]
	if failed.Operator != "tsek" || !errors.Is(failed.Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("failing outcome = %+v, want a wrapped source-unavailable error", failed)
	}
	var sourceErr *apperr.SourceError
	if !errors.As(failed.Err, &sourceErr) {
		t.Fatalf("failing outcome error = %v, want a SourceError", failed.Err)
	}
	if sourceErr.Source != "miyinvertor" || sourceErr.Region != "dnipro" || sourceErr.Op != "fetch" {
		t.Fatalf("source error context = %+v, want miyinvertor dnipro fetch", sourceErr)
	}
	if failed.Payload.Source != "" || failed.Payload.Region != "" {
		t.Fatalf("failing outcome payload = %+v, want no stamped provenance", failed.Payload)
	}
}

func TestOperatorRegistryRejectsConflictingOrInvalidSources(t *testing.T) {
	tests := map[string][]source.OperatorSource{
		"nil source":          {nil},
		"missing source id":   {&fakeOperatorSource{caps: []source.Capability{operatorDniproCapability()}}},
		"duplicate source id": {&fakeOperatorSource{id: "miyinvertor"}, &fakeOperatorSource{id: "miyinvertor"}},
		"missing region":      {&fakeOperatorSource{id: "miyinvertor", caps: []source.Capability{{Kind: source.CapabilitySchedules}}}},
		"missing kind":        {&fakeOperatorSource{id: "miyinvertor", caps: []source.Capability{{Region: "dnipro"}}}},
		"ambiguous coverage":  {&fakeOperatorSource{id: "one", caps: []source.Capability{operatorDniproCapability()}}, &fakeOperatorSource{id: "two", caps: []source.Capability{operatorDniproCapability()}}},
	}
	for name, sources := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := source.NewOperatorRegistry(sources...); !errors.Is(err, apperr.ErrConflict) {
				t.Fatalf("operator registry error = %v, want ErrConflict", err)
			}
		})
	}
}

func TestOperatorRegistrySelectsNothingForUncoveredCapability(t *testing.T) {
	plugin := &fakeOperatorSource{id: "miyinvertor", caps: []source.Capability{operatorDniproCapability()}}
	registry, err := source.NewOperatorRegistry(plugin)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	if _, ok := registry.Select("mykolaiv", source.CapabilitySchedules); ok {
		t.Fatal("mykolaiv must not be selected by a dnipro-only plugin")
	}
	if plugin.calls != 0 {
		t.Fatalf("source calls = %d, want none before a selection fetch", plugin.calls)
	}
}

func operatorMykolaivCapability() source.Capability {
	return source.Capability{
		Region:    "mykolaiv",
		Kind:      source.CapabilitySchedules,
		Operators: []model.OperatorID{"mykolaivoblenergo"},
	}
}

func trialOperatorPolicy() source.OperatorPolicy {
	return source.OperatorPolicy{
		Enabled: []source.CapabilityKey{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules},
			{Region: "dnipro", Kind: source.CapabilitySchedules},
		},
		Routes: []source.OperatorRoute{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules, Primary: "official", Fallback: "miyinvertor"},
			{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: "miyinvertor"},
		},
	}
}

func requirePolicyConflict(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("registry error = %v, want ErrConflict", err)
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("registry error = %v, want a ValidationError", err)
	}
	if validation.Field != "operator source policy" {
		t.Fatalf("validation field = %q, want operator source policy", validation.Field)
	}
}

func TestOperatorRegistryPolicySelectsPrimaryAndFallback(t *testing.T) {
	official := &fakeOperatorSource{
		id:   "official",
		caps: []source.Capability{operatorMykolaivCapability()},
		fetches: []source.OperatorFetch{
			{Operator: "mykolaivoblenergo", Payload: source.RawPayload{Body: []byte("official")}},
		},
	}
	miyinvertor := &fakeOperatorSource{
		id:   "miyinvertor",
		caps: []source.Capability{operatorMykolaivCapability(), operatorDniproCapability()},
	}

	registry, err := source.NewOperatorRegistryWithPolicy(trialOperatorPolicy(), official, miyinvertor)
	if err != nil {
		t.Fatalf("operator policy registry: %v", err)
	}

	primary, ok := registry.Select("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv schedules must select a primary")
	}
	if primary.Source.ID() != "official" || primary.Role != source.OperatorRolePrimary {
		t.Fatalf("mykolaiv primary = %s/%s, want official/primary", primary.Source.ID(), primary.Role)
	}
	fallback, ok := registry.Fallback("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv schedules must expose the configured fallback")
	}
	if fallback.Source.ID() != "miyinvertor" || fallback.Role != source.OperatorRoleFallback {
		t.Fatalf("mykolaiv fallback = %s/%s, want miyinvertor/fallback", fallback.Source.ID(), fallback.Role)
	}

	dnipro, ok := registry.Select("dnipro", source.CapabilitySchedules)
	if !ok || dnipro.Source.ID() != "miyinvertor" || dnipro.Role != source.OperatorRolePrimary {
		t.Fatalf("dnipro primary = %+v, want miyinvertor primary without fallback", dnipro)
	}
	if _, ok := registry.Fallback("dnipro", source.CapabilitySchedules); ok {
		t.Fatal("dnipro must not expose a fallback")
	}

	route, ok := registry.Route("mykolaiv", source.CapabilitySchedules)
	if !ok || route.Primary.Source.ID() != "official" || route.Fallback == nil || route.Fallback.Source.ID() != "miyinvertor" {
		t.Fatalf("mykolaiv route = %+v, want official primary and miyinvertor fallback", route)
	}

	fetches, err := primary.Fetch(context.Background())
	if err != nil {
		t.Fatalf("primary fetch error = %v", err)
	}
	if official.calls != 1 || miyinvertor.calls != 0 {
		t.Fatalf("source calls: official=%d miyinvertor=%d, want only the primary", official.calls, miyinvertor.calls)
	}
	if len(fetches) != 1 || fetches[0].Payload.Source != "official" || fetches[0].Payload.Region != "mykolaiv" {
		t.Fatalf("primary fetch outcomes = %+v, want official mykolaiv provenance", fetches)
	}
}

func TestOperatorRegistryPolicyRejectsDuplicatePrimary(t *testing.T) {
	first := &fakeOperatorSource{id: "one", caps: []source.Capability{operatorDniproCapability()}}
	second := &fakeOperatorSource{id: "two", caps: []source.Capability{operatorDniproCapability()}}
	policy := source.OperatorPolicy{
		Enabled: []source.CapabilityKey{{Region: "dnipro", Kind: source.CapabilitySchedules}},
		Routes: []source.OperatorRoute{
			{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: "one"},
			{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: "two"},
		},
	}
	_, err := source.NewOperatorRegistryWithPolicy(policy, first, second)
	requirePolicyConflict(t, err)
}

func TestOperatorRegistryPolicyRejectsUnknownSourceIDs(t *testing.T) {
	plugin := &fakeOperatorSource{
		id:   "miyinvertor",
		caps: []source.Capability{operatorMykolaivCapability(), operatorDniproCapability()},
	}
	tests := map[string]source.OperatorRoute{
		"unknown primary":  {Region: "mykolaiv", Kind: source.CapabilitySchedules, Primary: "ghost"},
		"unknown fallback": {Region: "mykolaiv", Kind: source.CapabilitySchedules, Primary: "miyinvertor", Fallback: "ghost"},
	}
	for name, route := range tests {
		t.Run(name, func(t *testing.T) {
			policy := source.OperatorPolicy{
				Enabled: []source.CapabilityKey{{Region: "mykolaiv", Kind: source.CapabilitySchedules}},
				Routes:  []source.OperatorRoute{route},
			}
			_, err := source.NewOperatorRegistryWithPolicy(policy, plugin)
			requirePolicyConflict(t, err)
		})
	}
}

func TestOperatorRegistryPolicyRejectsDniproFallback(t *testing.T) {
	miyinvertor := &fakeOperatorSource{id: "miyinvertor", caps: []source.Capability{operatorDniproCapability()}}
	alternative := &fakeOperatorSource{id: "alternative", caps: []source.Capability{operatorDniproCapability()}}
	policy := source.OperatorPolicy{
		Enabled: []source.CapabilityKey{{Region: "dnipro", Kind: source.CapabilitySchedules}},
		Routes: []source.OperatorRoute{
			{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: "miyinvertor", Fallback: "alternative"},
		},
	}
	_, err := source.NewOperatorRegistryWithPolicy(policy, miyinvertor, alternative)
	requirePolicyConflict(t, err)
	if !strings.Contains(err.Error(), "dnipro") {
		t.Fatalf("error = %v, want the rejected Dnipro fallback named", err)
	}
}

func TestOperatorRegistryPolicyRejectsMissingEnabledCapability(t *testing.T) {
	official := &fakeOperatorSource{id: "official", caps: []source.Capability{operatorMykolaivCapability()}}
	policy := source.OperatorPolicy{
		Enabled: []source.CapabilityKey{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules},
			{Region: "dnipro", Kind: source.CapabilitySchedules},
		},
		Routes: []source.OperatorRoute{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules, Primary: "official"},
		},
	}
	_, err := source.NewOperatorRegistryWithPolicy(policy, official)
	requirePolicyConflict(t, err)
	if !strings.Contains(err.Error(), "missing mapping") {
		t.Fatalf("error = %v, want a missing enabled-capability mapping", err)
	}
}

func TestOperatorRegistryPolicyRejectsUndeclaredCapability(t *testing.T) {
	official := &fakeOperatorSource{id: "official", caps: []source.Capability{operatorMykolaivCapability()}}
	policy := source.OperatorPolicy{
		Enabled: []source.CapabilityKey{{Region: "dnipro", Kind: source.CapabilitySchedules}},
		Routes: []source.OperatorRoute{
			{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: "official"},
		},
	}
	_, err := source.NewOperatorRegistryWithPolicy(policy, official)
	requirePolicyConflict(t, err)
}
