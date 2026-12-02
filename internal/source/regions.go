// Package source defines the internal source-plugin boundary and the declared
// regional registry. All schedule data is advisory: it is derived from
// published schedules, never from measured household power.
package source

import (
	"fmt"
	"sort"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

// Region is one declared Ukrainian region with its operator and queue
// mappings. A disabled region is declared but never polled; it reports no
// unknown, stale, or failed state.
type Region struct {
	ID        model.RegionID
	Name      string
	Enabled   bool
	Operators []Operator
}

// Operator is a distribution-system operator publishing schedules for a
// region. SourceName is the literal operator name used in the source payload;
// ID is the stable internal identity.
type Operator struct {
	ID         model.OperatorID
	Name       string
	SourceName string
	Queues     []Queue
}

// Queue is one verified mapping from a source-specific external identifier to
// the internal queue identity. The identity is scoped by region and operator.
type Queue struct {
	External string
	Key      model.QueueKey
}

// ResolvedQueue is an external source identifier resolved to canonical
// identity.
type ResolvedQueue struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
}

// ObservedQueue is a queue identifier seen in a source payload, before
// mapping.
type ObservedQueue struct {
	OperatorName string
	External     string
}

// RegionRegistry is the validated, read-only set of declared regions.
type RegionRegistry struct {
	regions map[model.RegionID]Region
	order   []model.RegionID
}

// DefaultRegions returns all 26 declared Ukrainian regions. Only Миколаївщина
// and Дніпропетровщина are enabled for the private trial; every other region
// is declared but disabled and can be enabled by configuration alone.
func DefaultRegions() []Region {
	regions := []Region{
		{ID: "vinnytsia", Name: "Вінницька область"},
		{ID: "volyn", Name: "Волинська область"},
		{ID: "dnipro", Name: "Дніпропетровська область", Enabled: true, Operators: []Operator{{
			ID:         "dnem",
			Name:       "ДнЕМ (ДТЕК)",
			SourceName: "ДнЕМ (ДТЕК)",
			Queues:     trialQueues(),
		}, {
			ID:         "tsek",
			Name:       "ЦЕК",
			SourceName: "ЦЕК",
			Queues:     trialQueues(),
		}}},
		{ID: "donetsk", Name: "Донецька область"},
		{ID: "zhytomyr", Name: "Житомирська область"},
		{ID: "zakarpattia", Name: "Закарпатська область"},
		{ID: "zaporizhzhia", Name: "Запорізька область"},
		{ID: "ivano-frankivsk", Name: "Івано-Франківська область"},
		{ID: "kyiv-oblast", Name: "Київська область"},
		{ID: "kirovohrad", Name: "Кіровоградська область"},
		{ID: "luhansk", Name: "Луганська область"},
		{ID: "lviv", Name: "Львівська область"},
		{ID: "mykolaiv", Name: "Миколаївська область", Enabled: true, Operators: []Operator{{
			ID:         "mykolaivoblenergo",
			Name:       "Миколаївобленерго",
			SourceName: "Миколаївобленерго",
			Queues:     trialQueues(),
		}}},
		{ID: "odesa", Name: "Одеська область"},
		{ID: "poltava", Name: "Полтавська область"},
		{ID: "rivne", Name: "Рівненська область"},
		{ID: "sumy", Name: "Сумська область"},
		{ID: "ternopil", Name: "Тернопільська область"},
		{ID: "kharkiv", Name: "Харківська область"},
		{ID: "kherson", Name: "Херсонська область"},
		{ID: "khmelnytskyi", Name: "Хмельницька область"},
		{ID: "cherkasy", Name: "Черкаська область"},
		{ID: "chernivtsi", Name: "Чернівецька область"},
		{ID: "chernihiv", Name: "Чернігівська область"},
		{ID: "kyiv", Name: "Київ"},
		{ID: "crimea", Name: "Автономна Республіка Крим"},
	}
	return cloneRegions(regions)
}

// trialQueues returns the verified 1.1–6.2 queue identifiers observed for the
// enabled trial regions.
func trialQueues() []Queue {
	queues := make([]Queue, 0, 12)
	for group := 1; group <= 6; group++ {
		for half := 1; half <= 2; half++ {
			external := fmt.Sprintf("%d.%d", group, half)
			queues = append(queues, Queue{External: external, Key: model.QueueKey(external)})
		}
	}
	return queues
}

// RegionEnabled reports whether regions contains id marked enabled.
func RegionEnabled(regions []Region, id model.RegionID) bool {
	for _, region := range regions {
		if region.ID == id {
			return region.Enabled
		}
	}
	return false
}

// NewRegionRegistry validates regions and returns a read-only registry. An
// unsupported configuration — including an enabled region without verified
// operator and queue mappings — fails rather than polling unverified
// identifiers.
func NewRegionRegistry(regions []Region) (*RegionRegistry, error) {
	registry := &RegionRegistry{
		regions: make(map[model.RegionID]Region, len(regions)),
		order:   make([]model.RegionID, 0, len(regions)),
	}
	for _, region := range cloneRegions(regions) {
		if region.ID == "" {
			return nil, fmt.Errorf("%w: region without id", apperr.ErrRegionUnsupported)
		}
		if region.Name == "" {
			return nil, fmt.Errorf("%w: region %s without name", apperr.ErrRegionUnsupported, region.ID)
		}
		if _, exists := registry.regions[region.ID]; exists {
			return nil, fmt.Errorf("%w: duplicate region %s", apperr.ErrConflict, region.ID)
		}
		if err := validateRegion(region); err != nil {
			return nil, err
		}
		registry.regions[region.ID] = region
		registry.order = append(registry.order, region.ID)
	}
	return registry, nil
}

func validateRegion(region Region) error {
	if len(region.Operators) == 0 {
		if region.Enabled {
			return fmt.Errorf("%w: enabled region %s has no verified operators", apperr.ErrRegionUnsupported, region.ID)
		}
		return nil
	}

	operatorIDs := make(map[model.OperatorID]bool, len(region.Operators))
	sourceNames := make(map[string]bool, len(region.Operators))
	for _, operator := range region.Operators {
		if operator.ID == "" || operator.Name == "" || operator.SourceName == "" {
			return fmt.Errorf("%w: region %s has an operator without id, name, or source name", apperr.ErrRegionUnsupported, region.ID)
		}
		if operatorIDs[operator.ID] {
			return fmt.Errorf("%w: region %s has duplicate operator %s", apperr.ErrConflict, region.ID, operator.ID)
		}
		if sourceNames[operator.SourceName] {
			return fmt.Errorf("%w: region %s has duplicate source operator name %q", apperr.ErrConflict, region.ID, operator.SourceName)
		}
		operatorIDs[operator.ID] = true
		sourceNames[operator.SourceName] = true

		if region.Enabled && len(operator.Queues) == 0 {
			return fmt.Errorf("%w: enabled region %s operator %s has no verified queues", apperr.ErrRegionUnsupported, region.ID, operator.ID)
		}

		externals := make(map[string]bool, len(operator.Queues))
		keys := make(map[model.QueueKey]bool, len(operator.Queues))
		for _, queue := range operator.Queues {
			if queue.External == "" || queue.Key == "" {
				return fmt.Errorf("%w: region %s operator %s has a queue without external id or key", apperr.ErrRegionUnsupported, region.ID, operator.ID)
			}
			if externals[queue.External] {
				return fmt.Errorf("%w: region %s operator %s has duplicate queue %s", apperr.ErrConflict, region.ID, operator.ID, queue.External)
			}
			if keys[queue.Key] {
				return fmt.Errorf("%w: region %s operator %s maps two identifiers to queue %s", apperr.ErrConflict, region.ID, operator.ID, queue.Key)
			}
			externals[queue.External] = true
			keys[queue.Key] = true
		}
	}
	return nil
}

// Regions returns every declared region, enabled or not.
func (r *RegionRegistry) Regions() []Region {
	if r == nil {
		return nil
	}
	regions := make([]Region, 0, len(r.order))
	for _, id := range r.order {
		regions = append(regions, cloneRegion(r.regions[id]))
	}
	return regions
}

// EnabledRegions returns the regions a polling round may fetch, in declaration
// order. Disabled regions are absent, so they are never polled.
func (r *RegionRegistry) EnabledRegions() []Region {
	if r == nil {
		return nil
	}
	regions := make([]Region, 0, len(r.order))
	for _, id := range r.order {
		if region := r.regions[id]; region.Enabled {
			regions = append(regions, cloneRegion(region))
		}
	}
	return regions
}

// Enabled reports whether the declared region is enabled for polling.
func (r *RegionRegistry) Enabled(id model.RegionID) bool {
	if r == nil {
		return false
	}
	region, ok := r.regions[id]
	return ok && region.Enabled
}

// Operators returns the region's verified operators. A caller building
// onboarding asks for an operator choice only when RequiresOperator is true.
func (r *RegionRegistry) Operators(id model.RegionID) []Operator {
	if r == nil {
		return nil
	}
	region, ok := r.regions[id]
	if !ok {
		return nil
	}
	operators := make([]Operator, len(region.Operators))
	for index, operator := range region.Operators {
		operators[index] = cloneOperator(operator)
	}
	return operators
}

// RequiresOperator reports whether the user must choose an operator for the
// region, which is the case when the region has more than one operator.
func (r *RegionRegistry) RequiresOperator(id model.RegionID) bool {
	if r == nil {
		return false
	}
	region, ok := r.regions[id]
	return ok && region.Enabled && len(region.Operators) > 1
}

// ResolveQueue maps a source operator name and external queue identifier to
// canonical identity. Unmapped identifiers are never guessed: they return
// ErrUnmappedQueue so the caller can resolve the queue to unknown and record a
// mapping gap. A disabled or unknown region returns ErrRegionUnsupported.
func (r *RegionRegistry) ResolveQueue(regionID model.RegionID, operatorName, external string) (ResolvedQueue, error) {
	if r == nil {
		return ResolvedQueue{}, fmt.Errorf("%w: region %s is not declared", apperr.ErrRegionUnsupported, regionID)
	}
	region, ok := r.regions[regionID]
	if !ok || !region.Enabled {
		return ResolvedQueue{}, fmt.Errorf("%w: region %s is not enabled", apperr.ErrRegionUnsupported, regionID)
	}
	for _, operator := range region.Operators {
		if operator.SourceName != operatorName {
			continue
		}
		for _, queue := range operator.Queues {
			if queue.External != external {
				continue
			}
			return ResolvedQueue{Region: region.ID, Operator: operator.ID, Queue: queue.Key}, nil
		}
		return ResolvedQueue{}, fmt.Errorf("%w: %s/%s", apperr.ErrUnmappedQueue, operatorName, external)
	}
	return ResolvedQueue{}, fmt.Errorf("%w: %s/%s", apperr.ErrUnmappedQueue, operatorName, external)
}

// MappingGaps returns the sorted, de-duplicated identifiers a publication
// observed that have no verified mapping in an enabled region. Disabled and
// unknown regions report no gaps because they are not polled.
func (r *RegionRegistry) MappingGaps(regionID model.RegionID, observed []ObservedQueue) []string {
	if r == nil {
		return nil
	}
	region, ok := r.regions[regionID]
	if !ok || !region.Enabled {
		return nil
	}
	seen := make(map[string]bool, len(observed))
	gaps := make([]string, 0, len(observed))
	for _, entry := range observed {
		if _, err := r.ResolveQueue(regionID, entry.OperatorName, entry.External); err == nil {
			continue
		}
		gap := fmt.Sprintf("%s/%s", entry.OperatorName, entry.External)
		if seen[gap] {
			continue
		}
		seen[gap] = true
		gaps = append(gaps, gap)
	}
	sort.Strings(gaps)
	return gaps
}

func cloneRegions(regions []Region) []Region {
	cloned := make([]Region, len(regions))
	for index, region := range regions {
		cloned[index] = cloneRegion(region)
	}
	return cloned
}

func cloneRegion(region Region) Region {
	cloned := region
	cloned.Operators = make([]Operator, len(region.Operators))
	for index, operator := range region.Operators {
		cloned.Operators[index] = cloneOperator(operator)
	}
	return cloned
}

func cloneOperator(operator Operator) Operator {
	cloned := operator
	cloned.Queues = make([]Queue, len(operator.Queues))
	copy(cloned.Queues, operator.Queues)
	return cloned
}
