package source

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"

	"go.yaml.in/yaml/v3"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

//go:embed regions.yaml
var embeddedRegionsYAML []byte

const (
	// CatalogueVersion is the only accepted regions.yaml schema version.
	CatalogueVersion = 1
	// MaxCatalogueBytes bounds the trusted catalogue input.
	MaxCatalogueBytes = 256 * 1024
	maxCatalogueDepth = 12
	maxCatalogueNodes = 16384
	maxRegionOps      = 16
	maxOperatorQueues = 256
	maxIDLength       = 64
)

// Provider source identities registered by compile-time adapters.
const (
	ProviderOfficial    model.SourceID = "official"
	ProviderMiyinvertor model.SourceID = "miyinvertor"
)

// DynamicQueueDNEMExact is the only supported dynamic queue catalogue rule.
const DynamicQueueDNEMExact = "dnem-exact"

var (
	idPattern    = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	slugPattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
	queuePattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._-]*$`)
)

type catalogueIdentity struct {
	id   model.RegionID
	name string
}

var canonicalCatalogueRegions = []catalogueIdentity{
	{"vinnytsia", "Вінницька область"},
	{"volyn", "Волинська область"},
	{"dnipro", "Дніпропетровська область"},
	{"donetsk", "Донецька область"},
	{"zhytomyr", "Житомирська область"},
	{"zakarpattia", "Закарпатська область"},
	{"zaporizhzhia", "Запорізька область"},
	{"ivano-frankivsk", "Івано-Франківська область"},
	{"kyiv-oblast", "Київська область"},
	{"kirovohrad", "Кіровоградська область"},
	{"luhansk", "Луганська область"},
	{"lviv", "Львівська область"},
	{"mykolaiv", "Миколаївська область"},
	{"odesa", "Одеська область"},
	{"poltava", "Полтавська область"},
	{"rivne", "Рівненська область"},
	{"sumy", "Сумська область"},
	{"ternopil", "Тернопільська область"},
	{"kharkiv", "Харківська область"},
	{"kherson", "Херсонська область"},
	{"khmelnytskyi", "Хмельницька область"},
	{"cherkasy", "Черкаська область"},
	{"chernivtsi", "Чернівецька область"},
	{"chernihiv", "Чернігівська область"},
	{"kyiv", "Київ"},
	{"crimea", "Автономна Республіка Крим"},
}

// ProviderBinding binds one compile-time registered provider to a provider-local
// single-segment page/identity slug for an operator. URLs are never accepted.
type ProviderBinding struct {
	Source model.SourceID
	Slug   string
}

// Catalogue is one validated, versioned regional catalogue document.
type Catalogue struct {
	Version int
	Regions []Region
}

// ProviderScope is one operator binding resolved for a provider adapter.
type ProviderScope struct {
	Region       model.RegionID
	RegionName   string
	Operator     model.OperatorID
	OperatorName string
	Slug         string
	Enabled      bool
	DynamicRule  string
	Queues       []Queue
	Schedule     []model.SourceID
	Emergency    []model.SourceID
}

var embeddedCatalogueOnce struct {
	once sync.Once
	cat  *Catalogue
	err  error
}

// CatalogueError wraps a typed configuration failure without including raw
// catalogue content in diagnostics.
func catalogueError(sentinel error, format string, args ...any) error {
	return &apperr.ValidationError{
		Field: "regions.yaml",
		Err:   fmt.Errorf("%w: %s", sentinel, fmt.Sprintf(format, args...)),
	}
}

// EmbeddedCatalogue parses and validates the embedded trusted catalogue.
func EmbeddedCatalogue() (*Catalogue, error) {
	embeddedCatalogueOnce.once.Do(func() {
		embeddedCatalogueOnce.cat, embeddedCatalogueOnce.err = ParseCatalogue(embeddedRegionsYAML)
	})
	if embeddedCatalogueOnce.err != nil {
		return nil, embeddedCatalogueOnce.err
	}
	return embeddedCatalogueOnce.cat.clone(), nil
}

// EmbeddedCatalogueYAML returns the embedded catalogue source bytes for tests.
func EmbeddedCatalogueYAML() []byte {
	return append([]byte(nil), embeddedRegionsYAML...)
}

// DefaultRegions returns the validated embedded catalogue regions. The
// embedded document is compile-time reviewed; a malformed build fails loudly.
func DefaultRegions() []Region {
	catalogue, err := EmbeddedCatalogue()
	if err != nil {
		panic("energy-mk: invalid embedded regions.yaml: " + err.Error())
	}
	return cloneRegions(catalogue.Regions)
}

// DefaultProviderScopes returns every provider binding from the embedded
// catalogue.
func DefaultProviderScopes(provider model.SourceID) []ProviderScope {
	catalogue, err := EmbeddedCatalogue()
	if err != nil {
		panic("energy-mk: invalid embedded regions.yaml: " + err.Error())
	}
	registry, err := NewRegionRegistry(catalogue.Regions)
	if err != nil {
		panic("energy-mk: invalid embedded regions.yaml: " + err.Error())
	}
	return registry.ProviderScopes(provider)
}

// ParseCatalogue strictly parses one bounded version-1 YAML catalogue document.
func ParseCatalogue(data []byte) (*Catalogue, error) {
	if len(data) == 0 {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue is empty")
	}
	if len(data) > MaxCatalogueBytes {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue exceeds byte bound")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := decoder.Decode(&document); err != nil {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue is not valid YAML")
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue has extra document")
	}
	if document.Kind != yaml.DocumentNode || len(document.Content) != 1 {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue document is malformed")
	}
	root := document.Content[0]
	nodes := 0
	if err := validateYAMLTree(root, 0, &nodes); err != nil {
		return nil, err
	}
	top, err := mappingNode(root, "catalogue", "version", "regions")
	if err != nil {
		return nil, err
	}
	versionNode, ok := top["version"]
	if !ok {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue version is required")
	}
	version, err := exactInt(versionNode, "catalogue version")
	if err != nil || version != CatalogueVersion {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue version is unsupported")
	}
	regionsNode, ok := top["regions"]
	if !ok || regionsNode.Kind != yaml.SequenceNode {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue regions must be a list")
	}
	if len(regionsNode.Content) != len(canonicalCatalogueRegions) {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue region coverage is incomplete")
	}
	canonicalID := make(map[model.RegionID]bool, len(canonicalCatalogueRegions))
	canonicalName := make(map[model.RegionID]string, len(canonicalCatalogueRegions))
	for _, entry := range canonicalCatalogueRegions {
		canonicalID[entry.id] = true
		canonicalName[entry.id] = entry.name
	}
	seenRegions := make(map[model.RegionID]bool, len(regionsNode.Content))
	seenProviderSlugs := make(map[model.SourceID]map[string]bool)
	regions := make([]Region, 0, len(regionsNode.Content))
	for index, node := range regionsNode.Content {
		region, err := parseCatalogueRegion(node, index, canonicalID, canonicalName, seenRegions, seenProviderSlugs)
		if err != nil {
			return nil, err
		}
		regions = append(regions, region)
	}
	if len(seenRegions) != len(canonicalCatalogueRegions) {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue region coverage is incomplete")
	}
	// Ensure every canonically declared ID appears, not just a different set of
	// the same size.
	for id := range canonicalID {
		if !seenRegions[id] {
			return nil, catalogueError(apperr.ErrRegionUnsupported, "catalogue region coverage is incomplete")
		}
	}
	return &Catalogue{Version: version, Regions: regions}, nil
}

func parseCatalogueRegion(
	node *yaml.Node,
	index int,
	canonicalID map[model.RegionID]bool,
	canonicalName map[model.RegionID]string,
	seenRegions map[model.RegionID]bool,
	seenProviderSlugs map[model.SourceID]map[string]bool,
) (Region, error) {
	fields, err := mappingNode(node, "region", "id", "name", "supported", "enabled", "operators")
	if err != nil {
		return Region{}, err
	}
	idText, err := exactString(fields["id"], "region id")
	if err != nil || !validID(idText) {
		return Region{}, catalogueError(apperr.ErrRegionUnsupported, "catalogue region id is invalid")
	}
	id := model.RegionID(idText)
	if !canonicalID[id] {
		return Region{}, catalogueError(apperr.ErrRegionUnsupported, "catalogue region id is unknown")
	}
	if seenRegions[id] {
		return Region{}, catalogueError(apperr.ErrConflict, "catalogue region id is duplicated")
	}
	seenRegions[id] = true
	name, err := exactString(fields["name"], "region name")
	if err != nil || name != canonicalName[id] || strings.Contains(name, "://") {
		return Region{}, catalogueError(apperr.ErrRegionUnsupported, "catalogue region name is invalid")
	}
	supported, err := exactBool(fields["supported"], "region support")
	if err != nil {
		return Region{}, err
	}
	enabled, err := exactBool(fields["enabled"], "region enabled")
	if err != nil {
		return Region{}, err
	}
	operatorsNode, ok := fields["operators"]
	if !ok || operatorsNode.Kind != yaml.SequenceNode {
		return Region{}, catalogueError(apperr.ErrRegionUnsupported, "region operators must be a list")
	}
	if !supported {
		if enabled || len(operatorsNode.Content) != 0 {
			return Region{}, catalogueError(apperr.ErrRegionUnsupported, "unsupported region must be disabled without operators")
		}
		return Region{ID: id, Name: name, Supported: false, Enabled: false}, nil
	}
	if len(operatorsNode.Content) == 0 || len(operatorsNode.Content) > maxRegionOps {
		return Region{}, catalogueError(apperr.ErrRegionUnsupported, "supported region operator count is invalid")
	}
	region := Region{ID: id, Name: name, Supported: true, Enabled: enabled}
	seenOperators := make(map[model.OperatorID]bool, len(operatorsNode.Content))
	seenSourceNames := make(map[string]bool, len(operatorsNode.Content))
	for opIndex, operatorNode := range operatorsNode.Content {
		operator, err := parseCatalogueOperator(id, operatorNode, opIndex, seenOperators, seenSourceNames, seenProviderSlugs)
		if err != nil {
			return Region{}, err
		}
		region.Operators = append(region.Operators, operator)
	}
	_ = index
	return region, nil
}

func parseCatalogueOperator(
	region model.RegionID,
	node *yaml.Node,
	index int,
	seenIDs map[model.OperatorID]bool,
	seenSourceNames map[string]bool,
	seenProviderSlugs map[model.SourceID]map[string]bool,
) (Operator, error) {
	fields, err := mappingNode(node, "operator", "id", "name", "source_name", "queue_catalogue", "bindings", "schedule_providers", "emergency_authorities")
	if err != nil {
		return Operator{}, err
	}
	idText, err := exactString(fields["id"], "operator id")
	if err != nil || !validID(idText) {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "catalogue operator id is invalid")
	}
	id := model.OperatorID(idText)
	if seenIDs[id] {
		return Operator{}, catalogueError(apperr.ErrConflict, "catalogue operator id is duplicated")
	}
	seenIDs[id] = true
	name, err := exactString(fields["name"], "operator name")
	if err != nil || strings.Contains(name, "://") {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "catalogue operator name is invalid")
	}
	sourceName, err := exactString(fields["source_name"], "operator source name")
	if err != nil || strings.Contains(sourceName, "://") {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "catalogue operator source name is invalid")
	}
	if seenSourceNames[sourceName] {
		return Operator{}, catalogueError(apperr.ErrConflict, "catalogue operator source name is duplicated")
	}
	seenSourceNames[sourceName] = true

	queues, dynamicRule, err := parseQueueCatalogue(fields["queue_catalogue"])
	if err != nil {
		return Operator{}, err
	}
	if dynamicRule != "" && (region != "dnipro" || id != "dnem") {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "dynamic queue rule is not compatible with operator")
	}
	if dynamicRule == "" && len(queues) == 0 {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "operator queue catalogue is empty")
	}
	if len(queues) > maxOperatorQueues {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "operator queue count exceeds bound")
	}
	seenExternal := make(map[string]bool, len(queues))
	seenKeys := make(map[model.QueueKey]bool, len(queues))
	for _, queue := range queues {
		if seenExternal[queue.External] || seenKeys[queue.Key] {
			return Operator{}, catalogueError(apperr.ErrConflict, "operator queue mapping is duplicated")
		}
		seenExternal[queue.External] = true
		seenKeys[queue.Key] = true
	}

	bindingsNode, ok := fields["bindings"]
	if !ok || bindingsNode.Kind != yaml.SequenceNode || len(bindingsNode.Content) == 0 {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "operator bindings must be a nonempty list")
	}
	bindings := make([]ProviderBinding, 0, len(bindingsNode.Content))
	boundSources := make(map[model.SourceID]bool, len(bindingsNode.Content))
	for _, bindingNode := range bindingsNode.Content {
		bindingFields, err := mappingNode(bindingNode, "binding", "source", "slug")
		if err != nil {
			return Operator{}, err
		}
		sourceText, err := exactString(bindingFields["source"], "binding source")
		if err != nil {
			return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "binding source is invalid")
		}
		sourceID := model.SourceID(sourceText)
		if !registeredProvider(sourceID) || boundSources[sourceID] {
			return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "binding source is unknown or duplicated")
		}
		slug, err := exactString(bindingFields["slug"], "binding slug")
		if err != nil || !validSlug(slug) || strings.Contains(slug, "://") {
			return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "binding slug is invalid")
		}
		if sourceID == ProviderOfficial {
			if region != "mykolaiv" || id != "mykolaivoblenergo" || slug != "mykolaivoblenergo" {
				return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "binding is not supported by registered adapter")
			}
		}
		if sourceID == ProviderMiyinvertor && !supportedMiyinvertorScope(region, id, slug) {
			return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "binding is not supported by registered adapter")
		}
		if seenProviderSlugs[sourceID] == nil {
			seenProviderSlugs[sourceID] = make(map[string]bool)
		}
		if seenProviderSlugs[sourceID][slug] {
			return Operator{}, catalogueError(apperr.ErrConflict, "provider binding slug is ambiguous")
		}
		seenProviderSlugs[sourceID][slug] = true
		boundSources[sourceID] = true
		bindings = append(bindings, ProviderBinding{Source: sourceID, Slug: slug})
	}

	schedule, err := providerList(fields["schedule_providers"], "schedule providers", boundSources, true)
	if err != nil {
		return Operator{}, err
	}
	if len(schedule) == 0 {
		return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "operator schedule providers are required")
	}
	emergency, err := providerList(fields["emergency_authorities"], "emergency authorities", boundSources, false)
	if err != nil {
		return Operator{}, err
	}
	for _, provider := range emergency {
		if provider != ProviderOfficial {
			return Operator{}, catalogueError(apperr.ErrRegionUnsupported, "emergency authority is not supported by registered adapter")
		}
	}
	if dynamicRule != "" {
		// The dynamic rule remains authoritative at normalization time; the
		// registry keeps the verified baseline queue list for resolution.
		queues = trialQueues()
	}
	operator := Operator{
		ID:                   id,
		Name:                 name,
		SourceName:           sourceName,
		Queues:               queues,
		DynamicRule:          dynamicRule,
		Bindings:             bindings,
		ScheduleProviders:    schedule,
		EmergencyAuthorities: emergency,
	}
	if err := validateOperatorBindings(operator); err != nil {
		return Operator{}, err
	}
	_ = index
	return operator, nil
}

func parseQueueCatalogue(node *yaml.Node) ([]Queue, string, error) {
	if node == nil {
		return nil, "", catalogueError(apperr.ErrRegionUnsupported, "operator queue catalogue is required")
	}
	fields, err := mappingNode(node, "queue catalogue", "mode", "keys", "rule")
	if err != nil {
		return nil, "", err
	}
	mode, err := exactString(fields["mode"], "queue catalogue mode")
	if err != nil {
		return nil, "", catalogueError(apperr.ErrRegionUnsupported, "queue catalogue mode is invalid")
	}
	switch mode {
	case "static":
		if _, ok := fields["rule"]; ok {
			return nil, "", catalogueError(apperr.ErrRegionUnsupported, "static queue catalogue must not carry a rule")
		}
		keysNode, ok := fields["keys"]
		if !ok || keysNode.Kind != yaml.SequenceNode {
			return nil, "", catalogueError(apperr.ErrRegionUnsupported, "static queue keys must be a list")
		}
		if len(keysNode.Content) == 0 || len(keysNode.Content) > maxOperatorQueues {
			return nil, "", catalogueError(apperr.ErrRegionUnsupported, "static queue count is invalid")
		}
		queues := make([]Queue, 0, len(keysNode.Content))
		for _, keyNode := range keysNode.Content {
			key, err := exactString(keyNode, "queue key")
			if err != nil || !validQueueKey(key) {
				return nil, "", catalogueError(apperr.ErrRegionUnsupported, "queue key is invalid")
			}
			queues = append(queues, Queue{External: key, Key: model.QueueKey(key)})
		}
		return queues, "", nil
	case "dynamic":
		if _, ok := fields["keys"]; ok {
			return nil, "", catalogueError(apperr.ErrRegionUnsupported, "dynamic queue catalogue must not carry static keys")
		}
		rule, err := exactString(fields["rule"], "queue rule")
		if err != nil || rule != DynamicQueueDNEMExact {
			return nil, "", catalogueError(apperr.ErrRegionUnsupported, "dynamic queue rule is unknown")
		}
		return nil, rule, nil
	default:
		return nil, "", catalogueError(apperr.ErrRegionUnsupported, "queue catalogue mode is unknown")
	}
}

func providerList(node *yaml.Node, label string, bound map[model.SourceID]bool, requireOrdered bool) ([]model.SourceID, error) {
	if node == nil {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "operator %s are required", label)
	}
	if node.Kind != yaml.SequenceNode {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "%s must be a list", label)
	}
	seen := make(map[model.SourceID]bool, len(node.Content))
	out := make([]model.SourceID, 0, len(node.Content))
	for _, item := range node.Content {
		text, err := exactString(item, label)
		if err != nil {
			return nil, catalogueError(apperr.ErrRegionUnsupported, "%s contain an invalid source", label)
		}
		sourceID := model.SourceID(text)
		if seen[sourceID] {
			return nil, catalogueError(apperr.ErrConflict, "%s duplicate a source", label)
		}
		seen[sourceID] = true
		if !registeredProvider(sourceID) {
			return nil, catalogueError(apperr.ErrRegionUnsupported, "%s contain an unsupported or offline provider", label)
		}
		if !bound[sourceID] {
			return nil, catalogueError(apperr.ErrRegionUnsupported, "%s reference an unbound provider", label)
		}
		out = append(out, sourceID)
	}
	_ = requireOrdered
	return out, nil
}

// supportedMiyinvertorPageScopes are the page identities the compile-time
// MiyInvertor adapter can detect from page titles and resolve by slug.
var supportedMiyinvertorPageScopes = []struct {
	region   model.RegionID
	operator model.OperatorID
	slug     string
}{
	{region: "dnipro", operator: "dnem", slug: "dnipro"},
	{region: "dnipro", operator: "tsek", slug: "dnipro-cek"},
	{region: "mykolaiv", operator: "mykolaivoblenergo", slug: "mykolaiv"},
	{region: "odesa", operator: "dtek-odesa", slug: "odesa"},
}

func supportedMiyinvertorScope(region model.RegionID, operator model.OperatorID, slug string) bool {
	for _, scope := range supportedMiyinvertorPageScopes {
		if scope.region == region && scope.operator == operator && scope.slug == slug {
			return true
		}
	}
	return false
}

func validateOperatorBindings(operator Operator) error {
	for _, binding := range operator.Bindings {
		switch binding.Source {
		case ProviderOfficial:
			if len(operator.Queues) == 0 {
				return catalogueError(apperr.ErrRegionUnsupported, "official binding requires a static queue catalogue")
			}
		case ProviderMiyinvertor:
			// Bindings were checked against adapter-supported page identities
			// during parsing; page structure is still validated at parse time.
		default:
			return catalogueError(apperr.ErrRegionUnsupported, "provider binding is not supported")
		}
	}
	return nil
}

func registeredProvider(id model.SourceID) bool {
	return id == ProviderOfficial || id == ProviderMiyinvertor
}

func validID(value string) bool {
	return len(value) > 0 && len(value) <= maxIDLength && idPattern.MatchString(value)
}

func validSlug(value string) bool {
	if len(value) == 0 || len(value) > maxIDLength || !slugPattern.MatchString(value) {
		return false
	}
	return !strings.Contains(value, "..") && !strings.ContainsAny(value, "/\\?#%:")
}

func validQueueKey(value string) bool {
	return len(value) > 0 && len(value) <= 32 && queuePattern.MatchString(value) && !strings.Contains(value, "://")
}

func validateYAMLTree(node *yaml.Node, depth int, nodes *int) error {
	if node == nil {
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue contains an empty node")
	}
	*nodes++
	if *nodes > maxCatalogueNodes {
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue node bound exceeded")
	}
	if depth > maxCatalogueDepth {
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue nesting bound exceeded")
	}
	if node.Kind == yaml.AliasNode {
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue aliases are not allowed")
	}
	if node.Anchor != "" {
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue anchors are not allowed")
	}
	if node.Tag != "" && strings.HasPrefix(node.Tag, "!") && !strings.HasPrefix(node.Tag, "!!") {
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue custom tags are not allowed")
	}
	switch node.Kind {
	case yaml.ScalarNode:
		if node.Value == "<<" {
			return catalogueError(apperr.ErrRegionUnsupported, "catalogue merge keys are not allowed")
		}
		switch node.Tag {
		case "", "!!str", "!!int", "!!bool", "!!float", "!!null":
		default:
			return catalogueError(apperr.ErrRegionUnsupported, "catalogue scalar tag is not allowed")
		}
		if node.Tag == "!!null" {
			return catalogueError(apperr.ErrRegionUnsupported, "catalogue null values are not allowed")
		}
	case yaml.MappingNode:
		if len(node.Content)%2 != 0 {
			return catalogueError(apperr.ErrRegionUnsupported, "catalogue mapping is malformed")
		}
		seen := make(map[string]bool, len(node.Content)/2)
		for index := 0; index < len(node.Content); index += 2 {
			key := node.Content[index]
			if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
				return catalogueError(apperr.ErrRegionUnsupported, "catalogue mapping keys must be strings")
			}
			if key.Value == "<<" || seen[key.Value] {
				return catalogueError(apperr.ErrConflict, "catalogue mapping key is duplicated or merged")
			}
			seen[key.Value] = true
			if err := validateYAMLTree(node.Content[index+1], depth+1, nodes); err != nil {
				return err
			}
		}
		return nil
	case yaml.SequenceNode:
		for _, child := range node.Content {
			if err := validateYAMLTree(child, depth+1, nodes); err != nil {
				return err
			}
		}
		return nil
	default:
		return catalogueError(apperr.ErrRegionUnsupported, "catalogue node kind is unsupported")
	}
	return nil
}

func mappingNode(node *yaml.Node, label string, allowed ...string) (map[string]*yaml.Node, error) {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil, catalogueError(apperr.ErrRegionUnsupported, "%s must be a mapping", label)
	}
	allow := make(map[string]bool, len(allowed))
	for _, key := range allowed {
		allow[key] = true
	}
	out := make(map[string]*yaml.Node, len(node.Content)/2)
	for index := 0; index < len(node.Content); index += 2 {
		keyNode := node.Content[index]
		if keyNode.Kind != yaml.ScalarNode || keyNode.Tag != "!!str" || !allow[keyNode.Value] {
			return nil, catalogueError(apperr.ErrRegionUnsupported, "%s contains an unknown key", label)
		}
		if _, exists := out[keyNode.Value]; exists {
			return nil, catalogueError(apperr.ErrConflict, "%s contains a duplicate key", label)
		}
		out[keyNode.Value] = node.Content[index+1]
	}
	for _, key := range allowed {
		if key == "keys" || key == "rule" || key == "emergency_authorities" {
			continue
		}
		if _, ok := out[key]; !ok {
			// mappingNode only enforces required keys for keys the caller
			// explicitly requires elsewhere; conditionally required keys are
			// checked by their owner.
		}
	}
	return out, nil
}

func exactString(node *yaml.Node, label string) (string, error) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!str" || node.Value == "" {
		return "", catalogueError(apperr.ErrRegionUnsupported, "%s must be an exact nonempty string", label)
	}
	return node.Value, nil
}

func exactBool(node *yaml.Node, label string) (bool, error) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
		return false, catalogueError(apperr.ErrRegionUnsupported, "%s must be an exact boolean", label)
	}
	switch node.Value {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, catalogueError(apperr.ErrRegionUnsupported, "%s must be true or false", label)
	}
}

func exactInt(node *yaml.Node, label string) (int, error) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!int" {
		return 0, catalogueError(apperr.ErrRegionUnsupported, "%s must be an exact integer", label)
	}
	if node.Value != "1" {
		return 0, catalogueError(apperr.ErrRegionUnsupported, "%s is unsupported", label)
	}
	return 1, nil
}

func (c *Catalogue) clone() *Catalogue {
	if c == nil {
		return nil
	}
	return &Catalogue{Version: c.Version, Regions: cloneRegions(c.Regions)}
}

// ProviderScopes resolves every operator binding for one registered provider in
// catalogue declaration order.
func (r *RegionRegistry) ProviderScopes(provider model.SourceID) []ProviderScope {
	if r == nil || !registeredProvider(provider) {
		return nil
	}
	scopes := make([]ProviderScope, 0)
	for _, regionID := range r.order {
		region := r.regions[regionID]
		for _, operator := range region.Operators {
			for _, binding := range operator.Bindings {
				if binding.Source != provider {
					continue
				}
				queues := make([]Queue, len(operator.Queues))
				copy(queues, operator.Queues)
				scopes = append(scopes, ProviderScope{
					Region:       region.ID,
					RegionName:   region.Name,
					Operator:     operator.ID,
					OperatorName: operator.SourceName,
					Slug:         binding.Slug,
					Enabled:      region.Enabled,
					DynamicRule:  operator.DynamicRule,
					Queues:       queues,
					Schedule:     append([]model.SourceID(nil), operator.ScheduleProviders...),
					Emergency:    append([]model.SourceID(nil), operator.EmergencyAuthorities...),
				})
			}
		}
	}
	return scopes
}

// DefaultOperatorPolicy derives the default startup route policy from the
// embedded catalogue.
func DefaultOperatorPolicy() (OperatorPolicy, error) {
	catalogue, err := EmbeddedCatalogue()
	if err != nil {
		return OperatorPolicy{}, err
	}
	registry, err := NewRegionRegistry(catalogue.Regions)
	if err != nil {
		return OperatorPolicy{}, err
	}
	var policy OperatorPolicy
	for _, region := range registry.Regions() {
		if !region.Enabled {
			continue
		}
		seen := make(map[model.SourceID]bool)
		var ordered []model.SourceID
		for _, operator := range region.Operators {
			for _, provider := range operator.ScheduleProviders {
				if !seen[provider] {
					seen[provider] = true
					ordered = append(ordered, provider)
				}
			}
		}
		if len(ordered) == 0 {
			return OperatorPolicy{}, catalogueError(apperr.ErrRegionUnsupported, "enabled region has no schedule provider")
		}
		key := CapabilityKey{Region: region.ID, Kind: CapabilitySchedules}
		policy.Enabled = append(policy.Enabled, key)
		route := OperatorRoute{Region: region.ID, Kind: CapabilitySchedules, Primary: ordered[0]}
		if len(ordered) > 1 {
			if region.ID == "dnipro" {
				return OperatorPolicy{}, catalogueError(apperr.ErrRegionUnsupported, "dnipro must not configure a fallback")
			}
			route.Fallback = ordered[1]
		}
		if len(ordered) > 2 {
			return OperatorPolicy{}, catalogueError(apperr.ErrRegionUnsupported, "too many live schedule providers")
		}
		policy.Routes = append(policy.Routes, route)
	}
	return policy, nil
}
