// Package miyinvertor fetches and normalizes the published public schedule
// pages of miyinvertor.com.ua. Each region page is one operator scope: the
// operator is fixed by the page URL, and the Odesa page additionally requires
// its published source attribution to match. There is no API input and no
// fallback to another source.
package miyinvertor

import (
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// SourceID is the stable identity recorded in provenance for this source.
const SourceID model.SourceID = "miyinvertor"

// PayloadStructureVersion names the observed public HTML structure this
// adapter supports. It is recorded on every snapshot and must be updated
// together with the parser, README, and fixtures.
const PayloadStructureVersion = "miyinvertor-html-v5"

// Page is one fetched operator page slug under /grafik/.
type Page string

// Observed operator pages bound in the trusted catalogue.
const (
	PageMykolaiv  Page = "mykolaiv"
	PageDnipro    Page = "dnipro"
	PageDniproCEK Page = "dnipro-cek"
	PageOdesa     Page = "odesa"
)

// OperatorScope is one page and the operator identity it publishes for.
type OperatorScope struct {
	Page         Page
	Region       model.RegionID
	RegionName   string
	Operator     model.OperatorID
	OperatorName string // verified RegionRegistry source name
	DynamicRule  string
}

func catalogueScopes() []OperatorScope {
	providerScopes := source.DefaultProviderScopes(source.ProviderMiyinvertor)
	scopes := make([]OperatorScope, 0, len(providerScopes))
	for _, scope := range providerScopes {
		scopes = append(scopes, OperatorScope{
			Page:         Page(scope.Slug),
			Region:       scope.Region,
			RegionName:   scope.RegionName,
			Operator:     scope.Operator,
			OperatorName: scope.OperatorName,
			DynamicRule:  scope.DynamicRule,
		})
	}
	return scopes
}

// Scopes returns the operator pages that make up one region, in declaration
// order. An unsupported region is rejected, never fetched.
func Scopes(region model.RegionID) ([]OperatorScope, error) {
	var scopes []OperatorScope
	for _, scope := range catalogueScopes() {
		if scope.Region == region {
			scopes = append(scopes, scope)
		}
	}
	if len(scopes) == 0 {
		return nil, fmt.Errorf("%w: region %s has no miyinvertor pages", apperr.ErrRegionUnsupported, region)
	}
	return scopes, nil
}

// ScopeForPage resolves one page to its operator scope.
func ScopeForPage(page Page) (OperatorScope, error) {
	for _, scope := range catalogueScopes() {
		if scope.Page == page {
			return scope, nil
		}
	}
	return OperatorScope{}, fmt.Errorf("%w: unknown miyinvertor page", apperr.ErrRegionUnsupported)
}

// RegionForPage returns the region a page belongs to.
func RegionForPage(page Page) (model.RegionID, error) {
	scope, err := ScopeForPage(page)
	if err != nil {
		return "", err
	}
	return scope.Region, nil
}

// DetectPage identifies the operator page from the parsed document title. It
// never guesses: an unrecognized title is incompatible.
func DetectPage(title string) (Page, error) {
	switch {
	case contains(title, "(ЦЕК)"):
		return PageDniproCEK, nil
	case contains(title, "Дніпропетровська область"):
		return PageDnipro, nil
	case contains(title, "Одеська область"):
		return PageOdesa, nil
	case contains(title, "Миколаївська область"):
		return PageMykolaiv, nil
	default:
		return "", fmt.Errorf("%w: unrecognized miyinvertor page title", apperr.ErrPayloadIncompatible)
	}
}

// Capabilities declares the regions and operators this source serves.
func Capabilities() []source.Capability {
	scopes := catalogueScopes()
	capabilities := make([]source.Capability, 0)
	indexByRegion := make(map[model.RegionID]int)
	for _, scope := range scopes {
		if index, ok := indexByRegion[scope.Region]; ok {
			capabilities[index].Operators = append(capabilities[index].Operators, scope.Operator)
			continue
		}
		indexByRegion[scope.Region] = len(capabilities)
		capabilities = append(capabilities, source.Capability{
			Region:    scope.Region,
			Kind:      source.CapabilitySchedules,
			Official:  true,
			Operators: []model.OperatorID{scope.Operator},
		})
	}
	return capabilities
}

// pageForRegionOperator resolves the configured page slug for one operator.
func pageForRegionOperator(region model.RegionID, operator model.OperatorID) (Page, OperatorScope, error) {
	for _, scope := range catalogueScopes() {
		if scope.Region == region && scope.Operator == operator {
			return scope.Page, scope, nil
		}
	}
	return "", OperatorScope{}, fmt.Errorf("%w: region %s has no miyinvertor page for operator %s", apperr.ErrRegionUnsupported, region, operator)
}
