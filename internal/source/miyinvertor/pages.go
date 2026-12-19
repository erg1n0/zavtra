// Package miyinvertor fetches and normalizes the published public schedule
// pages of miyinvertor.com.ua. Each region page is one operator scope: a page
// carries no operator identifier of its own, so the operator is fixed by the
// page URL. There is no API input and no fallback to another source.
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

// Page is one fetched operator page under /grafik/.
type Page string

// Observed operator pages.
const (
	PageMykolaiv  Page = "mykolaiv"
	PageDnipro    Page = "dnipro"
	PageDniproCEK Page = "dnipro-cek"
)

// OperatorScope is one page and the operator identity it publishes for.
type OperatorScope struct {
	Page         Page
	Operator     model.OperatorID
	OperatorName string // verified RegionRegistry source name
}

var regionScopes = map[model.RegionID][]OperatorScope{
	"mykolaiv": {{
		Page:         PageMykolaiv,
		Operator:     "mykolaivoblenergo",
		OperatorName: "Миколаївобленерго",
	}},
	"dnipro": {
		{Page: PageDnipro, Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)"},
		{Page: PageDniproCEK, Operator: "tsek", OperatorName: "ЦЕК"},
	},
}

// Scopes returns the operator pages that make up one region, in declaration
// order. An unsupported or disabled region is rejected, never fetched.
func Scopes(region model.RegionID) ([]OperatorScope, error) {
	scopes, ok := regionScopes[region]
	if !ok {
		return nil, fmt.Errorf("%w: region %s has no miyinvertor pages", apperr.ErrRegionUnsupported, region)
	}
	return append([]OperatorScope(nil), scopes...), nil
}

// ScopeForPage resolves one page to its operator scope.
func ScopeForPage(page Page) (OperatorScope, error) {
	for _, scopes := range regionScopes {
		for _, scope := range scopes {
			if scope.Page == page {
				return scope, nil
			}
		}
	}
	return OperatorScope{}, fmt.Errorf("%w: unknown miyinvertor page %q", apperr.ErrRegionUnsupported, page)
}

// RegionForPage returns the region a page belongs to.
func RegionForPage(page Page) (model.RegionID, error) {
	for region, scopes := range regionScopes {
		for _, scope := range scopes {
			if scope.Page == page {
				return region, nil
			}
		}
	}
	return "", fmt.Errorf("%w: unknown miyinvertor page %q", apperr.ErrRegionUnsupported, page)
}

// DetectPage identifies the operator page from the parsed document title. It
// never guesses: an unrecognized title is incompatible.
func DetectPage(title string) (Page, error) {
	switch {
	case contains(title, "(ЦЕК)"):
		return PageDniproCEK, nil
	case contains(title, "Дніпропетровська область"):
		return PageDnipro, nil
	case contains(title, "Миколаївська область"):
		return PageMykolaiv, nil
	default:
		return "", fmt.Errorf("%w: unrecognized miyinvertor page title %q", apperr.ErrPayloadIncompatible, title)
	}
}

// Capabilities declares the regions and operators this source serves.
func Capabilities() []source.Capability {
	regions := []model.RegionID{"mykolaiv", "dnipro"}
	capabilities := make([]source.Capability, 0, len(regions))
	for _, region := range regions {
		scopes := regionScopes[region]
		operators := make([]model.OperatorID, 0, len(scopes))
		for _, scope := range scopes {
			operators = append(operators, scope.Operator)
		}
		capabilities = append(capabilities, source.Capability{
			Region:    region,
			Kind:      source.CapabilitySchedules,
			Official:  true,
			Operators: operators,
		})
	}
	return capabilities
}
