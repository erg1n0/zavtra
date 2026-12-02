// Package offenergy fetches and normalizes the undocumented public JSON API of
// off.energy.mk.ua for the Mykolaiv operator. The wire contract is not
// published: only explicitly observed and validated structure becomes schedule
// state, and every unknown shape fails closed. All data is advisory and derived
// from published schedules, never from measured household power.
package offenergy

import (
	"fmt"
	"time"
	_ "time/tzdata" // keep Europe/Kyiv DST rules available in a minimal runtime image

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

const (
	// SourceID is the stable source identity recorded in provenance. It is the
	// concrete source, never the composite policy value.
	SourceID model.SourceID = "official"
	// PayloadVersion names the observed JSON payload structure this adapter
	// supports. It must change together with the parser, README, and fixtures.
	PayloadVersion = "official-json-v2"
	// Region is the only region this source covers.
	Region model.RegionID = "mykolaiv"
	// Operator is the operator scope of the official Mykolaiv payload.
	Operator model.OperatorID = "mykolaivoblenergo"
	// OperatorName is the verified source name of the operator.
	OperatorName = "Миколаївобленерго"
)

// Observed unauthenticated endpoint paths. They are evidence of the public
// frontend's requests, not a documented or guaranteed API contract.
const (
	PathGPVQueues    = "/api/outage-queue/by-type/3"
	PathGAVQueues    = "/api/outage-queue/by-type/1"
	PathSGAVQueues   = "/api/outage-queue/by-type/2"
	PathTimeSeries   = "/api/schedule/time-series"
	PathActiveDays   = "/api/v2/schedule/active"
	pathTimeSeriesID = "time_series"
	pathGAVID        = "gav"
	pathSGAVID       = "sgav"
	pathGPMID        = "gpv"
	pathActiveID     = "active"
)

// CatalogueKind identifies one emergency catalogue endpoint.
type CatalogueKind int

const (
	// CatalogueGAV is the type-1 ГАВ catalogue.
	CatalogueGAV CatalogueKind = 1
	// CatalogueSGAV is the type-2 СГАВ catalogue.
	CatalogueSGAV CatalogueKind = 2
)

// Label returns the lower-case name used in digests and health.
func (k CatalogueKind) Label() string {
	switch k {
	case CatalogueGAV:
		return "gav"
	case CatalogueSGAV:
		return "sgav"
	default:
		return fmt.Sprintf("catalogue-%d", int(k))
	}
}

// Role is the caller-selected role of a source in the regional policy.
type Role string

const (
	// RolePrimary marks the selected primary source.
	RolePrimary Role = "primary"
	// RoleFallback marks the fallback source.
	RoleFallback Role = "fallback"
)

// Valid reports whether the role is one of the two policy roles.
func (r Role) Valid() bool { return r == RolePrimary || r == RoleFallback }

var kyivLocation = mustLoadKyivLocation()

func mustLoadKyivLocation() *time.Location {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic("energy-mk: load Europe/Kyiv: " + err.Error())
	}
	return location
}

func incompatible(format string, args ...any) error {
	return fmt.Errorf("%w: %s", apperr.ErrPayloadIncompatible, fmt.Sprintf(format, args...))
}
