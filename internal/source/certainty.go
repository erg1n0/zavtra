package source

import (
	"bytes"
	"encoding/json"
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

// PayloadStructureVersion names the Ranok embedded Next.js Flight payload
// structure this service supports. It is recorded on every snapshot and must
// match the structure documented in this package's README.
const PayloadStructureVersion = "ranok-nextjs-flight-v2"

// CertaintyFromMaybe maps a Ranok slot's `maybe` flag to canonical interval
// certainty. An absent flag or `maybe: false` is the source's normal way of
// publishing a definite slot; `maybe: true` is a possible slot. Any other
// value is not guessed and rejects the publication.
func CertaintyFromMaybe(maybe json.RawMessage) (model.Certainty, error) {
	if maybe == nil {
		return model.CertaintyDefinite, nil
	}
	trimmed := bytes.TrimSpace(maybe)
	if len(trimmed) == 0 {
		return "", fmt.Errorf("%w: empty slot certainty flag", apperr.ErrPayloadIncompatible)
	}
	switch string(trimmed) {
	case "false":
		return model.CertaintyDefinite, nil
	case "true":
		return model.CertaintyPossible, nil
	default:
		return "", fmt.Errorf("%w: unrecognized slot certainty flag %s", apperr.ErrPayloadIncompatible, trimmed)
	}
}
