package ordo

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrInvalidConfig indicates an invalid Ordo or Stage configuration.
	ErrInvalidConfig = errors.New("ordo: invalid configuration")
	// ErrInvalidJSON indicates a payload is not valid JSON.
	ErrInvalidJSON = errors.New("ordo: invalid json")
	// ErrUnknownStage indicates Verdict.NextStage references a stage name that is not registered.
	ErrUnknownStage = errors.New("ordo: unknown stage")
	// ErrEmptyReason indicates an evaluator returned a verdict without a reason.
	ErrEmptyReason = errors.New("ordo: empty verdict reason")
)

func validateJSON(label string, raw json.RawMessage) error {
	if !json.Valid(raw) {
		return fmt.Errorf("%w: %s", ErrInvalidJSON, label)
	}
	return nil
}

func validateVerdict(label string, v Verdict) error {
	if strings.TrimSpace(v.Reason) == "" {
		return fmt.Errorf("%w: %s", ErrEmptyReason, label)
	}
	return nil
}
