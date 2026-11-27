package counternoise

import "counternoise.io/internals/model"

// The finish and long-process marks are defined once, in the model package,
// because the log parser normalizes the same names.
const (
	OutcomeSuccess = model.OutcomeSuccess
	OutcomeFailure = model.OutcomeFailure
)

// traceMark reads the explicit mark from a record's attributes and event name.
func traceMark(attrs map[string]string, event string) (outcome string, long bool) {
	return model.Mark(attrs, event)
}
