package telegram

import (
	"reflect"
	"testing"
)

func TestMenuClearUnsetQuietHoursIsNoop(t *testing.T) {
	view := flowView()
	view.QuietHours = nil
	state := MenuState{Screen: "settings_root"}
	button := MenuButton{Action: "clear_quiet", Target: "off"}

	next, change, err := menuReduce(view, state, button)
	if err != nil {
		t.Fatalf("menuReduce: %v", err)
	}
	if change != nil || !reflect.DeepEqual(next, state) {
		t.Fatalf("clear unset quiet hours = state %+v, change %+v; want unchanged state and no change", next, change)
	}
}
