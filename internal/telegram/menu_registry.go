package telegram

import (
	"errors"
	"strconv"
	"strings"
)

var (
	ErrMenuExpired      = errors.New("menu expired")
	ErrCallbackRejected = errors.New("callback rejected")
	ErrMenuUnbound      = errors.New("menu unbound")
	ErrUnsupportedChat  = errors.New("unsupported chat")
)

// MenuScreen is a closed set of screen identifiers, not render text.
type MenuScreen string

func (s MenuScreen) valid() bool {
	switch s {
	case "setup_region", "setup_operator", "setup_queue", "settings_root", "alerts", "lead",
		"quiet_start_hour", "quiet_start_minute", "quiet_end_hour", "quiet_end_minute",
		"silence", "profiles", "profile_settings", "delete_confirm":
		return true
	default:
		return false
	}
}

// MenuButton identifies one server-issued action and its absolute target.
// Catalog-dependent targets must also pass the profile service validator
// against the active region, operator, and source mapping before any write.
type MenuButton struct {
	Action string
	Target string
}

// Validate checks the closed registry and the canonical target syntax.
func (b MenuButton) Validate() error {
	prefix, value, prefixed := strings.Cut(b.Target, ":")
	screen := prefixed && prefix == "screen" && MenuScreen(value).valid()
	onOff := b.Target == "on" || b.Target == "off"
	valid := false
	switch b.Action {
	case "navigate", "back":
		valid = screen
	case "cancel":
		valid = screen || b.Target == "close"
	case "set_region", "set_operator", "set_queue":
		valid = prefixed && prefix == b.Action[len("set_"):] && menuCatalogCode(value)
	case "toggle_alert":
		switch prefix {
		case "prewarning", "start", "change", "cancellation", "restoration", "tomorrow_publication", "tomorrow_revision":
			valid = prefixed && (value == "on" || value == "off")
		}
	case "set_all_alerts", "set_emergency":
		valid = onOff
	case "step_lead", "set_lead":
		valid = prefix == "minutes" && menuNumber(value, 1, 120, false)
	case "set_quiet_hour":
		valid = prefix == "hour" && menuNumber(value, 0, 23, true)
	case "set_quiet_minute":
		valid = prefix == "minute" && menuNumber(value, 0, 59, true)
	case "clear_quiet":
		valid = b.Target == "off"
	case "select_profile":
		valid = prefix == "profile" && menuProfileSlot(value)
	case "add_profile":
		valid = prefix == "add" && menuProfileSlot(value)
	case "set_profile_silence":
		_, _, valid = menuSilenceTarget(b.Target)
	case "delete_request":
		valid = b.Target == "screen:delete_confirm"
	case "delete_confirm":
		valid = b.Target == "confirm"
	}
	if !valid {
		return ErrCallbackRejected
	}
	return nil
}

// menuSilenceTarget parses both accepted absolute silence targets: the
// /silence form "<slot>:on|off" and the profile-settings form
// "notifications:<slot>:on|off". It returns the canonical slot key and the
// absolute silent state the press would write.
func menuSilenceTarget(target string) (string, bool, bool) {
	parts := strings.Split(target, ":")
	switch {
	case len(parts) == 2:
	case len(parts) == 3 && parts[0] == "notifications":
	default:
		return "", false, false
	}
	key, state := parts[len(parts)-2], parts[len(parts)-1]
	if !menuProfileSlot(key) || (state != "on" && state != "off") {
		return "", false, false
	}
	return key, state == "off", true
}

func menuNumber(s string, min, max int, padded bool) bool {
	if len(s) == 0 || len(s) > 5 || padded && len(s) != 2 || !padded && len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(s)
	return err == nil && n >= min && n <= max
}

func menuProfileSlot(s string) bool {
	return s == "home" || s == "work" || s == "family"
}

func menuCatalogCode(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			continue
		}
		if i == 0 || c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}
