package telegram

import (
	"strings"
	"testing"
)

// The bot surface has no preview or test-message action: adminctl preview is
// the only entry point for rendering a schedule preview or sending the
// labelled admin test message, and it is reachable only through the CLI
// process, never through a command, callback, or menu route.
func TestCommandsExposeNoPreviewOrTestSendRoute(t *testing.T) {
	for _, command := range Commands() {
		assertNoPreviewName(t, "command "+command.Name, command.Name)
	}
	for _, item := range Menu() {
		assertNoPreviewName(t, "menu command "+item.Command, item.Command)
	}
}

func assertNoPreviewName(t *testing.T, what, name string) {
	t.Helper()
	lowered := strings.ToLower(name)
	for _, banned := range []string{"preview", "test", "admin"} {
		if strings.Contains(lowered, banned) {
			t.Fatalf("%s exposes a preview or test-send route", what)
		}
	}
}
