package identity_test

import (
	"testing"

	"energy-mk/internal/identity"
)

func TestUserIDValid(t *testing.T) {
	tests := []struct {
		name string
		id   identity.UserID
		want bool
	}{
		{"positive", identity.UserID(42), true},
		{"zero", identity.UserID(0), false},
		{"negative", identity.UserID(-42), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.id.Valid(); got != tt.want {
				t.Errorf("UserID(%d).Valid() = %v, want %v", int64(tt.id), got, tt.want)
			}
		})
	}
}

func TestChatIDValid(t *testing.T) {
	tests := []struct {
		name string
		id   identity.ChatID
		want bool
	}{
		{"private chat", identity.ChatID(42), true},
		{"group chat", identity.ChatID(-1001234567890), true},
		{"zero", identity.ChatID(0), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.id.Valid(); got != tt.want {
				t.Errorf("ChatID(%d).Valid() = %v, want %v", int64(tt.id), got, tt.want)
			}
		})
	}
}
