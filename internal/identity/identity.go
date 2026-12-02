// Package identity defines the stable user and chat identifiers shared by the
// bot, profiles, delivery, and administration.
package identity

// UserID is a Telegram user identifier.
type UserID int64

// Valid reports whether the identifier can refer to a user.
func (u UserID) Valid() bool { return u > 0 }

// ChatID is a Telegram chat identifier. Group and channel chats are negative.
type ChatID int64

// Valid reports whether the identifier can refer to a chat.
func (c ChatID) Valid() bool { return c != 0 }
