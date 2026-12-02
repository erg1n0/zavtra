// Package announcement composes, previews, schedules, dispatches, and audits
// administrative announcements. Content is plain text with a restricted
// Telegram HTML subset: text is escaped at render time, only the allowed tags
// survive, and the same renderer produces both the preview and the delivered
// text so they cannot diverge.
package announcement

import (
	"fmt"
	"html"
	"net/url"
	"strings"
	"unicode/utf16"

	"energy-mk/internal/apperr"
)

// MaxBodyLength is Telegram's maximum message length in UTF-16 code units.
const MaxBodyLength = 4096

// Rendered is the delivery form of announcement content.
type Rendered struct {
	// Text is the Telegram HTML message body.
	Text string
	// Length counts UTF-16 code units, the unit Telegram limits.
	Length int
}

// Renderer turns authored body text into the delivered message text. Preview
// and dispatch both use this interface, so previewed text equals delivered
// text for unchanged content.
type Renderer interface {
	Render(body string) (Rendered, error)
}

// HTMLRenderer renders the restricted Telegram HTML subset. Plain text is
// escaped; allowed tags are preserved verbatim. Unsupported markup is rejected
// rather than silently stripped so an administrator never schedules content
// that displays differently than intended.
type HTMLRenderer struct{}

// simpleTags are the tags allowed without attributes.
var simpleTags = map[string]bool{
	"b": true, "i": true, "u": true, "s": true, "code": true, "pre": true,
}

// Render validates and renders body text.
func (HTMLRenderer) Render(body string) (Rendered, error) {
	if strings.TrimSpace(body) == "" {
		return Rendered{}, invalidBody("body is required")
	}
	var out strings.Builder
	var stack []string
	for index := 0; index < len(body); {
		if body[index] != '<' || index+1 >= len(body) || !startsMarkup(body[index+1]) {
			// Plain text, including a literal less-than sign such as "10 < 20".
			end := len(body)
			if next := strings.IndexByte(body[index+1:], '<'); next >= 0 {
				end = index + 1 + next
			}
			out.WriteString(html.EscapeString(body[index:end]))
			index = end
			continue
		}
		end := strings.IndexByte(body[index:], '>')
		if end < 0 {
			return Rendered{}, invalidBody("unsupported markup: unterminated tag")
		}
		end += index
		tag := body[index+1 : end]
		rendered, err := renderTag(tag, &stack)
		if err != nil {
			return Rendered{}, err
		}
		out.WriteString(rendered)
		index = end + 1
	}
	if len(stack) > 0 {
		return Rendered{}, invalidBody(fmt.Sprintf("unsupported markup: unclosed <%s>", stack[len(stack)-1]))
	}
	text := out.String()
	length := len(utf16.Encode([]rune(text)))
	if length > MaxBodyLength {
		return Rendered{}, invalidBody(fmt.Sprintf("body is too long: %d characters, limit %d", length, MaxBodyLength))
	}
	return Rendered{Text: text, Length: length}, nil
}

func startsMarkup(next byte) bool {
	return next == '/' || (next >= 'a' && next <= 'z') || (next >= 'A' && next <= 'Z')
}

func renderTag(tag string, stack *[]string) (string, error) {
	closing := strings.HasPrefix(tag, "/")
	name := tag
	if closing {
		name = strings.TrimPrefix(name, "/")
		if strings.TrimSpace(name) != name || name == "" {
			return "", invalidBody("unsupported markup: malformed closing tag")
		}
	}
	lower := strings.ToLower(name)
	if closing {
		if !simpleTags[lower] && lower != "a" {
			return "", invalidBody(fmt.Sprintf("unsupported markup: </%s>", name))
		}
		if len(*stack) == 0 || (*stack)[len(*stack)-1] != lower {
			return "", invalidBody(fmt.Sprintf("unsupported markup: </%s> does not match open tags", name))
		}
		*stack = (*stack)[:len(*stack)-1]
		return fmt.Sprintf("</%s>", lower), nil
	}
	if simpleTags[lower] {
		if strings.TrimSpace(name) != lower {
			return "", invalidBody(fmt.Sprintf("unsupported markup: attributes on <%s>", lower))
		}
		*stack = append(*stack, lower)
		return fmt.Sprintf("<%s>", lower), nil
	}
	if !strings.HasPrefix(lower, "a ") && lower != "a" {
		return "", invalidBody(fmt.Sprintf("unsupported markup: <%s>", name))
	}
	href, err := parseHref(name[1:])
	if err != nil {
		return "", err
	}
	for _, open := range *stack {
		if open == "a" {
			return "", invalidBody("unsupported markup: nested <a>")
		}
	}
	*stack = append(*stack, "a")
	return fmt.Sprintf(`<a href="%s">`, escapeHref(href)), nil
}

func parseHref(rest string) (string, error) {
	rest = strings.TrimSpace(rest)
	if !strings.HasPrefix(rest, `href="`) || !strings.HasSuffix(rest, `"`) {
		return "", invalidBody("unsupported markup: <a> requires a quoted href")
	}
	href := strings.TrimSuffix(strings.TrimPrefix(rest, `href="`), `"`)
	if href == "" {
		return "", invalidBody("unsupported markup: empty href")
	}
	if strings.ContainsAny(href, `"'<>`) {
		return "", invalidBody("unsupported markup: invalid character in href")
	}
	parsed, err := url.Parse(href)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", invalidBody("unsupported markup: href must be an absolute http or https URL")
	}
	return href, nil
}

func escapeHref(href string) string {
	return strings.ReplaceAll(href, "&", "&amp;")
}

func invalidBody(message string) error {
	return &apperr.ValidationError{Field: "body", Err: fmt.Errorf("%s", message)}
}
