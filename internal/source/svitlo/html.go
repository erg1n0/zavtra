package svitlo

import (
	"fmt"
	"html"
	"strings"
)

const (
	// MaxDOMNodes bounds total parsed DOM nodes, including the document root.
	MaxDOMNodes = 50000
	// MaxAttributes bounds total parsed attributes across the document.
	MaxAttributes = 200000
	// MaxNestingDepth bounds element nesting depth.
	MaxNestingDepth = 128
)

type htmlNode struct {
	tag      string
	attrs    map[string]string
	classes  []string
	text     strings.Builder
	segments []htmlSegment
	children []*htmlNode
	parent   *htmlNode
}

type htmlSegment struct {
	child      *htmlNode
	start, end int
}

var voidTags = map[string]bool{
	"area": true, "base": true, "br": true, "col": true, "embed": true,
	"hr": true, "img": true, "input": true, "link": true, "meta": true,
	"param": true, "source": true, "track": true, "wbr": true,
}

var rawTextTags = map[string]bool{
	"script": true, "style": true, "template": true,
}

func (n *htmlNode) hasClass(name string) bool {
	for _, class := range n.classes {
		if class == name {
			return true
		}
	}
	return false
}

func (n *htmlNode) attr(name string) (string, bool) {
	value, ok := n.attrs[name]
	return value, ok
}

func (n *htmlNode) textContent() string {
	return n.text.String()
}

func parseHTMLDocument(body []byte) (*htmlNode, error) {
	input := string(body)
	root := &htmlNode{tag: "#document"}
	stack := []*htmlNode{root}
	nodes := 1
	attributes := 0
	pos := 0
	appendText := func(text string) {
		if text == "" {
			return
		}
		node := stack[len(stack)-1]
		start := node.text.Len()
		node.text.WriteString(html.UnescapeString(text))
		end := node.text.Len()
		if last := len(node.segments) - 1; last >= 0 && node.segments[last].child == nil {
			node.segments[last].end = end
			return
		}
		node.segments = append(node.segments, htmlSegment{start: start, end: end})
	}

	for pos < len(input) {
		next := strings.IndexByte(input[pos:], '<')
		if next < 0 {
			appendText(input[pos:])
			break
		}
		if next > 0 {
			appendText(input[pos : pos+next])
		}
		pos += next
		rest := input[pos:]

		switch {
		case strings.HasPrefix(rest, "<!--"):
			end := strings.Index(rest[4:], "-->")
			if end < 0 {
				return nil, fmt.Errorf("%w: unterminated html comment", errIncompatible)
			}
			pos += 4 + end + 3
		case strings.HasPrefix(rest, "<!"):
			end := strings.IndexByte(rest, '>')
			if end < 0 {
				return nil, fmt.Errorf("%w: unterminated html declaration", errIncompatible)
			}
			pos += end + 1
		case strings.HasPrefix(rest, "<?"):
			end := strings.IndexByte(rest, '>')
			if end < 0 {
				return nil, fmt.Errorf("%w: unterminated processing instruction", errIncompatible)
			}
			pos += end + 1
		case strings.HasPrefix(rest, "</"):
			pos += 2
			nameStart := pos
			for pos < len(input) && isTagNameByte(input[pos]) {
				pos++
			}
			if pos == nameStart {
				return nil, fmt.Errorf("%w: malformed closing tag", errIncompatible)
			}
			name := strings.ToLower(input[nameStart:pos])
			for pos < len(input) && isSpaceByte(input[pos]) {
				pos++
			}
			if pos >= len(input) || input[pos] != '>' {
				return nil, fmt.Errorf("%w: malformed closing tag", errIncompatible)
			}
			pos++
			if len(stack) <= 1 || stack[len(stack)-1].tag != name {
				return nil, fmt.Errorf("%w: mismatched closing tag", errIncompatible)
			}
			stack = stack[:len(stack)-1]
		default:
			pos++ // consume '<'
			nameStart := pos
			for pos < len(input) && isTagNameByte(input[pos]) {
				pos++
			}
			if pos == nameStart {
				return nil, fmt.Errorf("%w: malformed opening tag", errIncompatible)
			}
			name := strings.ToLower(input[nameStart:pos])
			attrs := map[string]string{}
			selfClosing := false
			closed := false
			for pos < len(input) {
				for pos < len(input) && isSpaceByte(input[pos]) {
					pos++
				}
				if pos >= len(input) {
					return nil, fmt.Errorf("%w: unterminated opening tag", errIncompatible)
				}
				if input[pos] == '>' {
					pos++
					closed = true
					break
				}
				if input[pos] == '/' {
					if pos+1 < len(input) && input[pos+1] == '>' {
						pos += 2
						selfClosing = true
						closed = true
						break
					}
					return nil, fmt.Errorf("%w: malformed tag close", errIncompatible)
				}
				attrStart := pos
				for pos < len(input) && !isSpaceByte(input[pos]) && input[pos] != '=' && input[pos] != '>' && input[pos] != '/' {
					pos++
				}
				if pos == attrStart {
					return nil, fmt.Errorf("%w: malformed attribute name", errIncompatible)
				}
				attrName := strings.ToLower(input[attrStart:pos])
				if _, exists := attrs[attrName]; exists {
					return nil, fmt.Errorf("%w: duplicate html attribute", errIncompatible)
				}
				attributes++
				if attributes > MaxAttributes {
					return nil, fmt.Errorf("%w: document exceeds attribute bound", errIncompatible)
				}
				for pos < len(input) && isSpaceByte(input[pos]) {
					pos++
				}
				attrValue := ""
				if pos < len(input) && input[pos] == '=' {
					pos++
					for pos < len(input) && isSpaceByte(input[pos]) {
						pos++
					}
					if pos >= len(input) {
						return nil, fmt.Errorf("%w: unterminated attribute value", errIncompatible)
					}
					if input[pos] == '"' || input[pos] == '\'' {
						quote := input[pos]
						pos++
						valueStart := pos
						for pos < len(input) && input[pos] != quote {
							pos++
						}
						if pos >= len(input) {
							return nil, fmt.Errorf("%w: unterminated quoted attribute", errIncompatible)
						}
						attrValue = html.UnescapeString(input[valueStart:pos])
						pos++
					} else {
						valueStart := pos
						for pos < len(input) && !isSpaceByte(input[pos]) && input[pos] != '>' {
							pos++
						}
						if pos == valueStart {
							return nil, fmt.Errorf("%w: missing attribute value", errIncompatible)
						}
						attrValue = html.UnescapeString(input[valueStart:pos])
					}
				}
				attrs[attrName] = attrValue
			}
			if !closed {
				return nil, fmt.Errorf("%w: unterminated opening tag", errIncompatible)
			}

			nodes++
			if nodes > MaxDOMNodes {
				return nil, fmt.Errorf("%w: document exceeds node bound", errIncompatible)
			}
			node := &htmlNode{tag: name, attrs: attrs, parent: stack[len(stack)-1]}
			if classValue, ok := attrs["class"]; ok {
				node.classes = strings.Fields(classValue)
			}
			node.parent.children = append(node.parent.children, node)
			node.parent.segments = append(node.parent.segments, htmlSegment{child: node})

			if rawTextTags[name] {
				closing := "</" + name
				found := indexRawTextClose(input, pos, name)
				if found < 0 {
					return nil, fmt.Errorf("%w: unterminated raw text element", errIncompatible)
				}
				pos = found + len(closing)
				for pos < len(input) && isSpaceByte(input[pos]) {
					pos++
				}
				if pos >= len(input) || input[pos] != '>' {
					return nil, fmt.Errorf("%w: malformed raw text close", errIncompatible)
				}
				pos++
				continue
			}
			if voidTags[name] || selfClosing {
				continue
			}
			if len(stack) > MaxNestingDepth {
				return nil, fmt.Errorf("%w: document exceeds nesting depth bound", errIncompatible)
			}
			stack = append(stack, node)
		}
	}

	if len(stack) != 1 {
		return nil, fmt.Errorf("%w: unclosed html element", errIncompatible)
	}
	return root, nil
}

func indexRawTextClose(input string, start int, name string) int {
	for i := start; i+2+len(name) <= len(input); i++ {
		if input[i] != '<' || input[i+1] != '/' {
			continue
		}
		match := true
		for j := 0; j < len(name); j++ {
			if asciiLowerByte(input[i+2+j]) != name[j] {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

func asciiLowerByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func isTagNameByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '-' || b == ':' || b == '_'
}

func isSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f'
}
