package svitlo

import (
	"runtime"
	"strings"
	"testing"
)

func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A quadratic parser allocates thousands of times the input size. The bound is
// intentionally generous to avoid depending on exact struct sizes or runtime
// overhead while still catching repeated whole-input rescans or text recopying.
func assertLinearAllocation(t *testing.T, body []byte, allocated uint64) {
	t.Helper()
	limit := uint64(len(body)) * 512
	if allocated > limit {
		t.Fatalf("parser allocated %d bytes for %d-byte input; limit %d", allocated, len(body), limit)
	}
}

func TestParseHTMLDocumentFragmentedTextAccumulationIsLinear(t *testing.T) {
	const fragments = 40_000
	body := []byte(strings.Repeat("a<br>", fragments))

	var root *htmlNode
	var err error
	allocated := allocatedBytes(func() {
		root, err = parseHTMLDocument(body)
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got, want := root.textContent(), strings.Repeat("a", fragments); got != want {
		t.Fatalf("text length = %d, want %d", len(got), len(want))
	}
	if len(root.children) != fragments {
		t.Fatalf("children = %d, want %d", len(root.children), fragments)
	}
	if root.children[0].tag != "br" || root.children[fragments-1].tag != "br" {
		t.Fatalf("unexpected fragment child tags: %q/%q", root.children[0].tag, root.children[fragments-1].tag)
	}
	assertLinearAllocation(t, body, allocated)
}

func TestParseHTMLDocumentRawTextCloseSearchIsLinear(t *testing.T) {
	const scripts = 20_000
	const uppercaseLength = 200_000
	body := []byte(strings.Repeat("<SCRIPT></sCrIpT>", scripts) + strings.Repeat("A", uppercaseLength))
	if len(body) > MaxBodyBytes {
		t.Fatalf("synthetic body %d exceeds input bound %d", len(body), MaxBodyBytes)
	}

	var root *htmlNode
	var err error
	allocated := allocatedBytes(func() {
		root, err = parseHTMLDocument(body)
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(root.children) != scripts {
		t.Fatalf("children = %d, want %d", len(root.children), scripts)
	}
	if root.children[0].tag != "script" || root.children[scripts-1].tag != "script" {
		t.Fatalf("unexpected raw element tags: %q/%q", root.children[0].tag, root.children[scripts-1].tag)
	}
	if got, want := root.textContent(), strings.Repeat("A", uppercaseLength); got != want {
		t.Fatalf("text length = %d, want %d", len(got), len(want))
	}
	assertLinearAllocation(t, body, allocated)
}

func TestParseHTMLDocumentRawTextCloseErrors(t *testing.T) {
	if _, err := parseHTMLDocument([]byte("<ScRiPt>x</sCrIpT>")); err != nil {
		t.Fatalf("mixed-case raw text close rejected: %v", err)
	}
	if _, err := parseHTMLDocument([]byte("<script>x</script foo>")); err == nil {
		t.Fatal("malformed raw text close accepted")
	}
	if _, err := parseHTMLDocument([]byte("<script>x</SCRIPT")); err == nil {
		t.Fatal("unterminated raw text accepted")
	}
}
