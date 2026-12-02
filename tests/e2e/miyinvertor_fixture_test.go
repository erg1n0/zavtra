package e2e_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"testing"

	"energy-mk/internal/testutil"
)

// miyHost is the offline miyinvertor origin. The pipeline reads it from
// ENERGYMK_MIYINVERTOR_BASE_URL; no test reaches the network.
const miyHost = "miyinvertor.test"

// miyWindow is one outage window in minutes from local midnight.
type miyWindow struct {
	Start int
	End   int
}

// miyDay models exactly the day states the miyinvertor parser can express:
// an absent block, the explicit unpublished marker, a block with no windows
// (unknown), and a published block with definite and possible windows.
type miyDay struct {
	Absent      bool
	Unpublished bool
	Definite    []miyWindow
	Possible    []miyWindow
}

// miyQueueDays carries the two day blocks of one queue.
type miyQueueDays struct {
	Today    *miyDay
	Tomorrow *miyDay
}

// miyTransport serves offline miyinvertor pages and delegates Bot API calls to
// the shared fake Telegram transport. Any other host, including ranok.test, is
// rejected and counted so a scenario can assert no previous-source request.
type miyTransport struct {
	*testutil.Transport

	mu      sync.Mutex
	pages   map[string][]byte
	ranok   int
	hosts   map[string]int
	misses  []string
}

func newMiyTransport() *miyTransport {
	return &miyTransport{
		Transport: testutil.NewTransport(),
		pages:     make(map[string][]byte),
		hosts:     make(map[string]int),
	}
}

// SetPage installs one operator page (mykolaiv, dnipro, dnipro-cek).
func (t *miyTransport) SetPage(page string, body []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pages[page] = body
}
// RemovePage drops one installed operator page so the next poll of that
// operator fails while the other regions keep serving their fixtures.
func (t *miyTransport) RemovePage(page string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.pages, page)
}

// RanokRequests reports how many requests targeted the retired Ranok host.
func (t *miyTransport) RanokRequests() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ranok
}

// Hosts reports how many requests targeted each HTTP host.
func (t *miyTransport) Hosts() map[string]int {
	t.mu.Lock()
	defer t.mu.Unlock()
	hosts := make(map[string]int, len(t.hosts))
	for host, count := range t.hosts {
		hosts[host] = count
	}
	return hosts
}

// MissingPages reports requested miyinvertor pages with no fixture.
func (t *miyTransport) MissingPages() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.misses...)
}

// RoundTrip implements http.RoundTripper.
func (t *miyTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.hosts[request.URL.Host]++
	t.mu.Unlock()

	switch request.URL.Host {
	case miyHost:
		page := path.Base(request.URL.Path)
		t.mu.Lock()
		body, ok := t.pages[page]
		if !ok {
			t.misses = append(t.misses, page)
		}
		t.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("fake miyinvertor: no fixture for page %q", page)
		}
		return textResponse(request, body), nil
	case "ranok.test":
		t.mu.Lock()
		t.ranok++
		t.mu.Unlock()
		return nil, fmt.Errorf("fake miyinvertor: previous source requested at %s", request.URL)
	default:
		return t.Transport.RoundTrip(request)
	}
}

func textResponse(request *http.Request, body []byte) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {"text/html; charset=utf-8"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    request,
	}
}

// miyPage renders one complete operator page. Every trial queue is emitted
// because the parser rejects a page missing a declared queue; unspecified
// queues are explicit unpublished markers.
func miyPage(t *testing.T, page string, queues map[string]miyQueueDays) []byte {
	t.Helper()
	title, ok := map[string]string{
		"mykolaiv":   "Графік відключень світла Миколаївська область · Мій інвертор",
		"dnipro":     "Графік відключень світла Дніпропетровська область · Мій інвертор",
		"dnipro-cek": "Графік відключень світла Дніпропетровська область (ЦЕК) · Мій інвертор",
	}[page]
	if !ok {
		t.Fatalf("unknown miyinvertor fixture page %q", page)
	}

	var builder strings.Builder
	builder.WriteString("<html><head><title>")
	builder.WriteString(title)
	builder.WriteString("</title></head><body>")
	builder.WriteString(`<ul class="queues" id="queues">`)
	for _, external := range testutil.TrialQueues() {
		builder.WriteString(fmt.Sprintf(`<li class="qc" data-q="%s">`, external))
		days, specified := queues[external]
		if !specified {
			days = miyQueueDays{Today: &miyDay{Unpublished: true}, Tomorrow: &miyDay{Unpublished: true}}
		}
		writeMiyDay(&builder, "Сьогодні", days.Today)
		writeMiyDay(&builder, "Завтра", days.Tomorrow)
		builder.WriteString("</li>")
	}
	builder.WriteString("</ul></body></html>")
	return []byte(builder.String())
}

func writeMiyDay(builder *strings.Builder, heading string, day *miyDay) {
	if day == nil || day.Absent {
		return
	}
	builder.WriteString(`<div class="day"><div class="day-h"><b>`)
	builder.WriteString(heading)
	builder.WriteString("</b><span></span></div>")
	switch {
	case day.Unpublished:
		builder.WriteString(`<p class="wait">Графік ще не опублікований</p>`)
	case len(day.Definite) == 0 && len(day.Possible) == 0:
		builder.WriteString(`<p class="times"></p>`)
	default:
		builder.WriteString(`<p class="times">`)
		if len(day.Definite) > 0 {
			builder.WriteString("Без світла: ")
			writeMiyWindows(builder, day.Definite)
		}
		if len(day.Possible) > 0 {
			builder.WriteString("<em>можливо ")
			writeMiyWindows(builder, day.Possible)
			builder.WriteString("</em>")
		}
		builder.WriteString("</p>")
	}
	builder.WriteString("</div>")
}

func writeMiyWindows(builder *strings.Builder, windows []miyWindow) {
	for index, window := range windows {
		if index > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString(fmt.Sprintf("%02d:%02d–%02d:%02d",
			window.Start/60, window.Start%60, window.End/60, window.End%60))
	}
}
