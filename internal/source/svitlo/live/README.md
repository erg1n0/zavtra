# Offline Svitlo live transport

`internal/source/svitlo/live` is the default-off transport boundary for the
four `svitlo.ApprovedProfiles()` regional pages. It performs no registration,
storage, history writes, delivery, or operator activation. Nothing in this
package authorizes live collection, retention, redistribution, or alerting;
separate operator approval and a valid deployment grant are still required.

## Exported API

```go
type Resolver interface {
    LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type Dialer interface {
    DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

type Option func(*Client)

func WithResolver(resolver Resolver) Option
func WithDialer(dialer Dialer) Option
func WithRoundTripper(roundTripper http.RoundTripper) Option

func NewClient(profile svitlo.Profile, limits svitloauth.Limits, opts ...Option) (*Client, error)

type Result struct {
    Body       []byte
    FetchedAt  time.Time
    StatusCode int
    Bytes      int
}

func (c *Client) Fetch(ctx context.Context) (Result, error)
```

`NewClient` accepts only an exact copy of one of the four approved profiles and
narrowing-only `svitloauth.Limits` values within the validated ranges. The
injectable resolver, dialer, and round tripper are test seams; the default path
always uses the allowlisted transport. `Fetch` returns the exact response body
and bounded metadata only, never headers, URLs, or raw exception text.

## Endpoint and network allowlist

- The only permit is the profile's exact HTTPS `svitlo.day` origin, default port
  `443`, and exact path (`/oblast/mykolaivska`, `/oblast/dnipropetrovska`,
  `/oblast/odeska`) with no userinfo, query, fragment, alternate origin, port,
  or path.
- Environment proxy variables are ignored. Redirects are never followed; any
  non-200 status (including 3xx) is rejected without contacting a target.
- The approved hostname is resolved once through the injected resolver. Every
  returned address must be globally routable; loopback, RFC1918/ULA private,
  link-local, CGNAT, multicast, interface-local multicast, unspecified,
  documentation, benchmark, broadcast, IPv4-mapped/translated, and zoned
  addresses are rejected before dialing. A mix containing any rejected address
  fails closed. There is no internal retry.
- The dialer receives only the validated numeric `IP:443`; no second DNS
  lookup or re-resolution occurs, preventing DNS rebinding. TLS uses the
  approved hostname as SNI and verifies certificates against system roots (or
  the test-injected root pool); `InsecureSkipVerify` is never enabled.

## Response policy

- HTTP status must be `200`.
- `Content-Encoding` must be absent or a single `identity`. `Transfer-Encoding`
  may only be a single `chunked`; compressed or conflicting framing is rejected.
- `Content-Type` must be exactly one `text/html` with exactly one `charset`
  parameter whose value is `UTF-8` (case-insensitive). Missing, duplicate,
  malformed, other media types, other charsets, and extra parameters are
  rejected. The body bytes must be valid UTF-8.
- Response header section bytes (status line, every header line including
  CRLF, and the terminating CRLF) are capped by
  `min(limits.MaxResponseHeaderBytes, 32768)`; header fields are capped by
  `min(limits.MaxResponseHeaderFields, 64)`. Counts are enforced while reading,
  before body consumption.
- Body length is capped by `limits.BodyCapBytes` (validated at 0–2 MiB). A
  declared larger `Content-Length`, streaming overflow, or truncated
  `Content-Length`/chunked body fails closed with no partial body returned.
- All failures reject the whole response before parsing; no partial page is
  exposed.

## Timeout bounds

Every fetch has one overall context timeout of at most 10 seconds, narrowed by
`limits.TotalTimeoutMS`. Phase limits are also maxima from their validated
manifest values:

| Phase | Hard maximum | Narrowing field |
| --- | --- | --- |
| Dial (resolution + TCP connect) | 3 s | `DialTimeoutMS` |
| TLS handshake | 3 s | `TLSTimeoutMS` |
| Request/response headers | 4 s | `HeadersTimeoutMS` |
| Response body read | 5 s | `BodyTimeoutMS` |
| Whole fetch | 10 s | `TotalTimeoutMS` |

Each phase is also bounded by the remaining total timeout. Timeouts cancel the
request and fail once with no retry.

## Error mapping and disclosure safety

Errors are closed static values wrapping existing service categories and never
embed URLs, hostnames, headers, bodies, credentials, or underlying exception
text:

- transport, DNS, address, TLS, status, timeout, cancellation, and close
  failures wrap `apperr.ErrSourceUnavailable` as appropriate;
- cancellation additionally matches `context.Canceled` (and
  `errors.Is(err, context.Canceled)`), timeout matches
  `context.DeadlineExceeded`;
- response policy violations (media type, charset, encoding, header byte/field
  caps, body cap, malformed protocol, invalid UTF-8) wrap
  `apperr.ErrPayloadIncompatible`;
- response body close failures have a distinct static close-failed error that
  still wraps `apperr.ErrSourceUnavailable`.

The package performs no logging, metrics, or persistence and writes no response
bytes anywhere except the returned `Result.Body`.

## Durable request coordinator

`budget.go` and `coalescer.go` add a default-off request coordinator for
fallback polling and send-time delivery refresh. It performs no HTTP itself;
callers run their request function only after the coordinator has committed a
durable reservation and consumed it as started.

```go
type RequestMode uint8
const (
    ModeScheduled RequestMode = iota + 1 // honors/advances 30-minute regional cadence
    ModeRefresh                          // delivery refresh; never moves scheduled due
)

type Authorization struct {
    Generation int64
    Snapshot   svitloauth.Snapshot
}

type Request struct {
    Authorization Authorization
    Region        string // "mykolaiv", "dnipro" or "odesa"
    Window        string // logical coalescing window for this region
    Mode          RequestMode
}

type Lease struct {
    Reservation store.SvitloRequestReservation
    StartedAt   time.Time
}

type CoordinatorOption func(*Coordinator)
func WithCoordinatorClock(now func() time.Time) CoordinatorOption
func WithCoordinatorID(next func() string) CoordinatorOption
func NewCoordinator(db *sql.DB, opts ...CoordinatorOption) (*Coordinator, error)

func Do[T any](ctx context.Context, c *Coordinator, req Request, run func(context.Context, Lease) (T, error)) (T, error)
```

Errors preserve bounded categories with `errors.Is`: `store.ErrSvitloBudget`
for rolling-hour, minimum-interval, concurrency and cooldown refusals;
`store.ErrSvitloFence` for revoked/expired/changed grant generations;
`store.ErrSvitloScope` for unauthorized scopes; `ErrCadenceNotDue` for a
scheduled attempt before durable `NextDueAt`; `ErrRequestInvalid` for malformed
requests or reservation IDs; `errInvalidLimits`-equivalent rejection for looser,
negative or out-of-range manifest limits; and `context.Canceled` /
`context.DeadlineExceeded` for cancellation. No raw page, URL, manifest or
exception text is embedded.

### Budget and cadence rules

- The grant snapshot limits are revalidated at this boundary with the same
  fixed hard ceilings as transport: at most 12 regional and 36 global requests
  per rolling hour, 60–3600 s minimum per-region interval, 1 regional and 3
  global concurrency, 32 KiB/64 response header bounds, 2 MiB body cap, and
  10 s total split across dial/TLS/header/body phase maxima. A manifest may only
  narrow these values; looser, negative or out-of-range values fail closed
  before any reservation or callback.
- The durable `ReserveSvitloRequest` commits first; the reservation is marked
  `consumed` before `run` starts and remains counted against rolling budgets,
  cooldown and restart. Refusals never invoke `run` and never advance freshness
  or cadence.
- Scheduled requests (including an immediate first eligible request when no
  cadence row exists) check durable `NextDueAt`; starting one commits
  `NextDueAt = attempt + 30 min` and `LastAttemptAt`. Failures keep
  `LastSuccessAt` unchanged; only a successful callback advances
  `LastSuccessAt`. Delivery refreshes preserve `NextDueAt` and `LastAttemptAt`.
- Cancellation before start releases the unstarted reservation; cancellation or
  failure after start leaves it consumed and counts. An in-process concurrency
  guard is also enforced for active callbacks alongside the durable reservation.
- In-process singleflight is keyed by grant generation, grant digest, region and
  caller window. Scheduler and delivery callers with the same key share one
  reservation, request callback and committed outcome; Dnipro ДнЕМ/ЦЕК share one
  regional request while callers keep independent operator section handling.
  Waiters never issue their own request; canceling a waiter does not cancel the
  shared leader.
