# Source package

Internal schedule-source boundary and the declared regional registry. All data
is advisory: it is derived from published schedules, never from measured
household power.

## Source selection policy

`ENERGYMK_SCHEDULE_SOURCE` is required and accepts exactly one value,
`official-miyinvertor`; an unset, unknown, legacy single-source,
comma-separated, or partially configured value fails startup with a typed
configuration error naming the variable. There is no implicit default. The
value is a composite policy, not a source identity and not a user preference
list.

The policy declares one primary and at most one fallback per region and
capability:

- `mykolaiv` schedules — primary `official` (the JSON source below), fallback
  `miyinvertor` (`miyinvertor.com.ua`);
- `dnipro` schedules — `miyinvertor` only, with no fallback.

The fallback is consulted once in the same round only after the primary ends
in a confirmed unusable outcome. A usable primary is stored alone; the two
sources are never polled in parallel for current state, never combined for one
queue, and never merged. Cancellation is not a failure and never triggers the
fallback. When the selected source is unavailable, stale, unpublished,
suspended, invalid, or unmapped, the affected queue is reported as
unavailable/unknown. Ranok remains a historical adapter only: no Ranok client
is constructed, no Ranok request is issued, and there is **no fallback to
Ranok**. Official and miyinvertor snapshots keep their own source identities
and source-local history; neither is relabelled.

Ranok snapshots, intervals, observations, journal entries, watermarks, and
health rows are retained as read-only history. They are never rewritten,
relabelled, or mixed into miyinvertor resolution, and inactive-source rows are
not updated.

## Declared regions and operators

All 26 declared Ukrainian regions are listed in `DefaultRegions()`. Only
Миколаївщина (`mykolaiv`) and Дніпропетровщина (`dnipro`) are enabled for the
private trial. Disabled regions are not polled, report no stale/unknown/failed
state, and are enabled later by configuration without a code change.

Verified trial mappings (2026-11-17):

- `mykolaiv` — page `/grafik/mykolaiv`, operator `Миколаївобленерго`
  (`mykolaivoblenergo`), queue identifiers `1.1`–`6.2`.
- `dnipro` — page `/grafik/dnipro` → operator `ДнЕМ (ДТЕК)` (`dnem`);
  page `/grafik/dnipro-cek` → operator `ЦЕК` (`tsek`); each with queues
  `1.1`–`6.2`.

An enabled region must carry verified operator and queue mappings; startup
validation rejects an enabled region without them. An operator page carries no
operator identifier of its own, so the operator is fixed by the page URL. A
queue identifier outside the verified mapping is recorded as a `MappingGaps`
entry and resolves to unknown; it is never guessed. A region with more than one
operator (`RequiresOperator`) requires the user to choose an operator during
onboarding.

The two Dnipro operator pages are independent ingestion scopes. A failure or
invalid payload on one page leaves the other operator's snapshots and health
untouched; the round reports both outcomes and joins independent failures at the
round boundary rather than failing the region.

## Official JSON source (`offenergy`)

Source identity **`official`** (constant `SourceID`), region `mykolaiv`,
operator scope `mykolaivoblenergo` (Миколаївобленерго), payload version
**`official-json-v2`** (constant `PayloadVersion`). In the composite policy it
is the Mykolaiv primary. The base URL defaults to
`https://off.energy.mk.ua` and is configured only through
`ENERGYMK_OFFICIAL_BASE_URL`; there is no implicit source default elsewhere.

`official-json-v2` accepts the terminal half-hour in either spelling observed
in the payload (`24:00:00`, and `00:00:00` only on the `23:30:00` row). The
version distinguishes snapshots and source health produced by the current
parser from earlier `official-json-v1` records. Untouched historical `v1`
rows are not relabelled and no migration rewrites them. Snapshot identity
stays per source/region/operator/queue/date, so a later normal observation of
a current row replaces it under the same snapshot ID through the existing
save-and-replace persistence; immutable per-observation snapshot history is
not added.

### Undocumented endpoints

The client reads five unauthenticated JSON endpoints observed from the public
frontend. They are request-path evidence for this adapter, not a documented or
guaranteed API contract:

- `/api/outage-queue/by-type/3` — type-3 GPV queue catalogue (`PathGPVQueues`,
  required);
- `/api/schedule/time-series` — half-hour time-series rows (`PathTimeSeries`,
  required);
- `/api/v2/schedule/active` — published active schedule days (`PathActiveDays`,
  required);
- `/api/outage-queue/by-type/1` — GAV catalogue (`PathGAVQueues`);
- `/api/outage-queue/by-type/2` — SGAV catalogue (`PathSGAVQueues`).

The endpoints carry no documented semantics, schema, publication time, or SLA.
Observed frontend behavior — for example that the frontend applies
`item-sure-off`/`item-active` to catalogue rows with strict `enabled === 1`,
keys the GAV/SGAV panels by `name`, or renders type-3 through a particular
legend — is evidence of what was observed, **not an API guarantee** and not a
published mapping. Only the structure explicitly validated below becomes
schedule state; anything else fails closed. The client issues bounded parallel
GETs with a 15-second per-request timeout and a 4 MiB body cap, sends no
credentials, and treats a missing required endpoint, non-200 response, read
failure, or oversized body as a source failure.

### Normalization rules

- GPV queues are resolved by exact `name` from the type-3 endpoint restricted
  to `type_id=3`; array position and numeric `id` are not identities. The
  required queues are `1.1`–`6.2`. A missing or duplicated required queue, a
  duplicate row, or an unverified type rejects the payload as
  `ErrPayloadIncompatible`. An extra identifier is recorded as a mapping gap
  and resolves to `unknown`.
- Numeric `id` values are payload-local join keys for one fetch only. Active
  rows join `/api/v2/schedule/active` to `/api/schedule/time-series` by
  `time_series_id` and to the type-3 catalogue by `outage_queue_id`. An
  unresolvable join rejects the payload.
- `from` and `to` are parsed as UTC instants and converted to `Europe/Kyiv`.
  The labelled day is the local calendar date of converted `from`, never the
  UTC literal date. The recorded `2026-11-29T22:00:00Z` therefore labels
  November 30. The day must begin at the actual Kyiv midnight, and day length
  comes from real local midnights, including 23-hour spring-forward and
  25-hour fall-back days. A wrong local midnight rejects the payload.
- Windows are half-hour rows within the labelled local day. A terminal end
  maps to the next local midnight and is accepted in two spellings: `24:00:00`
  on any half-hour row, or `00:00:00` only when the same row starts at exactly
  `23:30:00`. An end of `00:00:00` on any other start is an ordinary clock
  value and fails the advance rule; `24:00:00` as a start, `24:30:00` as an
  end, nonzero seconds, non-half-hour bounds, malformed clocks, and reversed
  or non-advancing windows all reject the payload. `00:00:00` remains a valid
  start.
- Only frontend-validated markers are classified: `OFF` is a definite planned
  outage, `PROBABLY_OFF` is a possible outage, and `SURE_OFF` is a definite
  outage for that single `(outage_queue_id,time_series_id)` cell only. Unknown
  markers, conflicting duplicate cells, malformed times, and duplicate or
  reversed days reject the payload.
- An empty published queue/day resolves to `unknown`; it is never
  `no_scheduled_outages`, never an all-clear, and never a definite or possible
  interval.

### No publication-time or no-outage inference

`created_at`, `updated_at`, `from`, page fetch time, HTTP cache headers, and
`Last-Modified` are not publication times: no relation to a queue/day revision
has been demonstrated. Provenance is the concrete source `official`, the
selected role, `PayloadVersion`, a canonical digest over the normalized
queue/day content, `FetchedAt`, and the operator-scoped `FirstObservedAt`;
`HasPublishedAt` stays false. Empty or missing days stay `unknown`; the API has
no established explicit no-outage marker, and no all-clear is inferred from
absence, zero flags, or an empty response. No upstream SLA is assumed: clear
or fresh evidence is valid only for the fetched payload within the configured
local bounds, never until the next poll.

### GAV and SGAV catalogues

GAV (type 1) and SGAV (type 2) are validated as **separate observations**, not
schedule data. For each catalogue:

- every row must have `type_id` equal to its catalogue (`1` or `2`), a
  non-empty `name`, a positive numeric `id`, and a unique `name`;
- `enabled` must be the exact JSON number `1` (active) or `0` (inactive); a
  quoted, fractional, null, absent, or any other value makes that catalogue
  invalid and its evidence `unknown`;
- `name` is the payload-local row label; numeric `id` is not an identity;
- the evidence digest covers catalogue type, `name`, and the exact enabled
  value, excluding numeric ids and ordering.

The catalogues do not map to GPV queues by name, number, or position, and are
never emitted as GPV intervals or suspensions. One validated `enabled:1` row
in a fresh, valid catalogue is regional emergency evidence only: it supports a
conservative Mykolaiv warning and never names a GPV subqueue, claims the GPV
schedule is suspended, claims measured power loss, or presents an all-clear.
`SURE_OFF` remains a single schedule-cell value and is never emergency
evidence. `enabled:0` means no active row was observed in that catalogue at
that fetch; **clear** requires both catalogues to be fresh, valid, and entirely
exact `0`, and even then closes an episode only — it is never a GPV all-clear
or a restoration claim. Missing, stale, malformed, duplicate, or unclassified
evidence is `unknown` and fails closed: a previously active emergency stays
active until a later verified clear, and fallback data never clears it. Clear
alone does not restore colors or alerts; the selected GPV source must also be
fresh, usable, and re-baselined.

### Freshness

Schedule snapshots and catalogue observations use source-local bounds only:
fetch recency (`DefaultFetchRecency`, 15 minutes) and operator-scoped
first-observation age (`DefaultMaxObservationAge`, 24 hours), with no upstream
SLA. A successful unchanged refetch does not refresh the first-observation
age, so an unchanged digest becomes unusable past the age bound even when the
latest fetch is recent. Catalogue evidence is keyed by source, operator,
catalogue, and digest and uses the same bounds. Invalid evidence is always
stale/unusable. A failed round keeps prior good snapshots stale; it never
clears them.

### Fixtures

Parsing, normalization, catalogue, freshness, and client tests use local
fixtures under `internal/source/offenergy/testdata/`:

- `queues-type3.json`, `time-series.json`, `time-series-terminal-midnight.json`,
  `active-nov30.json` — GPV schedule structures; the two time-series fixtures
  cover the `24:00:00` and start-guarded `23:30:00`–`00:00:00` terminal
  spellings respectively;
- `active-spring-forward.json`, `active-fall-back.json` — Kyiv DST day
  boundaries;
- `gav-clear.json`, `gav-active.json`, `gav-wrong-type.json`,
  `gav-invalid-enabled.json` — GAV valid-clear, valid-active, wrong `type_id`,
  and unclassified `enabled` shapes;
- `sgav-clear.json`, `sgav-active.json` — the corresponding SGAV shapes.

These are synthetic or sanitized equivalents derived from the design evidence,
not verbatim provider captures. Public access to the site does not grant usage
or redistribution rights for provider payloads; committing further captured
data requires operator confirmation of source-use rights. The fixtures describe
the observed structure at capture time, not a guaranteed stable API contract.
Changing the supported structure or semantics requires updating
`PayloadVersion`, the parser, this README, and the fixtures together.

## Supported miyinvertor structure

Supported structure version: **`miyinvertor-html-v4`** (constant
`PayloadStructureVersion`).

The parser targets the observed public HTML pages under `/grafik/<page>`. Each
region/operator page is fetched as HTML; there is no API input, authentication,
or documented data contract. Observed elements are:

- the page `<title>`, used only to identify the operator page and reject an
  unrecognized page;
- per-queue `<li class="qc">` blocks carrying the external queue identifier in
  `data-q`;
- per-queue `<div class="day">` blocks with a `<div class="day-h"><b>…</b>`
  heading;
- `<p class="times">` windows for a published day, with definite outage
  windows under `Без світла:` and possible windows under `можливо` (rendered
  with `<em>`);
- `<p class="wait">Графік ще не опублікований</p>` for a not-yet-published
  day;
- a page-level `Оновлено …` value retained only as bounded diagnostics;
- a visible `<div class="note bad">` advisory block whose text carries one of
  the approved advisory statements (see "ДнЕМ advisory blocks"); the observed
  block is compound and also contains `Аварійні відключення`;
- a visible `<div class="note wait">` emergency-cancellation notice carrying
  the whole sentence `Аварійні відключення скасовано о HH:MM` with a valid
  24-hour clock;
- the recognized suspension statement
  `Графік погодинних відключень зараз не діє`.

Times are half-hour `HH:MM` values. A terminal `24:00` is preserved as 1440
minutes and maps to the next day's midnight. A window must advance within its
day: `00:00`–`24:00` is valid, `12:00`–`12:00` and `22:00`–`02:00` are not.

The page-level `Оновлено` value is a page/render timestamp whose relationship
to an individual queue/day revision is not established. It never becomes a
publication time; see "Provenance and freshness".

### Identity, hidden content, and the queue catalogue

ДнЕМ identity requires the complete document, the page `<title>`, and the
visible heading to identify ДнЕМ together; a title-less fragment, or matching
wording inside a comment, script, or hidden element, is not identity and fails
closed. Parsed `hidden`, `aria-hidden="true"`, style `display:none` or
`visibility:hidden`, and a `hidden` class (including on an ancestor) make the
element and its descendants supply no identity, queue, warning, or
cancellation evidence.

The dynamic catalogue contains only the exact visible published `data-q`
identifiers: unique, nonempty, at most 256 entries and 32 bytes per identifier,
and matching `digits.digits`. Identifiers are never positionally remapped to
fill a gap. A malformed, duplicate, unsupported, or out-of-bounds visible
identifier rejects the complete publication as `ErrPayloadIncompatible`; no
partial catalogue is made current and no hidden identifier enters it.

Unsupported or changed shapes fail as `ErrPayloadIncompatible`; no partial
schedule is emitted, previous data stays stale, and source health records the
compatibility failure. Changing the supported structure requires updating
`PayloadStructureVersion`, the parser, this README, and the fixtures in
`internal/source/miyinvertor/testdata` together.

## Validation and failure precedence

Outcomes are applied in this order so "unknown day", "mapping gap", and
"reject the operator payload" do not conflict:

1. **Operator-payload rejection** (`ErrPayloadIncompatible`): a required
   verified queue (`1.1`–`6.2`) is missing or duplicated; a queue/day is
   malformed; a present day block has an absent or unrecognized marker; a
   window is reversed, non-half-hour, or outside its anchored day; required
   queue data is duplicated; the page structure changes; or emergency/no-outage
   wording is present in a form that cannot be classified. A rejected operator
   payload stores no snapshot for that operator; the last good data stays stale
   and the rejection is recorded in health. Mapping gaps observed on the same
   rejected page are still recorded.
2. **Mapping gap** (`ErrUnmappedQueue`): an operator or queue identifier outside
   the verified mapping that does not displace a required identifier. The gap is
   recorded in health and the affected identifier resolves to unknown; other
   scopes are unaffected.
3. **Absent day block**: a day block that is entirely absent yields `unknown`
   for that scope and is not a rejection. This differs from a present block
   whose marker is absent or unrecognized, which rejects the payload under
   item 1.

Rejections carry the observed mapping gaps even though no snapshot is written.
A suspended page is accepted as a whole-operator unusable result, not rejected
(see "Emergency suspension").

## Date anchoring rules

The fetch instant in the `Europe/Kyiv` location is the only date anchor. The
page-level timestamp is not an anchor.

- `Сьогодні` resolves to the anchor date; `Завтра` resolves to the anchor date
  plus one day. `Вчора` and other relative labels are rejected as unsupported.
- A yearless `day month` heading resolves to the unique year among
  anchor year − 1, anchor year, and anchor year + 1 whose candidate date lies
  between one day before and one day after the anchor date. If no candidate
  qualifies, the payload is rejected rather than guessed.
- When a block carries both a relative and a dated heading, they must denote
  the same date; any disagreement rejects the payload. A stale `Сьогодні` block
  fetched after midnight therefore fails instead of being silently re-dated.
- A dated block whose only qualifying year lies outside the tolerance window
  is rejected. The date rule never overrides a conflicting relative label.
- An undated `Завтра` unpublished block derives its date from the anchor and is
  stored as `unpublished` with no intervals.

## States, no all-clear, and deferred no-outage support

Recognized outcomes are:

- `scheduled` — a published day with at least one definite or possible window;
- `unpublished` — the source's explicit `Графік ще не опублікований` marker;
- `unknown` — a present block without windows, an absent day block, or a
  suspended/unusable scope.

The `no_scheduled_outages` state is **deferred by explicit user approval
(2026-11-23, D13)** and is never produced by this change. No all-clear is
presented or alerted from any no-outage-like marker. Absence of windows, an
empty block, an unpublished marker, a missing day, or a marker whose meaning is
not established resolves to `unknown`/`unpublished`. Wording that might be an
explicit no-outage statement but lacks established meaning is treated as
unclassifiable and rejects the operator payload (fail closed).

Supporting a genuinely published no-outage day requires later evidence-backed
work in a separate change: a committed, reproducible, target-compatible fixture
plus the publisher's own wording or documentation establishing the published
all-clear meaning and distinguishing it from "not yet published". The observed
Донецька область combined no-outage-flag-plus-`awaited` page is outside the
enabled scopes and remains `unpublished`; it is not evidence of a published
all-clear. This deferral must not be silently reversed.

## Emergency suspension

### ДнЕМ advisory blocks

The ДнЕМ page publishes advisory text in visible `<div class="note bad">`
blocks. A note block is recognized only when its visible text carries one of
these statements as a whole sentence:

- `Графік погодинних відключень може не діяти`;
- `Графік погодинних відключень зараз не діє`;
- `Графік погодинних відключень зараз може не діяти`.

The observed block is compound: it also contains `Аварійні відключення`. A
recognized note block sets the operator scope's applicability unknown — the
same `schedule_may_not_apply` signal as an approved `<p>` statement — so
published windows are retained but never presented as certain. Only the
recognized block is removed before the residual emergency scan, so
`Аварійні відключення` is accepted inside it and nowhere else. A note block
without an approved whole sentence, and any negated or embedded occurrence
(for example `Неправда, що …`), rejects the payload as
`ErrPayloadIncompatible`. All three statements are also recognized as a whole
`<p>` paragraph; sentence text split across block elements is never joined
into a match. Hidden note blocks are ignored.

The same page may instead publish an affirmative emergency cancellation in a
visible `<div class="note wait">` block. The notice is recognized only when its
visible text carries the whole sentence `Аварійні відключення скасовано о
HH:MM` with a valid 24-hour clock (`00:00`–`23:59`; unlike a schedule window,
any minute is allowed). A recognized notice sets `EmergencyCancelled` and only
that block is removed before the residual emergency scan. Cancellation is not
an applicability warning: it does not set `ApplicabilityUnknown`, does not
suspend the operator scope, and adds no `unavailable_reason`, so the published
intervals normalize normally. The payload is rejected as
`ErrPayloadIncompatible` when the cancellation is negated, embedded, or
malformed; the clock is out of range or malformed; the notice is hidden; the
block carries another unrecognized emergency sentence; the page carries
cancellation sentences with different times; or the cancellation appears
together with a recognized `note bad` applicability warning or a suspension
statement.

A recognized suspension statement (`Графік погодинних відключень зараз не
діє`) suspends the **whole affected operator scope** for that fetch:

- every queue-day snapshot of that operator is written as `unknown` with no
  intervals and an `unavailable_reason` of `suspended`;
- listed windows are not stored as definite or possible intervals and are not
  used as advisory metadata; no queue subset is inferred;
- resolver and delivery see unavailable data, so no outage, change,
  cancellation, restoration, tomorrow, digest, or all-clear content is
  produced, and last-good windows are not presented as current;
- the suspension reason and timestamp are recorded in per-operator health.

Unrecognized emergency wording is a structural change: the payload is rejected
as `ErrPayloadIncompatible` rather than falling through to the listed windows.
When the suspension statement disappears, the first usable publication
re-baselines the affected scopes so no change or cancellation is derived from
the suspended period; intervals that elapsed during suspension are not replayed.

## Provenance and freshness

Every stored snapshot records:

- source `miyinvertor`, region, operator, queue, and date label;
- the payload structure version;
- a canonical content digest;
- `FetchedAt` — the local fetch instant;
- `FirstObservedAt` — the operator-scoped first observation of that digest;
- no `PublishedAt`: the page timestamp is never substituted, so
  `HasPublishedAt` stays false and no publication footer is shown.

A repeated fetch of an unchanged digest keeps its original `FirstObservedAt`.
Usability is bounded by the configured fetch recency (`ENERGYMK_FETCH_RECENCY`)
and by the operator-scoped first-observation age (`ENERGYMK_MAX_PUBLICATION_AGE`).
An unchanged digest refetched past the age threshold becomes unavailable even
though the latest fetch is recent. A missing, unparseable, or implausibly
future page timestamp is diagnostic only and does not by itself make valid
schedule data unusable.

## Source-local watermarks and baselines

Batch watermarks are keyed by
`(profile, source, region, operator, queue, date_label)`; the source is part of
the key, so a Ranok watermark never gates the miyinvertor stream. Ranok rows are
preserved unchanged.

- Every baseline-creating trigger inspects the newest (highest-sequence)
  active-source journal entry for the scope. It seeds a baseline only when that
  newest entry is usable (`scheduled`, fresh, not suspended). If the newest
  entry is unusable, no baseline is inserted even when an older usable entry
  exists; the code never scans back for an older usable entry.
- The first usable accepted active-source publication seeds its baseline in the
  same transaction as the snapshot and journal write. No earlier or
  previous-source revision is copied or diffed.
- Profile activation and reactivation apply the same newest-entry rule. A
  profile activated while the newest entry is unusable remains baseline-free.
- A recognized suspension deletes the affected scope's watermark and closes
  open batches with a `suspended` reason. The first usable publication after
  recovery seeds a new baseline; the rebaseline is idempotent and restart-safe.
- At cutover, previous-source open batches are closed; they are never merged,
  resumed, or replaced by a cross-source digest.

## Health and operator visibility

`source_health` is keyed by `(source, region, operator)`. It records last
success, consecutive failures, error class, payload/structure version, mapping
gaps, stale and incompatible state, incompatible count, declared/enabled flags,
and an explicit `unavailable_reason` (for example `suspended`). The two Dnipro
operators are recorded independently: one operator's failure does not downgrade
the other's health, and previous-source rows remain visible as history.

The admin console (`/admin/sources`) shows the durably activated active source,
per-region coverage, and one row per source/region/operator with state, last
success, failures, error class, incompatible count, unavailable reason, and
mapping gaps. A suspended operator is shown as `призупинено` with reason
`suspended` rather than appearing healthy.

## Fetch client

`miyinvertor.Client` fetches the operator pages for a region with a 30-second
per-request timeout, at most one transient retry for transport failures and 5xx
responses, and no retry for 4xx responses or incompatible payloads. Caller
cancellation is never retried. A success reports the observed `Cache-Control`
`s-maxage` value when present. A request may only be issued by the shared
polling round; user commands read stored snapshots.

## Fixture provenance

`internal/source/miyinvertor/testdata/` contains committed HTML pages
(`mykolaiv.html`, `dnipro-cek.html`, `suspended.html`) used by parser and
normalization tests. They represent the observed public structure at capture
time, not a guaranteed stable source contract and not verbatim production
records. The application defaults to `https://miyinvertor.com.ua`; deployment
configuration may override the host with `ENERGYMK_MIYINVERTOR_BASE_URL`. No
authenticated API is used.

## Historical Ranok data

The Ranok plugin and its supported Next.js Flight structure are retained in the
codebase only so historical rows can be understood and tested; the active
pipeline does not construct a Ranok client and never fetches Ranok. Shared
freshness thresholds are still implemented in the `ranok` package for
compatibility with existing storage, but that does not enable Ranok ingestion.
Any future source change requires a separate OpenSpec change and its own
contract, provenance, and health review.

### Retained Ranok structure (historical, read-only)

The `ranok` package still parses and normalizes the Ranok plugin's embedded
Next.js Flight payload so retained history can be interpreted and tested.
Supported structure version: **`ranok-nextjs-flight-v2`** (the `source`
package's `PayloadStructureVersion`). This adapter is never active; it exists
only for historical rows and regression fixtures.

Observed elements of that structure:

- Flight calls emitted as `self.__next_f.push(...)` carrying the page data;
- per-queue slots with an optional `maybe` flag: absent or `false` is a
  definite slot, `true` is a possible slot, and any other value is rejected
  rather than guessed;
- a `Cache-Control` `s-maxage=300` cadence on the source response;
- per-queue day statuses `ScheduleApplies`, `NoOutages`, and
  `WaitingForSchedule`, which map to `scheduled`, `no_scheduled_outages`, and
  `unpublished` respectively;
- verified queue identifiers `1.1`–`6.2`.

Unrecognized shapes or statuses fail as `ErrPayloadIncompatible`. Changing the
retained Ranok adapter would require updating this README, the parser, and the
`ranok` fixtures together, exactly as for the active source.
