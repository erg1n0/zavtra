# Offline Svitlo regional parser

`internal/source/svitlo` is an isolated, fixture-only parser for Svitlo regional
schedule pages. It is deliberately not registered as a live source and contains
no HTTP client, transport, storage, health, registry, delivery, telemetry, or
UI integration. `Parse` and `ParsePage` are pure functions over bounded bytes;
they perform no I/O and have no process-wide state.

## Live use is gated

The parser does not authorize live collection, storage, redistribution,
attribution, reporting, or alerting from Svitlo. A separate approved change must
first resolve automated-access permission, retention, redistribution,
operator attribution, freshness, and request limits under the operator's terms
(see `https://svitlo.day/legal/terms`). Occasional backup use is not treated as
permission for bulk collection.

## Evidence limitations of captures

No current capture proves schedule dates. The supplied Mykolaiv, Odesa, and
Dnipro captures expose only relative `сьогодні`/`завтра` labels, while metadata
timestamps are not date evidence. None of the sanitized captures is positive
date or live evidence; they are date-admission/rejection controls only. Positive
date admission is tested exclusively with genuinely synthetic dated fixtures.

`testdata/captures/` contains sanitized real-shaped fixtures reduced from the
supplied captures to approved structural markers only, with no free text,
address, local-works content, scripts, templates, or personal data. The
fixture-review test rejects any fixture containing such content. Raw captures
remain outside build, test, and backup artifacts (ignored `source/svitlo.day`
and `temp/source/svitlo.day` trees) and are not copied into this package.

## Existing synthetic grammar

The original `Parse` API remains for synthetic fixtures. It accepts explicit
bindings and caller-supplied capture anchors; it is not a live page contract.
Its result days carry a concrete Kyiv `DateLabel`, an explicit `Coverage`
partition (`on` clearance, `unknown`, `possible`, `definite`), and a `State`
that is `unknown` for clearance-only or unknown-only days. Those days never
become all-clear.

## Approved page contract

`ApprovedProfiles()` exposes exactly four versioned profiles:
`mykolaiv` (12 queues), `dnipro-dnem` (18 queues, `(ДТЕК)` suffix),
`dnipro-cek` (12 queues, `(ЦЕК)` suffix), and `odesa` (12 queues). Each
`Profile` carries a deterministic 64-hex `Digest`, fixed region/operator
identity, endpoint, and exact external-to-durable queue bindings.

`ParsePage(body, PageOptions{Profile, Observation})` accepts only an approved
profile and a trusted observation interval, never a caller-supplied capture
date. It reads real-shaped anchors (`h1`, `article.card`, `h3` queue identity,
`day__lab`/`p.times`, `bar__cell--*`) and requires every day to prove a concrete
visible Europe/Kyiv date matching the current or next Kyiv day within the
interval. Relative labels must agree with a visible concrete date and the
observation clock. `24:00` is only a terminal boundary; nonexistent or ambiguous
Kyiv DST wall times fail. Contradictory, missing, or out-of-window dates reject
the scope. Present malformed/incomplete day blocks reject; an absent day block
is whole-day `unknown`. Unmapped extra cards are gaps; missing mapped queues are
recorded as explicitly unavailable. Duplicate mapped cards, hidden mapped
structure, wrong region/operator anchors, and synthetic-only markers reject.

## Shared bounds and coverage

Both APIs reject bodies over 2 MiB, invalid UTF-8, NUL bytes, and malformed
markup. DOM traversal is bounded by fixed total caps of 50,000 nodes, 200,000
attributes, and 128 nesting depth, plus existing card/day/cell/queue bounds.
Over-bound input fails as `apperr.ErrPayloadIncompatible` without raw document
content in diagnostics.

All failures wrap `apperr.ErrPayloadIncompatible` without raw document content
in error text or results. Unknown remains explicit; no green/all-clear or
emergency conclusion is inferred from clearance or unknown atoms.
