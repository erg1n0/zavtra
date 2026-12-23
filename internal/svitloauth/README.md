# Svitlo fallback approval manifest

`internal/svitloauth` loads and validates the deployment-local approval
manifest that is the only production authority for the reserved, default-off
Svitlo fallback. A well-formed file is not permission by itself: live use also
requires the operator's separate review of automated-access permission,
request/retention limits, unattributed Telegram use, real date and identity
evidence, and the provider terms referenced by `terms_ref`. No test fixture or
manifest in this repository grants live permission.

## Configuration and default state

- `ENERGYMK_SVITLO_FALLBACK_MANIFEST` is optional and defaults to empty.
- Empty or whitespace means Svitlo fallback is off and `Load`/`Provider`
  return a disabled result with no error.
- A configured path is only a pointer. It must pass all file-trust and manifest
  validation; no administrator UI or policy edit can enable, extend, edit or
  reorder fallback.
- At startup an invalid configured file fails with a safe typed validation
  error. At runtime a missing, changed, expired or invalid file fails closed
  as revocation; unaffected higher-priority processing continues.

## Installation and file trust

Place the file at an operator-chosen path inside the private deployment area,
readable by the service identity but not writable by it. The loader:

1. opens the configured path once with `O_NOFOLLOW` and `O_NONBLOCK`;
2. requires a regular, singly linked file;
3. checks the opened descriptor with `fstat` for root or deployment-operator
   ownership, no setuid/setgid/sticky bits, no group/other write bits, and no
   write permission for the service identity;
4. reads at most 64 KiB from that same descriptor; and
5. compares device, inode, owner, group, mode, size, link count and timestamps
   before and after the read, rejecting any identity change.

Symlinks, non-regular files (directories, FIFOs), wrong owner/mode, unreadable
paths, oversized input and concurrent identity changes are rejected. Errors
never include manifest content, the configured path, URLs or raw decoder text.

## Manifest contract

The file is strict JSON. Unknown fields, duplicate keys, trailing data,
missing required fields, non-integer numbers and non-finite/out-of-range
limits are rejected. The top-level version is `1`.

Required top-level fields:

- `version`: `1`
- `grant_id`: trimmed bounded identifier (1-128 bytes)
- `issuer`: trimmed bounded identifier (1-256 bytes)
- `issued_at`, `not_before`, `expires_at`: RFC 3339 timestamps; validity must be
  finite, `issued_at <= not_before < expires_at`, and lifetime at most 90 days
- `scopes`: one or more exact eligible scopes, at most one each
- `evidence_digests`: one or more unique 64-character lowercase hex digests
- `terms_ref`: trimmed bounded terms reference (1-256 bytes)
- `limits`: all limit fields below, required
- `attestations`: all five attestation fields below, each `true`

Each scope has `id`, `profile_id`, `profile_digest` and `queue_bindings`.
Only these scopes are eligible, each bound to the compile-time approved
profile from `internal/source/svitlo.ApprovedProfiles()`:

| Scope | Region | Operator |
| --- | --- | --- |
| `mykolaiv` | `mykolaiv` | `mykolaivoblenergo` |
| `dnipro-dnem` | `dnipro` | `dnem` |
| `dnipro-cek` | `dnipro` | `tsek` |
| `odesa` | `odesa` | `dtek-odesa` |

The profile ID, version, 64-hex digest and exact queue bindings must match the
approved profile; extra, missing, duplicate or altered bindings fail closed.
Multiple scopes cannot grant any other operator or reorder routes. Unknown
fields such as rank/priority are rejected.

`queue_bindings` entries have `external_id` and `queue_key`.

`limits` fields are required and can only narrow the fixed hard ceilings:

| Field | Valid range |
| --- | --- |
| `regional_requests_per_hour` | 0-12 |
| `global_requests_per_hour` | 0-36 |
| `min_interval_seconds` | 60-3600 |
| `regional_concurrency` | 0-1 |
| `global_concurrency` | 0-3 |
| `max_response_header_bytes` | 0-32768 |
| `max_response_header_fields` | 0-64 |
| `body_cap_bytes` | 0-2 MiB |
| `dial_timeout_ms` | 1-3000 |
| `tls_timeout_ms` | 1-3000 |
| `headers_timeout_ms` | 1-4000 |
| `body_timeout_ms` | 1-5000 |
| `total_timeout_ms` | 1-10000 |
| `metadata_retention_days` | 1-30 |

`attestations` requires `automated_access`, `retention`,
`unattributed_telegram_use`, `verified_evidence` and `terms_acceptance` to all
be `true`.

Schema template (placeholder values only; not a grant):

```json
{
  "version": 1,
  "grant_id": "<reviewed grant identifier>",
  "issuer": "<reviewed issuer>",
  "issued_at": "<RFC3339 timestamp>",
  "not_before": "<RFC3339 timestamp>",
  "expires_at": "<RFC3339 timestamp within 90 days>",
  "scopes": [
    {
      "id": "mykolaiv",
      "profile_id": "mykolaiv",
      "profile_digest": "<approved profile 64-hex digest>",
      "queue_bindings": [
        {"external_id": "<approved external id>", "queue_key": "<durable queue key>"}
      ]
    }
  ],
  "evidence_digests": ["<verified evidence 64-hex digest>"],
  "terms_ref": "<terms reference>",
  "limits": {
    "regional_requests_per_hour": 0,
    "global_requests_per_hour": 0,
    "min_interval_seconds": 60,
    "regional_concurrency": 0,
    "global_concurrency": 0,
    "max_response_header_bytes": 0,
    "max_response_header_fields": 0,
    "body_cap_bytes": 0,
    "dial_timeout_ms": 1,
    "tls_timeout_ms": 1,
    "headers_timeout_ms": 1,
    "body_timeout_ms": 1,
    "total_timeout_ms": 1,
    "metadata_retention_days": 1
  },
  "attestations": {
    "automated_access": true,
    "retention": true,
    "unattributed_telegram_use": true,
    "verified_evidence": true,
    "terms_acceptance": true
  }
}
```

## Expiry, revocation and changes

Expiry has no grace period: at `expires_at` the grant is expired. Removing the
file, narrowing scopes, changing the manifest or expiry fences prior fallback
work through the durable authorization generation before any fallback read or
poll. Revocation or a source switch is deterministic suppression, never a
reason to fall back to another provider. Previously active grants are retained
as revoked/expired tombstones by the storage slice.

Runtime code re-reads the validated snapshot at authorization boundaries via
`Provider.Current`; existing committed sends retain existing at-most-once
semantics and are not recalled or retried.

## Offline synthetic grants

`internal/svitloauth/testutil` constructs synthetic grants for `_test.go`
consumers only. Production code must not import it, and synthetic grants are
unreachable from deployment configuration. Offline tests do not authorize live
collection, redistribution, attribution or messaging.
