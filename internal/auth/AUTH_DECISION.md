# Admin authentication: built-in flow vs. Authelia

Decision: the administrator console uses the in-process authentication service in
`internal/auth`. Authelia is not deployed.

## Context

The admin console is a server-rendered Go UI with a single operator account
(specs: admin authentication — password, TOTP, one-time recovery codes, session
cookies, CSRF, audit). It runs as one process behind a reverse proxy or on
loopback only, alongside the bot and a local Turso database.

## Evaluation of Authelia

| Requirement | Built-in flow (`internal/auth`) | Authelia |
| --- | --- | --- |
| Password + TOTP MFA | Argon2id hash in `admin_users`, encrypted TOTP secret, ±1-step skew, replay rejection via `last_totp_step` | Supported, mature, with its own user/secret store |
| One-time recovery codes | 10 codes, HMAC-SHA-256 with a purpose-derived pepper, single-use enforced in the transaction that consumes them, regenerated only from an authenticated session | Supported (one-time password reset codes), but issuance and consumption live in Authelia's store; the app cannot audit them in `audit_log` |
| Sessions | Opaque base32 token, only its hash persisted, 30-minute idle window plus fixed 12-hour absolute lifetime, re-derivable CSRF token bound to the session, password change revokes every other session | Its own session cookies and Redis-backed store; absolute/idle lifetimes are configurable but revocation on app-level credential change needs extra integration work |
| Audit | Every bootstrap, login failure/success, lockout, enrollment, recovery-code use/view, password change and session revocation written append-only to `audit_log`, with no secrets or user-identifying columns | Authelia logs to its own files/metrics; correlating its events with the application `audit_log`, and keeping the append-only, non-identifying shape, requires a second logging pipeline and a mapping layer |
| Deployment | No additional service, no Redis, no shared user database | Extra container, configuration, secrets, and a persistence backend; another upgrade and failure surface for a 1–2 user trial |

## Conclusion

Authelia's feature set covers MFA, recovery codes, and sessions, but the accepted
specification requires the application itself to own one-time recovery codes,
session revocation on credential change, and a unified append-only audit trail
that the security tests assert through the exported API. Delegating to Authelia
would split those guarantees across two stores and add an infrastructure service
that the trial deployment does not otherwise need. The built-in flow is smaller,
testable end to end in this repository, and satisfies every specified guarantee,
so it is the chosen implementation. Revisit only if the administrator base grows
beyond a handful of accounts or centralised SSO becomes a requirement.
