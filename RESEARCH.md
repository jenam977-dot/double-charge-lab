# Research — why Double-Charge Lab exists

## The real problem

A client sends `POST /payments`, the gateway times out, the client retries —
but the first request had already charged the card. A timeout cannot
distinguish "never arrived", "still processing" and "committed, response
lost", so the only safe protocol is retry + idempotent server. Without it,
duplicates are not a rare bug but the default behaviour of every
non-idempotent write on a network.
— https://www.engineer-atlas.dev/arch/learn/idempotency
— https://dev.to/mamareza/idempotency-keys-done-right-exactly-once-effects-over-at-least-once-networks-18fg

## Where implementations quietly break

- **New key per attempt.** The key names the user's intent, not the HTTP
  attempt; minting a UUID inside the retry loop is identical to having no key.
  It must also survive a client restart (persist before first send).
  — https://rapidclock.github.io/distributed-systems/foundations/retries-and-idempotency/
- **Check-then-insert race.** SELECT-then-INSERT lets two concurrent
  duplicates both pass and both charge; single-threaded tests never see it.
  Claim atomically with a unique constraint / `SET NX`.
  — https://backendroadmap.com/system-design/03-api-design/09-idempotency-keys/
- **No fingerprint.** Same key + different amount must be rejected (422),
  not silently replay the old receipt.
  — https://featherapi.com/features/idempotency-key
- **TTL shorter than retry window.** Stripe retains keys ≥24h; reuse after
  expiry is a new request. A late retry past TTL double-charges.
  — https://thomasosayi.com/blog/stripe-idempotency-keys
- **In-flight duplicates** need 409/wait, never re-execution; **key and
  effect** must commit together or a crash in the gap loses the record.
  — https://6amdev.com/en/blog/idempotency-keys-safe-retries/
- **Double-clicks, lost responses, serverless/queue retries** are the usual
  duplicate sources in production.
  — https://yutils.jdgrid.com/en/guides/idempotency-keys

## The gap this fills

Guides explain the pattern; payment APIs implement it for their own
endpoints. Nothing free and offline lets a team simulate *their* design —
their timeout rate, double-click rate, TTL, claim atomicity — and see
duplicate charges per 10,000 operations, which partial fixes still leak,
and whether the code itself contains the anti-patterns, in CI, before a
customer reports a double charge.
