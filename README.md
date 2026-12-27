# Double-Charge Lab

**Will your retry charge the customer twice?**

A timeout does not tell the client whether the write happened. Retry and you
might double-charge; don't retry and you might lose the order. Idempotency
keys are the answer — but only if the key is stable across retries, claimed
atomically, fingerprinted, and retained longer than the retry window. Each of
those details fails silently in real codebases, and you find out from a
customer, not a test.

Double-Charge Lab simulates your design before production does: seeded,
deterministic, offline, zero dependencies. It never calls a real service.

```bash
pip install double-charge-lab
double-charge preset bad     # BLOCK — 520 duplicate charges per 10,000 checkouts
double-charge preset good    # PASS  — 0 duplicates, same traffic
double-charge simulate examples/bad.json --format html > report.html
double-charge scan ./src     # find broken idempotency patterns in code
double-charge init           # starter scenario JSON
```

## What it models

20,000 logical operations (checkouts) by default, each facing:

- **Timeout after commit** — the dangerous one: effect happened, response lost
- **Request lost / error before commit** — safe retries that must still happen
- **Double-click / concurrent duplicate** racing the first attempt
- **Client restart** between attempts (is the key persisted?)
- **Late retry** arriving after the key's TTL expired
- **Key reuse with a different body** (wrong-receipt replay vs 422)

…against your idempotency design: key reuse, atomic claim
(`INSERT ... ON CONFLICT` vs racy SELECT-then-INSERT), in-flight policy
(409 / wait / re-execute), fingerprint check, tenant scoping, TTL vs retry
window, key+effect in one transaction, downstream key forwarding.

## Output

Sample output (`double-charge preset bad`, trimmed):

```text
Double-Charge Lab — checkout (bad): BLOCK  score 0/100 (F)
operations 20000  charges 21055  duplicates 1041 (520.5/10k)  lost 0  success 100.0%  replays 0  conflicts 0  refund exposure $67,520.00
[CRITICAL] DC002 New key generated per attempt
  A fresh UUID on each retry tells the server every retry is a new purchase — identical to having no key.
  fix: Generate the key once when the user decides (checkout click), persist it with the order, reuse on all retries.
[CRITICAL] DC004 Check-then-insert claim is racy
  SELECT-then-INSERT lets two concurrent duplicates both see 'new' and both charge, even though single-threaded tests pass.
  fix: Claim atomically: INSERT ... ON CONFLICT DO NOTHING with UNIQUE(tenant, key), or Redis SET NX.
```

- Duplicate charges per 10,000 operations, extra charges, refund exposure
- Lost operations and success rate (not retrying is also a failure)
- Score 0–100 + grade, verdict **PASS / REVIEW / BLOCK**, fix per finding
- **What-if table**: same traffic, same seed — as configured → +stable key →
  +atomic claim → all fixes. Watch partial fixes still leak duplicates.
- Table / JSON / Markdown / self-contained HTML with an SVG what-if chart
- CI gates: `--fail-on critical`, `--min-score 85`, exit codes 0/1/2

## Code scan

`double-charge scan ./src` flags, in Python/JS/TS/Ruby/PHP/Java/Go/C#:

- **DC101** idempotency key minted inside the retry loop (new UUID per attempt)
- **DC102** check-then-insert claim (`SELECT ... idempotency` before insert)
- **DC103** payment/mutation code with no idempotency key at all
- **DC104** key without a request fingerprint

## Scenario format

Plain JSON — see `examples/good.json` / `examples/bad.json`, or
`double-charge init`. Probabilities are per attempt; unknown fields are
ignored and never echoed, so a stray secret in the file cannot leak into a
report.

## Why

Networks give at-least-once delivery at best. Exactly-once *delivery* is
impossible; exactly-once *effect* is achievable — retry freely, dedupe at the
receiver. The gap between those two sentences is where double charges live.
See [RESEARCH.md](RESEARCH.md).

MIT licensed. Built by Manas Jena.

## Contributing

Issues and pull requests are welcome. Please include a minimal reproduction
(input file or scenario) for bugs, and a failing test for behaviour changes.

```bash
pip install -e . pytest
python -m pytest -q
```

Keep changes small and deterministic: no network calls in tests, no new
runtime dependencies without discussion, and never print secret values in
reports or test output.
