"""Double-Charge Lab core.

Deterministic, offline simulation of duplicate side effects (charges, orders,
emails, stock decrements) when clients retry over an at-least-once network,
plus a static scan for broken idempotency patterns in source code.
Never calls a real service and never executes scanned code.
"""
from __future__ import annotations

import html
import json
import math
import os
import random
import re
from dataclasses import dataclass, field, replace

SEVERITIES = ["info", "low", "medium", "high", "critical"]
SEV_RANK = {s: i for i, s in enumerate(SEVERITIES)}


@dataclass
class Config:
    name: str = "checkout"
    operations: int = 20000
    max_attempts: int = 3
    avg_amount: float = 49.0
    refund_cost_per_duplicate: float = 15.0
    # network / client behaviour (probabilities per attempt unless noted)
    request_lost_prob: float = 0.01          # never reached server: safe to retry
    error_before_commit_prob: float = 0.01   # 5xx before effect: safe to retry
    timeout_after_commit_prob: float = 0.02  # effect happened, response lost: THE dangerous one
    double_click_prob: float = 0.01          # per operation: concurrent duplicate submit
    restart_prob: float = 0.005              # client restarts between attempts
    late_retry_prob: float = 0.002           # retry arrives after key TTL window
    key_reuse_different_body_prob: float = 0.001
    # idempotency design
    uses_idempotency_key: bool = True
    key_reused_across_retries: bool = True   # False = new UUID per attempt (= no key)
    key_persisted_across_restart: bool = True
    key_scoped_per_tenant: bool = True
    atomic_claim: bool = True                # INSERT .. ON CONFLICT / SET NX, not SELECT-then-INSERT
    race_window_prob: float = 0.5            # if not atomic: concurrent dup both pass the check
    fingerprint_check: bool = True           # same key + different body -> reject
    in_flight_policy: str = "conflict"       # conflict | wait | reexecute
    store_same_transaction: bool = True      # key+effect commit together
    crash_after_effect_prob: float = 0.001
    key_ttl_hours: float = 24.0
    retry_window_hours: float = 24.0
    downstream_key_forwarded: bool = True    # key passed to payment processor / next hop

    @classmethod
    def from_dict(cls, d: dict) -> "Config":
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        clean = {}
        for k, v in (d or {}).items():
            if k in known:  # unknown fields ignored, never echoed (secret-safe)
                clean[k] = v
        cfg = cls(**clean)
        cfg.validate()
        return cfg

    def validate(self) -> None:
        if self.operations < 1 or self.max_attempts < 1:
            raise ValueError("operations and max_attempts must be >= 1")
        for name in ("request_lost_prob", "error_before_commit_prob",
                     "timeout_after_commit_prob", "double_click_prob",
                     "restart_prob", "late_retry_prob",
                     "key_reuse_different_body_prob", "race_window_prob",
                     "crash_after_effect_prob"):
            v = getattr(self, name)
            if not 0.0 <= float(v) <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1, got {v}")
        if self.in_flight_policy not in ("conflict", "wait", "reexecute"):
            raise ValueError("in_flight_policy must be conflict|wait|reexecute")


@dataclass
class Metrics:
    operations: int = 0
    total_charges: int = 0
    duplicate_ops: int = 0        # operations charged more than once
    extra_charges: int = 0
    lost_ops: int = 0             # never charged (client gave up / all lost)
    wrong_replays: int = 0        # same key, different body, old receipt replayed
    fingerprint_rejects: int = 0
    replays: int = 0              # duplicates safely replayed
    conflicts: int = 0            # in-flight duplicates turned away (409)
    total_attempts: int = 0

    @property
    def duplicates_per_10k(self) -> float:
        return self.duplicate_ops / max(1, self.operations) * 10000

    @property
    def success_rate(self) -> float:
        return (self.operations - self.lost_ops) / max(1, self.operations)


def _key_effective(cfg: Config, restarted: bool) -> bool:
    if not cfg.uses_idempotency_key or not cfg.key_reused_across_retries:
        return False
    if restarted and not cfg.key_persisted_across_restart:
        return False
    return True


def simulate(cfg: Config, seed: int = 42) -> Metrics:
    """Seeded Monte-Carlo over logical operations.

    Each operation is one user intent (one checkout). Attempts may be lost,
    fail before commit, or commit and then lose the response. A concurrent
    duplicate (double-click / LB retry) may race the first attempt.
    """
    rng = random.Random(seed)
    m = Metrics(operations=cfg.operations)
    for _ in range(cfg.operations):
        charges = 0
        claimed = False      # key claimed, effect in progress or done
        completed = False    # stored response available for replay
        restarted = False
        client_done = False

        def execute(concurrent: bool, body_changed: bool = False) -> str:
            """Run one server-side execution. Returns outcome kind."""
            nonlocal charges, claimed, completed
            if _key_effective(cfg, restarted):
                if completed:
                    if body_changed:
                        if cfg.fingerprint_check:
                            m.fingerprint_rejects += 1
                            return "rejected"
                        m.wrong_replays += 1
                        return "wrong_replay"
                    m.replays += 1
                    return "replay"
                if claimed and concurrent:
                    # duplicate arrives while first is in flight
                    if cfg.in_flight_policy == "reexecute":
                        charges += 1
                        return "charged"
                    if not cfg.atomic_claim and rng.random() < cfg.race_window_prob:
                        charges += 1  # both passed SELECT-then-INSERT check
                        return "charged"
                    if cfg.in_flight_policy == "conflict":
                        m.conflicts += 1
                    else:
                        m.replays += 1
                    return "turned_away"
                claimed = True
            charges += 1
            if cfg.uses_idempotency_key and not cfg.store_same_transaction \
                    and rng.random() < cfg.crash_after_effect_prob:
                # effect committed, key record lost in the crash gap
                claimed = False
                completed = False
            else:
                completed = True
            return "charged"

        # double-click: concurrent duplicate races attempt 1
        if rng.random() < cfg.double_click_prob:
            claimed = _key_effective(cfg, False)
            charges += 1
            m.total_attempts += 1
            execute(concurrent=True)  # races while first is in flight
            completed = True
            client_done = True

        attempt = 0
        while not client_done and attempt < cfg.max_attempts:
            attempt += 1
            m.total_attempts += 1
            if attempt > 1 and rng.random() < cfg.restart_prob:
                restarted = True
            r = rng.random()
            if r < cfg.request_lost_prob:
                continue  # never arrived; retry is safe and necessary
            if r < cfg.request_lost_prob + cfg.error_before_commit_prob:
                continue  # failed before effect; retry is safe
            body_changed = attempt > 1 and rng.random() < cfg.key_reuse_different_body_prob
            outcome = execute(concurrent=False, body_changed=body_changed)
            if rng.random() < cfg.timeout_after_commit_prob and outcome == "charged":
                continue  # THE dangerous retry: client cannot tell it worked
            client_done = True

        # late retry after the key expired: treated as a brand-new operation
        if charges >= 1 and rng.random() < cfg.late_retry_prob:
            if cfg.key_ttl_hours < cfg.retry_window_hours or not _key_effective(cfg, restarted):
                charges += 1
            else:
                m.replays += 1

        m.total_charges += charges
        if charges == 0:
            m.lost_ops += 1
        elif charges > 1:
            m.duplicate_ops += 1
            m.extra_charges += charges - 1
    return m


def analytic_duplicate_prob(cfg: Config) -> float:
    """Closed-form approximation for the timeout-retry path (sanity anchor)."""
    if _key_effective(cfg, False) and cfg.atomic_claim and cfg.store_same_transaction:
        base = 0.0
    else:
        # P(commit, response lost, then a retry also commits)
        p = cfg.timeout_after_commit_prob
        base = p * (1 - (1 - p) ** max(0, cfg.max_attempts - 1)) if cfg.max_attempts > 1 else 0.0
        base += cfg.double_click_prob * (1.0 if not _key_effective(cfg, False)
                                         else (cfg.race_window_prob if not cfg.atomic_claim else 0.0))
    return min(1.0, base)


@dataclass
class Finding:
    code: str
    severity: str
    title: str
    detail: str
    fix: str
    location: str = ""

    def to_dict(self):
        return dict(code=self.code, severity=self.severity, title=self.title,
                    detail=self.detail, fix=self.fix, location=self.location)


def findings_for(cfg: Config, m: Metrics) -> list[Finding]:
    f: list[Finding] = []
    add = lambda *a: f.append(Finding(*a))
    if not cfg.uses_idempotency_key:
        add("DC001", "critical", "No idempotency key",
            "Every retry after a lost response is a new charge. A timeout does not tell the client whether the write happened.",
            "Client generates one key per logical operation, sends Idempotency-Key on every attempt; server stores key + response and replays it.")
    elif not cfg.key_reused_across_retries:
        add("DC002", "critical", "New key generated per attempt",
            "A fresh UUID on each retry tells the server every retry is a new purchase — identical to having no key.",
            "Generate the key once when the user decides (checkout click), persist it with the order, reuse on all retries.")
    if cfg.uses_idempotency_key and not cfg.key_persisted_across_restart:
        add("DC003", "high", "Key not persisted across client restart",
            "App crashes after sending, restarts, mints a new key and retries: duplicate charge.",
            "Write the key down next to the order before the first attempt; recover it on restart.")
    if cfg.uses_idempotency_key and not cfg.atomic_claim:
        add("DC004", "critical", "Check-then-insert claim is racy",
            "SELECT-then-INSERT lets two concurrent duplicates both see 'new' and both charge, even though single-threaded tests pass.",
            "Claim atomically: INSERT ... ON CONFLICT DO NOTHING with UNIQUE(tenant, key), or Redis SET NX.")
    if cfg.in_flight_policy == "reexecute":
        add("DC005", "high", "In-flight duplicates re-execute",
            "A retry arriving while the first attempt still runs starts a second execution.",
            "Return 409 Conflict (or wait and replay) for in-progress keys; never re-execute.")
    if cfg.uses_idempotency_key and not cfg.fingerprint_check:
        add("DC006", "high", "No request fingerprint bound to key",
            "Same key with a different amount silently replays the old receipt — wrong charge, wrong confirmation.",
            "Store a hash of method+path+body with the key; same key + different fingerprint = 422.")
    if cfg.uses_idempotency_key and not cfg.key_scoped_per_tenant:
        add("DC007", "medium", "Keys not scoped per tenant",
            "Two customers sending key '1' collide; one gets the other's receipt.",
            "Primary key (account_id, key), never the key alone.")
    if cfg.key_ttl_hours < cfg.retry_window_hours:
        add("DC008", "high", "Key TTL shorter than retry window",
            f"Keys expire after {cfg.key_ttl_hours:g}h but retries can arrive for {cfg.retry_window_hours:g}h; a late retry is a new charge.",
            "Retain keys at least as long as clients may retry (24h is the common floor).")
    if cfg.uses_idempotency_key and not cfg.store_same_transaction:
        add("DC009", "high", "Key stored separately from the effect",
            "Crash between charging and recording the key loses the record; the retry charges again.",
            "Commit key + effect in one transaction, or use recovery points/outbox around external calls.")
    if not cfg.downstream_key_forwarded:
        add("DC010", "medium", "Key not forwarded downstream",
            "Your API dedupes, but the payment processor call inside can still duplicate on your own retry.",
            "Forward a derived idempotency key to every downstream mutation.")
    if m.duplicates_per_10k >= 10:
        add("DC011", "critical", f"{m.duplicates_per_10k:.0f} duplicate charges per 10,000 operations",
            f"Simulation: {m.duplicate_ops} of {m.operations} operations charged more than once "
            f"({m.extra_charges} extra charges, ~${m.extra_charges * (cfg.avg_amount + cfg.refund_cost_per_duplicate):,.0f} refund exposure at this volume).",
            "Apply the fixes above and re-run; target 0 duplicates per 10k.")
    elif m.duplicates_per_10k > 0:
        add("DC011", "high", f"{m.duplicates_per_10k:.1f} duplicate charges per 10,000 operations",
            f"Simulation: {m.duplicate_ops} duplicate operations in {m.operations}.",
            "Close the remaining race/TTL gaps and re-run.")
    if m.lost_ops / max(1, m.operations) > 0.005:
        add("DC012", "medium", f"{m.lost_ops} operations never completed",
            "Clients exhausted attempts on lost/failed requests. Not retrying loses operations; retrying without dedupe duplicates them.",
            "Retry with backoff AND an idempotency key — at-least-once delivery plus dedupe is the only safe pair.")
    if m.wrong_replays:
        add("DC013", "high", f"{m.wrong_replays} wrong receipts replayed",
            "Key reused with a different body returned the original response.",
            "Add fingerprint checking (DC006).")
    return sorted(f, key=lambda x: -SEV_RANK[x.severity])


def score(cfg: Config, m: Metrics, findings: list[Finding]) -> tuple[int, str, str]:
    penalty = {"critical": 30, "high": 15, "medium": 7, "low": 3, "info": 0}
    s = 100 - sum(penalty[x.severity] for x in findings)
    s -= min(40, int(m.duplicates_per_10k))  # duplicates dominate
    s = max(0, min(100, s))
    grade = "A" if s >= 90 else "B" if s >= 75 else "C" if s >= 60 else "D" if s >= 40 else "F"
    verdict = "PASS" if s >= 85 and m.duplicate_ops == 0 else "BLOCK" if s < 50 or m.duplicates_per_10k >= 10 else "REVIEW"
    return s, grade, verdict


def what_if(cfg: Config, seed: int = 42) -> list[dict]:
    variants = [
        ("as configured", cfg),
        ("+ stable key reused on retries", replace(cfg, uses_idempotency_key=True,
                                                   key_reused_across_retries=True,
                                                   key_persisted_across_restart=True)),
        ("+ atomic claim, 409 in-flight", replace(cfg, uses_idempotency_key=True,
                                                  key_reused_across_retries=True,
                                                  key_persisted_across_restart=True,
                                                  atomic_claim=True, in_flight_policy="conflict")),
        ("all fixes (fingerprint, TTL, same-tx)", replace(
            cfg, uses_idempotency_key=True, key_reused_across_retries=True,
            key_persisted_across_restart=True, atomic_claim=True,
            in_flight_policy="conflict", fingerprint_check=True,
            key_scoped_per_tenant=True, store_same_transaction=True,
            downstream_key_forwarded=True,
            key_ttl_hours=max(cfg.key_ttl_hours, cfg.retry_window_hours))),
    ]
    out = []
    for label, c in variants:
        mm = simulate(c, seed=seed)
        out.append(dict(variant=label, duplicates_per_10k=round(mm.duplicates_per_10k, 2),
                        duplicate_ops=mm.duplicate_ops, lost_ops=mm.lost_ops,
                        wrong_replays=mm.wrong_replays, success_rate=round(mm.success_rate, 4)))
    return out


def analyze(cfg: Config, seed: int = 42, with_what_if: bool = True) -> dict:
    m = simulate(cfg, seed=seed)
    finds = findings_for(cfg, m)
    s, grade, verdict = score(cfg, m, finds)
    return dict(
        tool="double-charge-lab", name=cfg.name, seed=seed,
        score=s, grade=grade, verdict=verdict,
        metrics=dict(operations=m.operations, total_charges=m.total_charges,
                     duplicate_ops=m.duplicate_ops, extra_charges=m.extra_charges,
                     duplicates_per_10k=round(m.duplicates_per_10k, 2),
                     lost_ops=m.lost_ops, success_rate=round(m.success_rate, 4),
                     replays=m.replays, conflicts=m.conflicts,
                     wrong_replays=m.wrong_replays,
                     fingerprint_rejects=m.fingerprint_rejects,
                     attempts_per_op=round(m.total_attempts / max(1, m.operations), 3),
                     refund_exposure=round(m.extra_charges * (cfg.avg_amount + cfg.refund_cost_per_duplicate), 2),
                     analytic_duplicate_prob=round(analytic_duplicate_prob(cfg), 5)),
        findings=[x.to_dict() for x in finds],
        what_if=what_if(cfg, seed=seed) if with_what_if else [],
    )


# ---------------------------------------------------------------- static scan
_MUTATION = re.compile(r"(charge\(|create_charge|payment_intent|checkout\.|create_order|place_order|"
                       r"transfer\(|payout\(|refund\(|stripe\.|razorpay|paypal\.|"
                       r"POST\s+/(?:pay|charge|order|checkout))", re.I)
_KEY = re.compile(r"idempotency[-_ ]?key", re.I)
_UUID = re.compile(r"(uuid4\(\)|randomUUID\(\)|uuid\.v4\(\)|crypto\.randomUUID)", re.I)
_RETRY = re.compile(r"(for\s+attempt|while\s+.*retr|retry|backoff)", re.I)
_CHECK_THEN = re.compile(r"SELECT[^;]*idempotency", re.I)
_FINGERPRINT = re.compile(r"(fingerprint|request_hash|body_hash|hashlib|createHash)", re.I)
_EXTS = {".py", ".js", ".ts", ".tsx", ".rb", ".php", ".java", ".go", ".cs"}
_SKIP = {"node_modules", ".git", "vendor", "dist", "build", "__pycache__"}


def scan_path(path: str) -> list[Finding]:
    files = []
    if os.path.isfile(path):
        files = [path]
    else:
        for root, dirs, names in os.walk(path):
            dirs[:] = [d for d in dirs if d not in _SKIP]
            files += [os.path.join(root, n) for n in names
                      if os.path.splitext(n)[1] in _EXTS]
    out: list[Finding] = []
    for fp in sorted(files)[:2000]:
        try:
            text = open(fp, encoding="utf-8", errors="ignore").read()
        except OSError:
            continue
        lines = text.splitlines()
        has_mutation = bool(_MUTATION.search(text))
        has_key = bool(_KEY.search(text))
        for i, line in enumerate(lines, 1):
            loc = f"{fp}:{i}"
            if _UUID.search(line) and any(_RETRY.search(x) for x in lines[max(0, i - 6):i + 2]):
                out.append(Finding("DC101", "critical", "Idempotency key minted inside retry loop",
                                   "A new UUID per attempt defeats dedupe completely.",
                                   "Mint once per logical operation, before the loop, and persist it.", loc))
            if _CHECK_THEN.search(line):
                out.append(Finding("DC102", "high", "Check-then-insert idempotency claim",
                                   "SELECT before INSERT races under concurrent duplicates.",
                                   "Atomic INSERT ... ON CONFLICT DO NOTHING / SET NX with a unique constraint.", loc))
        if has_mutation and not has_key:
            out.append(Finding("DC103", "high", "Payment/mutation code with no idempotency key",
                               "Retries, double-clicks and queue redelivery can repeat this effect.",
                               "Send/require an Idempotency-Key, claim it atomically, replay stored responses.", fp))
        if has_key and has_mutation and not _FINGERPRINT.search(text):
            out.append(Finding("DC104", "medium", "Idempotency key without request fingerprint",
                               "Same key + different body would replay the wrong receipt.",
                               "Store a body hash with the key and reject mismatches (422).", fp))
    return sorted(out, key=lambda x: -SEV_RANK[x.severity])


# ------------------------------------------------------------------ rendering
def render_text(r: dict) -> str:
    m = r["metrics"]
    lines = [f"Double-Charge Lab — {r['name']}: {r['verdict']}  score {r['score']}/100 ({r['grade']})",
             f"operations {m['operations']}  charges {m['total_charges']}  "
             f"duplicates {m['duplicate_ops']} ({m['duplicates_per_10k']}/10k)  "
             f"lost {m['lost_ops']}  success {m['success_rate']:.1%}  "
             f"replays {m['replays']}  conflicts {m['conflicts']}  "
             f"refund exposure ${m['refund_exposure']:,.2f}"]
    for x in r["findings"]:
        lines.append(f"[{x['severity'].upper()}] {x['code']} {x['title']}\n  {x['detail']}\n  fix: {x['fix']}")
    if r.get("what_if"):
        lines.append("What-if (same traffic, same seed):")
        for w in r["what_if"]:
            lines.append(f"  {w['variant']:<42} duplicates/10k {w['duplicates_per_10k']:<8} lost {w['lost_ops']}")
    return "\n".join(lines)


def render_markdown(r: dict) -> str:
    m = r["metrics"]
    out = [f"# Double-Charge Lab — {r['name']}", "",
           f"**{r['verdict']}** · score **{r['score']}/100 ({r['grade']})** · "
           f"duplicates **{m['duplicates_per_10k']}/10k** · lost {m['lost_ops']} · "
           f"success {m['success_rate']:.1%}", ""]
    if r["findings"]:
        out += ["| Severity | Code | Finding | Fix |", "|---|---|---|---|"]
        out += [f"| {x['severity']} | {x['code']} | {x['title']} | {x['fix']} |" for x in r["findings"]]
    if r.get("what_if"):
        out += ["", "## What-if", "", "| Variant | Duplicates/10k | Lost |", "|---|---|---|"]
        out += [f"| {w['variant']} | {w['duplicates_per_10k']} | {w['lost_ops']} |" for w in r["what_if"]]
    return "\n".join(out) + "\n"


def render_html(r: dict) -> str:
    m = r["metrics"]
    esc = html.escape
    rows = "".join(f"<tr><td>{esc(x['severity'])}</td><td>{esc(x['code'])}</td>"
                   f"<td><b>{esc(x['title'])}</b><br>{esc(x['detail'])}<br><i>fix:</i> {esc(x['fix'])}</td></tr>"
                   for x in r["findings"]) or "<tr><td colspan=3>No findings.</td></tr>"
    wi = r.get("what_if") or []
    peak = max([w["duplicates_per_10k"] for w in wi] + [1.0])
    bars = "".join(
        f'<div class="bar"><span>{esc(w["variant"])}</span>'
        f'<svg width="420" height="18"><rect width="{420 * w["duplicates_per_10k"] / peak:.0f}" height="18" fill="#c0392b"/></svg>'
        f'<b>{w["duplicates_per_10k"]}/10k</b></div>' for w in wi)
    return f"""<!doctype html><html><head><meta charset="utf-8"><title>Double-Charge Lab — {esc(r['name'])}</title>
<style>body{{font-family:system-ui,sans-serif;margin:2rem;max-width:900px}}table{{border-collapse:collapse;width:100%}}
td,th{{border:1px solid #ccc;padding:.5rem;text-align:left;vertical-align:top}}.bar{{display:flex;gap:.6rem;align-items:center;margin:.3rem 0}}
.bar span{{width:300px}}</style></head><body>
<h1>Double-Charge Lab — {esc(r['name'])}</h1>
<p><b>{esc(r['verdict'])}</b> · score {r['score']}/100 ({esc(r['grade'])}) · duplicates {m['duplicates_per_10k']}/10k ·
lost {m['lost_ops']} · success {m['success_rate']:.1%} · refund exposure ${m['refund_exposure']:,.2f}</p>
<h2>What-if: duplicates per 10,000 operations</h2>{bars}
<h2>Findings</h2><table><tr><th>Severity</th><th>Code</th><th>Finding</th></tr>{rows}</table>
</body></html>"""


PRESETS = {
    "good": dict(name="checkout (good)", operations=20000, max_attempts=4,
                 timeout_after_commit_prob=0.02, double_click_prob=0.01,
                 uses_idempotency_key=True, key_reused_across_retries=True,
                 key_persisted_across_restart=True, atomic_claim=True,
                 fingerprint_check=True, in_flight_policy="conflict",
                 store_same_transaction=True, key_ttl_hours=24, retry_window_hours=24),
    "bad": dict(name="checkout (bad)", operations=20000, max_attempts=3,
                timeout_after_commit_prob=0.03, double_click_prob=0.02,
                uses_idempotency_key=True, key_reused_across_retries=False,
                key_persisted_across_restart=False, atomic_claim=False,
                fingerprint_check=False, in_flight_policy="reexecute",
                store_same_transaction=False, key_ttl_hours=1, retry_window_hours=24,
                key_scoped_per_tenant=False, downstream_key_forwarded=False),
}
