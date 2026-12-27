import json, os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from double_charge_lab.core import (Config, PRESETS, analyze, analytic_duplicate_prob,
                                   render_html, scan_path, simulate, what_if)
from double_charge_lab.cli import main

def cfg(**kw): return Config.from_dict({**PRESETS["good"], **kw})

def test_good_preset_zero_duplicates():
    r = analyze(cfg())
    assert r["verdict"] == "PASS" and r["metrics"]["duplicate_ops"] == 0 and r["score"] == 100

def test_bad_preset_blocks_with_many_duplicates():
    r = analyze(Config.from_dict(PRESETS["bad"]))
    assert r["verdict"] == "BLOCK" and r["metrics"]["duplicates_per_10k"] > 100

def test_no_key_duplicates_on_timeout_retry():
    m = simulate(cfg(uses_idempotency_key=False, timeout_after_commit_prob=0.5,
                     double_click_prob=0, operations=4000))
    assert m.duplicate_ops > 200

def test_new_key_per_attempt_equals_no_key():
    a = simulate(cfg(uses_idempotency_key=False, operations=4000), seed=7)
    b = simulate(cfg(key_reused_across_retries=False, operations=4000), seed=7)
    assert abs(a.duplicate_ops - b.duplicate_ops) < 80 and b.duplicate_ops > 0

def test_atomic_claim_stops_double_click_race():
    kw = dict(double_click_prob=1.0, timeout_after_commit_prob=0, operations=2000)
    assert simulate(cfg(**kw)).duplicate_ops == 0
    racy = simulate(cfg(atomic_claim=False, race_window_prob=1.0, **kw))
    assert racy.duplicate_ops == 2000

def test_reexecute_policy_duplicates():
    m = simulate(cfg(in_flight_policy="reexecute", double_click_prob=1.0,
                     timeout_after_commit_prob=0, operations=500))
    assert m.duplicate_ops == 500

def test_ttl_shorter_than_retry_window_duplicates_late():
    m = simulate(cfg(key_ttl_hours=1, retry_window_hours=24, late_retry_prob=1.0,
                     timeout_after_commit_prob=0, double_click_prob=0, operations=500))
    assert m.duplicate_ops == 500
    m2 = simulate(cfg(late_retry_prob=1.0, timeout_after_commit_prob=0,
                      double_click_prob=0, operations=500))
    assert m2.duplicate_ops == 0

def test_fingerprint_reject_vs_wrong_replay():
    kw = dict(key_reuse_different_body_prob=1.0, timeout_after_commit_prob=1.0,
              double_click_prob=0, operations=300)
    assert simulate(cfg(fingerprint_check=True, **kw)).fingerprint_rejects > 0
    bad = simulate(cfg(fingerprint_check=False, **kw))
    assert bad.wrong_replays > 0 and bad.duplicate_ops == 0

def test_determinism_same_seed():
    c = Config.from_dict(PRESETS["bad"])
    assert simulate(c, seed=3).duplicate_ops == simulate(c, seed=3).duplicate_ops

def test_what_if_all_fixes_reaches_zero():
    rows = what_if(Config.from_dict(PRESETS["bad"]))
    assert rows[0]["duplicates_per_10k"] > 100
    assert rows[-1]["duplicates_per_10k"] == 0

def test_analytic_anchor():
    assert analytic_duplicate_prob(cfg()) == 0.0
    assert analytic_duplicate_prob(cfg(uses_idempotency_key=False)) > 0

def test_unknown_fields_ignored_not_echoed():
    r = analyze(Config.from_dict({**PRESETS["good"], "api_secret": "sk-dummy-secret-value"}))
    assert "sk-dummy-secret-value" not in json.dumps(r)

def test_html_escapes_name():
    r = analyze(cfg(name="<script>alert(1)</script>"))
    h = render_html(r)
    assert "<script>alert" not in h and "&lt;script&gt;" in h

def test_scan_finds_uuid_in_retry_and_missing_key():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "pay.py")
        open(p, "w").write(
            "import uuid\n"
            "def charge():\n"
            "    for attempt in range(3):\n"
            "        key = str(uuid.uuid4())\n"
            "        stripe.Charge.create(amount=100)\n")
        codes = {f.code for f in scan_path(d)}
        assert "DC101" in codes and "DC103" in codes

def test_scan_clean_file():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "ok.py")
        open(p, "w").write(
            "# Idempotency-Key claimed atomically, request_hash fingerprint stored\n"
            "def charge(key, request_hash):\n    return replay_or_charge(key, request_hash)\n")
        assert scan_path(d) == []

def test_cli_exit_codes(tmp_path=None):
    here = os.path.join(os.path.dirname(__file__), "..", "examples")
    assert main(["analyze", os.path.join(here, "good.json")]) == 0
    assert main(["analyze", os.path.join(here, "bad.json")]) == 1
    assert main(["preset", "good"]) == 0
    assert main(["analyze", "/nonexistent.json"]) == 2

def test_validation_rejects_bad_probability():
    try:
        Config.from_dict({"timeout_after_commit_prob": 2})
        assert False
    except ValueError:
        pass
