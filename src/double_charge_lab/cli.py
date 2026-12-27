from __future__ import annotations
import argparse, json, sys
from . import __version__
from .core import (Config, PRESETS, SEV_RANK, analyze, render_html,
                   render_markdown, render_text, scan_path)

def _emit(report, fmt):
    if fmt == "json": print(json.dumps(report, indent=2))
    elif fmt == "markdown": print(render_markdown(report), end="")
    elif fmt == "html": print(render_html(report))
    else: print(render_text(report))

def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="double-charge",
        description="Simulate duplicate charges from retries, timeouts and broken idempotency — offline, deterministic.")
    p.add_argument("--version", action="version", version=f"double-charge-lab {__version__}")
    sub = p.add_subparsers(dest="cmd")
    for name in ("simulate", "analyze"):
        s = sub.add_parser(name, help="simulate a scenario JSON file")
        s.add_argument("file")
        s.add_argument("--format", choices=["text", "json", "markdown", "html"], default="text")
        s.add_argument("--seed", type=int, default=42)
        s.add_argument("--operations", type=int)
        s.add_argument("--no-what-if", action="store_true")
        s.add_argument("--fail-on", choices=list(SEV_RANK))
        s.add_argument("--min-score", type=int)
    s = sub.add_parser("preset", help="run a built-in good/bad scenario")
    s.add_argument("which", choices=["good", "bad"])
    s.add_argument("--format", choices=["text", "json", "markdown", "html"], default="text")
    s.add_argument("--seed", type=int, default=42)
    s = sub.add_parser("scan", help="scan source code for broken idempotency patterns")
    s.add_argument("path")
    s.add_argument("--format", choices=["text", "json"], default="text")
    s.add_argument("--fail-on", choices=list(SEV_RANK))
    sub.add_parser("init", help="print a starter scenario JSON")
    args = p.parse_args(argv)
    if not args.cmd:
        p.print_help(); return 2
    try:
        if args.cmd == "init":
            print(json.dumps(PRESETS["good"], indent=2)); return 0
        if args.cmd == "scan":
            finds = scan_path(args.path)
            if args.format == "json":
                print(json.dumps([f.to_dict() for f in finds], indent=2))
            else:
                for f in finds:
                    print(f"[{f.severity.upper()}] {f.code} {f.title}  {f.location}\n  {f.detail}\n  fix: {f.fix}")
                if not finds: print("No idempotency anti-patterns found.")
            if args.fail_on and any(SEV_RANK[f.severity] >= SEV_RANK[args.fail_on] for f in finds):
                return 1
            return 0
        if args.cmd == "preset":
            cfg = Config.from_dict(PRESETS[args.which])
            report = analyze(cfg, seed=args.seed)
            _emit(report, args.format)
            return 0 if report["verdict"] == "PASS" else 1
        with open(args.file, encoding="utf-8") as fh:
            cfg = Config.from_dict(json.load(fh))
        if args.operations: cfg.operations = args.operations
        report = analyze(cfg, seed=args.seed, with_what_if=not args.no_what_if)
        _emit(report, args.format)
        if args.min_score is not None and report["score"] < args.min_score: return 1
        if args.fail_on and any(SEV_RANK[f["severity"]] >= SEV_RANK[args.fail_on]
                                for f in report["findings"]): return 1
        return 0 if report["verdict"] != "BLOCK" else 1
    except (OSError, ValueError, json.JSONDecodeError) as e:
        print(f"error: {e}", file=sys.stderr); return 2

if __name__ == "__main__":
    raise SystemExit(main())
