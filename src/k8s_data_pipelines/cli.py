"""CLI: plan, manifest, and run subcommands."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .config import load_config
from .manifests import render_all
from .pipeline import run_pipeline
from .planner import plan_cluster, validate_plan


def _plan_dict(plan) -> dict:
    return {
        "namespace": plan.namespace,
        "image": plan.image,
        "jobs": [vars(j) for j in plan.jobs],
        "hpa": vars(plan.hpa),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="k8s-data-pipelines")
    sub = parser.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser("plan", help="plan resources and HPA from config")
    p_plan.add_argument("--config", required=True)

    p_manifest = sub.add_parser("manifest", help="render Job and HPA manifests")
    p_manifest.add_argument("--config", required=True)

    p_run = sub.add_parser("run", help="run the local ETL on a workload file")
    p_run.add_argument("--input", required=True)
    p_run.add_argument("--weekly", action="store_true", help="accepted for Job command compatibility")

    args = parser.parse_args(argv)

    if args.command in ("plan", "manifest"):
        cfg = load_config(args.config)
        plan = plan_cluster(cfg)
        problems = validate_plan(plan)
        if problems:
            print(json.dumps({"problems": problems}, indent=2), file=sys.stderr)
            return 1
        if args.command == "plan":
            print(json.dumps(_plan_dict(plan), indent=2, sort_keys=True))
        else:
            print(render_all(cfg, plan))
        return 0

    if args.command == "run":
        payload = json.loads(Path(args.input).read_text(encoding="utf-8"))
        records = payload["records"] if isinstance(payload, dict) else payload
        print(json.dumps(run_pipeline(records), indent=2, sort_keys=True))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
