"""Run the full test matrix plus migrations and write UTF-8 evidence logs."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "checks"
OUT.mkdir(parents=True, exist_ok=True)
PY = sys.executable


def run(args, name, env=None, marker="pytest"):
    merged = dict(os.environ)
    if env:
        merged.update(env)
    proc = subprocess.run(args, cwd=str(ROOT), capture_output=True, text=True, env=merged)
    body = proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
    if marker == "pytest":
        tail = [ln for ln in body.splitlines() if " passed" in ln or " failed" in ln or " error" in ln]
        summary = tail[-1] if tail else body.splitlines()[-1] if body.splitlines() else ""
    else:
        meaningful = [ln for ln in body.splitlines() if ln.strip() and not ln.startswith("INFO")]
        summary = meaningful[-1] if meaningful else (body.splitlines()[-1] if body.splitlines() else "")
    (OUT / f"{name}.log").write_text(body, encoding="utf-8")
    return proc.returncode, summary


def main() -> int:
    url = os.environ.get("DATABASE_URL")
    results = []
    if url:
        results.append(("alembic-upgrade", *run([PY, "-m", "alembic", "upgrade", "head"], "alembic-upgrade", marker="other")))
        results.append(("alembic-current", *run([PY, "-m", "alembic", "current"], "alembic-current", marker="other")))
        results.append(("alembic-check", *run([PY, "-m", "alembic", "check"], "alembic-check", marker="other")))
    results.append(("pytest-offline", *run([PY, "-m", "pytest", "-o", "addopts=", "-q", "-m", "not db"], "pytest-offline")))
    if url:
        results.append(("pytest-full", *run([PY, "-m", "pytest", "-o", "addopts=", "-q"], "pytest-full")))
    code, summary = run([PY, "scripts/ac_states.py"], "ac-states", marker="other")
    results.append(("ac-states", code, summary))
    code, summary = run([PY, "scripts/ac_real_timing.py"], "ac-real-timing", marker="other")
    results.append(("ac-real-timing", code, summary))
    lines = ["command | exit_code | summary"]
    ok = True
    for name, rc, summary in results:
        lines.append(f"{name} | {rc} | {summary}")
        if rc != 0:
            ok = False
    text = "\n".join(lines) + "\n"
    (OUT / "SUMMARY.md").write_text("# Evidence summary\n\n```\n" + text + "```\n", encoding="utf-8")
    print(text)
    print("RESULT: " + ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())

