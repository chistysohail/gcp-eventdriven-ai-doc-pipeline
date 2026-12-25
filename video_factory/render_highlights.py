#!/usr/bin/env python3
"""Display curated, verbatim sections from docs/evidence/student_lab_walkthrough.log for VHS rendering."""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path

LOG_PATH = Path(__file__).resolve().parents[1] / "docs" / "evidence" / "student_lab_walkthrough.log"

CYAN = "\033[1;36m"
GREEN = "\033[1;32m"
YELLOW = "\033[1;33m"
DIM = "\033[2m"
BOLD = "\033[1m"
RESET = "\033[0m"


def get_step_block(text: str, step_num: int) -> list[str]:
    pattern = re.compile(
        rf"(\[STEP {step_num}/10\].*?)(?=\n={{10,}}\n\[STEP |\n={{10,}}\nSTUDENT LAB REBUILD|\Z)",
        re.DOTALL,
    )
    m = pattern.search(text)
    return m.group(1).splitlines() if m else []


def emit(lines: list[str], delay: float = 0.04) -> None:
    for line in lines:
        if line.startswith("[STEP "):
            print(f"{CYAN}{line}{RESET}", flush=True)
        elif line.startswith("+ "):
            print(f"{YELLOW}{line}{RESET}", flush=True)
        elif "[PASS]" in line or line.startswith("PASS:") or "ALL 4 LIVE" in line or "Success!" in line or "Apply complete!" in line or "Destroy complete!" in line or "Test Run Successful" in line or "passed in" in line or "STUDENT LAB REBUILD COMPLETE" in line:
            print(f"{GREEN}{line}{RESET}", flush=True)
        elif line.startswith("--- "):
            print(f"{BOLD}{line}{RESET}", flush=True)
        else:
            print(line, flush=True)
        if delay > 0:
            time.sleep(delay)


def main() -> int:
    section = sys.argv[1] if len(sys.argv) > 1 else "all"
    text = LOG_PATH.read_text(encoding="utf-8")

    if section == "terraform":
        s1 = [l for l in get_step_block(text, 1) if l.startswith(("[STEP", "+ ", "##", "PASS:"))]
        s2 = [
            l for l in get_step_block(text, 2)
            if l.startswith(("[STEP", "+ ", "Success!", "Terraform has been", "28:", "29-", "30-", "31-"))
        ]
        s3 = [
            l for l in get_step_block(text, 3)
            if l.startswith(("[STEP", "+ terraform apply", "Apply complete!", "artifacts_bucket_name", "ingest_topic_id", "worker_subscription_id", "dlq_topic_id", "  minimumBackoff:", "  maximumBackoff:", "  maxDeliveryAttempts:"))
        ]
        emit(s1 + [""] + s2 + [""] + s3, delay=0.05)

    elif section == "secrets":
        s4 = [
            l for l in get_step_block(text, 4)
            if l.startswith(("[STEP", "+ ", "VERSION", "1 ", "PASS:", "Resolved", "Successfully added", '      "members":', '        "serviceAccount:', '      "role":'))
        ]
        emit(s4, delay=0.06)

    elif section == "drills":
        s5 = [
            l for l in get_step_block(text, 5)
            if l and not l.startswith("====") and not l.startswith("Timestamp")
        ]
        emit(s5, delay=0.06)

    elif section == "tests":
        s6 = [
            l for l in get_step_block(text, 6)
            if l.startswith(("[STEP", "+ ", "Test Run Successful", "Total tests:", "     Passed:", " Total time:"))
        ]
        s7 = [
            l for l in get_step_block(text, 7)
            if l.startswith(("[STEP", "+ ", "platform ", "collecting ", "tests/python/", "==="))
        ]
        emit(s6 + [""] + s7, delay=0.05)

    elif section == "teardown":
        s8 = [l for l in get_step_block(text, 8) if l.startswith(("[STEP", "+ ", "Destroy complete!"))]
        s9 = [l for l in get_step_block(text, 9) if l.startswith(("[STEP", "+ ", "  deleteTime:", "  previousId:"))]
        s10 = [
            l for l in get_step_block(text, 10)
            if l.startswith(("[STEP", "--- ", "Listed 0 items.", "PASS:"))
        ]
        footer = [l for l in text.splitlines()[-5:] if l.strip()]
        emit(s8 + [""] + s9 + [""] + s10 + [""] + footer, delay=0.05)
    else:
        print(f"Unknown section: {section}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
