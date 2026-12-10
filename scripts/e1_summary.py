"""Print one E1 run's summary as a JSON line (called by scripts/e1.sh).

  python3 scripts/e1_summary.py RUN RATE SENT LAG_JSONL WAITS_FILE

LAG_JSONL is the lag monitor's samples, WAITS_FILE the run's wait times in ms, one per line
(Redis list wait_ms, emptied before the run).
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "lagmon"))

from lag import summarize  # noqa: E402


def main():
    run, rate, sent, lag_path, waits_path = sys.argv[1:6]
    with open(lag_path) as f:
        samples = [json.loads(line) for line in f if line.strip()]
    with open(waits_path) as f:
        waits = [int(line) for line in f if line.strip()]
    print(json.dumps(summarize(run, int(rate), int(sent), samples, waits)))


if __name__ == "__main__":
    main()
