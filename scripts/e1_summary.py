import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "lagmon"))

from lag import summarize

run = sys.argv[1]
rate = int(sys.argv[2])
sent = int(sys.argv[3])
lag_file = sys.argv[4]
waits_file = sys.argv[5]

samples = []
with open(lag_file) as f:
    for line in f:
        if line.strip():
            samples.append(json.loads(line))

waits = []
with open(waits_file) as f:
    for line in f:
        if line.strip():
            waits.append(int(line))

print(json.dumps(summarize(run, rate, sent, samples, waits)))
