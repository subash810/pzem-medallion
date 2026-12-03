#!/usr/bin/env python3
"""Check the silver history file against the backup copy, independently of make_silver.py:
  1. every silver row is a reading of the backup, same time, meter and values, in the same order;
  2. every reading of the backup that is NOT in silver equals its meter's previous silver reading in voltage,
     current and power, and came less than 60 s after it (a repeat);
  3. every silver reading after a meter's first either changed voltage/current/power or came 60 s or more after
     the previous silver reading (no needless rows);
  4. the .sql.gz holds exactly the same rows as the .csv.gz.

    python verify_silver.py backup_copy.sql.gz silver_history_....csv.gz silver_history_....sql.gz --from-id N
"""
import argparse
import csv
import datetime as dt
import gzip
import re
from collections import deque
from decimal import Decimal

from scan_backup import rows

ap = argparse.ArgumentParser()
ap.add_argument("backup_copy")
ap.add_argument("csv_file")
ap.add_argument("sql_file")
ap.add_argument("--from-id", type=int, required=True)
a = ap.parse_args()


def key(t, m, v, i, p, e):
    return (t, int(m), Decimal(v), Decimal(i), Decimal(p), int(e))


silver = {1: deque(), 2: deque(), 3: deque()}
with gzip.open(a.csv_file, "rt", encoding="utf-8", newline="") as f:
    r = csv.reader(f)
    assert next(r) == ["recorded_at", "meter", "voltage", "current", "power", "energy_wh"]
    csv_rows = [key(*row) for row in r]
for row in csv_rows:
    silver[row[1]].append(row)
print(f"silver rows in csv: {len(csv_rows):,}")

problems = []
prev = {}  # meter -> last silver row
for v in rows(a.backup_copy):
    if int(v[0]) < a.from_id:
        continue
    k = key(v[9], v[1], v[2], v[3], v[4], v[5])
    m = k[1]
    t = dt.datetime.strptime(k[0], "%Y-%m-%d %H:%M:%S.%f")
    q = silver[m]
    if q and q[0] == k:
        q.popleft()
        if m in prev:
            pt, pvip = prev[m]
            if k[2:5] == pvip and t - pt < dt.timedelta(seconds=60):
                problems.append(("needless silver row", k))
        prev[m] = (t, k[2:5])
    else:
        if m not in prev:
            problems.append(("first reading of the meter missing", k))
        else:
            pt, pvip = prev[m]
            if k[2:5] != pvip:
                problems.append(("changed reading missing", k))
            elif t - pt >= dt.timedelta(seconds=60):
                problems.append(("heartbeat missing", k))
    if len(problems) > 20:
        break
left = sum(len(q) for q in silver.values())
check1 = left == 0
print(f"1. every silver row found in the backup, in order: {'PASS' if check1 else f'FAIL ({left} not found)'}")
print(f"2+3. repeats only skipped, changes and heartbeats all kept, no needless rows: "
      f"{'PASS' if not problems else 'FAIL'}")
for p in problems[:20]:
    print("     ", p)

pat = re.compile(r"\('([^']+)',(\d+),([\d.]+),([\d.]+),([\d.]+),(\d+)\)")
n = 0
ok = True
with gzip.open(a.sql_file, "rt", encoding="utf-8") as f:
    for line in f:
        for mt in pat.finditer(line):
            if n >= len(csv_rows) or key(*mt.groups()) != csv_rows[n]:
                ok = False
            n += 1
check4 = ok and n == len(csv_rows)
print(f"4. .sql.gz has the same {n:,} rows as the .csv.gz: {'PASS' if check4 else 'FAIL'}")
print("\nALL PASSED" if check1 and not problems and check4 else "\nFAILED")
