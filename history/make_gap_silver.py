#!/usr/bin/env python3
"""Silver rows for today's gap between the PC backup (ends 10:46) and pzem-collector (starts 15:05), from the two
copies taken off the Pi:
  pi_gap_pzem_readings_after_backup.csv.gz   every reading, 10:46-11:51 (pzem_read.py)
  pi_gap_pzem_readings_nodup.csv.gz          changed readings only, until 15:05 (pzem_read_nonduplicate.py)
Same rule as make_silver.py, continuing from each meter's last silver row of the history file, per meter in time
order. The no-repeats rows already lack the repeats, so heartbeats inside that stretch cannot be recreated: a
steady meter there has a row only when something changed (the page draws over gaps up to 5 min).

    python make_gap_silver.py silver_history_....csv.gz
Writes silver_gap_2026-12-03.sql.gz / .csv.gz (same format as the history file).
"""
import csv
import datetime as dt
import gzip
import sys
from decimal import Decimal

HEARTBEAT = dt.timedelta(seconds=60)
LIMITS = {"voltage": 400, "current": 120, "power": 30000, "energy_wh": 10_000_000}


def when(s):
    return dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S.%f")


def read(path):
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        yield from csv.DictReader(f)


last, last_at = {}, {}
history_end = None
for r in read(sys.argv[1]):  # the history file: each meter's last silver row
    m = int(r["meter"])
    last[m] = (Decimal(r["voltage"]), Decimal(r["current"]), Decimal(r["power"]))
    last_at[m] = when(r["recorded_at"])
    history_end = max(history_end or r["recorded_at"], r["recorded_at"])

gap = [dict(r, source="raw") for r in read("pi_gap_pzem_readings_after_backup.csv.gz")]
gap += [dict(r, source="nodup") for r in read("pi_gap_pzem_readings_nodup.csv.gz")]
gap.sort(key=lambda r: (int(r["meter"]), r["recorded_at"]))
assert all(r["recorded_at"] > history_end for r in gap), "gap rows must be newer than the history file"
dupes = sum(1 for a, b in zip(gap, gap[1:]) if (a["meter"], a["recorded_at"]) == (b["meter"], b["recorded_at"]))
assert dupes == 0, f"{dupes} readings appear in both copies"

kept, counts = [], {}
for r in gap:
    m = int(r["meter"])
    if any(float(r[k]) > lim for k, lim in LIMITS.items()):
        continue
    vip, at = (Decimal(r["voltage"]), Decimal(r["current"]), Decimal(r["power"])), when(r["recorded_at"])
    c = counts.setdefault((m, r["source"]), [0, 0])
    c[0] += 1
    if m in last and vip == last[m] and at - last_at[m] < HEARTBEAT:
        continue
    last[m], last_at[m] = vip, at
    c[1] += 1
    kept.append((r["recorded_at"], m, r["voltage"], r["current"], r["power"], r["energy_wh"]))
kept.sort()

with gzip.open("silver_gap_2026-12-03.csv.gz", "wt", encoding="utf-8", newline="") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["recorded_at", "meter", "voltage", "current", "power", "energy_wh"])
    w.writerows(kept)
with gzip.open("silver_gap_2026-12-03.sql.gz", "wt", encoding="utf-8") as f:
    f.write("-- PZEM silver rows for 3 Dec 10:46-15:05, made by make_gap_silver.py.\nSET NAMES utf8mb4;\n"
            "SET autocommit=0;\n")
    for i in range(0, len(kept), 1000):
        f.write("INSERT INTO `readings` (`recorded_at`, `meter`, `voltage`, `current`, `power`, `energy_wh`) "
                "VALUES\n" + ",\n".join(f"('{t}',{m},{v},{c},{p},{e})" for t, m, v, c, p, e in kept[i:i + 1000])
                + ";\n")
    f.write("COMMIT;\n")
for (m, src), (n, k) in sorted(counts.items()):
    print(f"meter {m} {src:<5}: {n:>6,} readings -> {k:>6,} silver")
print(f"silver rows: {len(kept):,}, from {kept[0][0]} to {kept[-1][0]}; history ended {history_end}")
