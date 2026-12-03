#!/usr/bin/env python3
"""Per-meter overview of a pzem_readings dump (.sql.gz, one row per line): first / last reading, rows, rows whose
time goes backwards (clock jumps), and readings with impossible values (as pzem_collector.py's LIMITS).

    python scan_backup.py backup_copy.sql.gz
"""
import gzip
import sys

LIMITS = {"voltage": 400, "current": 120, "power": 30000, "energy_wh": 10_000_000, "frequency": 999.9, "pf": 1}
COLS = ("id", "meter", "voltage", "current", "power", "energy_wh", "frequency", "pf", "alarm", "recorded_at")


def rows(path):
    """(id, meter, voltage, current, power, energy_wh, frequency, pf, alarm, recorded_at) as strings."""
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            if line.startswith("("):
                body = line.rstrip("\n").rstrip(",;")
                assert body.startswith("(") and body.endswith(")"), line[:120]
                v = body[1:-1].split(",")
                assert len(v) == 10, line[:120]
                v[9] = v[9].strip("'")
                yield v


def implausible(v):
    return [k for k, i in (("voltage", 2), ("current", 3), ("power", 4), ("energy_wh", 5), ("frequency", 6),
                           ("pf", 7)) if float(v[i]) > LIMITS[k]]


if __name__ == "__main__":
    stats, last_id, total = {}, 0, 0
    for v in rows(sys.argv[1]):
        total += 1
        rid, m, t = int(v[0]), int(v[1]), v[9]
        assert rid > last_id, ("ids not increasing", rid, last_id)
        last_id = rid
        s = stats.setdefault(m, {"n": 0, "first": t, "first_id": rid, "last": t, "back": 0, "bad": 0, "bad_eg": None,
                                 "prev": t})
        s["n"] += 1
        if t < s["prev"]:
            s["back"] += 1
        s["prev"] = t
        s["last"] = max(s["last"], t)
        if implausible(v):
            s["bad"] += 1
            s["bad_eg"] = s["bad_eg"] or (t, implausible(v), v[2:9])
    print(f"rows {total:,}, last id {last_id}")
    for m in sorted(stats):
        s = stats[m]
        print(f"meter {m}: {s['n']:>10,} rows  first {s['first']} (id {s['first_id']})  last {s['last']}  "
              f"time going back {s['back']}x  impossible values {s['bad']}" + (f"  e.g. {s['bad_eg']}" if s['bad'] else ""))
