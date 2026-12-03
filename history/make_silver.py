#!/usr/bin/env python3
"""Make the SILVER history file from a copy of the pzem_readings backup (the backup itself is never opened).

    python make_silver.py backup_copy.sql.gz --from-id 1266742

Silver rule, exactly as pzem_collector.py applies it while reading, here applied to the saved readings of each
meter in the order they were saved (row id):
  - a meter's first reading from the start is silver;
  - after that a reading is silver when its voltage, current or power differs from that meter's last silver
    reading, or when 60 s or more have passed since that meter's last silver reading (heartbeat);
  - readings with impossible values (pzem_collector.py's LIMITS) are skipped (the scan found none).
Only rows from --from-id on are used (the first reading of meter 3: from there all 3 meters are in the data).

Writes, next to the input:
  silver_history_<first day>_to_<last day>.sql.gz   INSERT INTO `readings` (recorded_at, meter, voltage, current,
                                                     power, energy_wh) ..., 1000 rows per INSERT, no ids (MariaDB
                                                     gives them when loaded), for pzem_silver
  silver_history_<...>.csv.gz                        the same rows as CSV, to look at
  silver_history_<...>_report.txt                   rows per day and meter: all readings, silver, repeats skipped
"""
import argparse
import csv
import datetime as dt
import gzip
import os
from decimal import Decimal

from scan_backup import implausible, rows

HEARTBEAT = dt.timedelta(seconds=60)
BATCH = 1000


def when(s):
    return dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S.%f")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("backup_copy")
    ap.add_argument("--from-id", type=int, required=True)
    a = ap.parse_args()
    folder = os.path.dirname(os.path.abspath(a.backup_copy))

    last = {}          # meter -> (voltage, current, power) of its last silver reading
    last_at = {}       # meter -> recorded_at of its last silver reading
    days = {}          # (day, meter) -> [all, silver]
    tmp_sql, tmp_csv = os.path.join(folder, "silver.sql.gz.tmp"), os.path.join(folder, "silver.csv.gz.tmp")
    total = kept = bad = 0
    first_t = last_t = None
    batch = []
    with gzip.open(tmp_sql, "wt", encoding="utf-8") as sql, gzip.open(tmp_csv, "wt", encoding="utf-8",
                                                                         newline="") as cf:
        out = csv.writer(cf, lineterminator="\n")
        out.writerow(["recorded_at", "meter", "voltage", "current", "power", "energy_wh"])
        sql.write("-- PZEM silver history, made by make_silver.py from a copy of the pzem_readings backup.\n"
                  "-- Load into pzem_silver (ids are given by MariaDB).\n"
                  "SET NAMES utf8mb4;\nSET autocommit=0;\n")

        def flush():
            if batch:
                sql.write("INSERT INTO `readings` (`recorded_at`, `meter`, `voltage`, `current`, `power`, "
                          "`energy_wh`) VALUES\n" + ",\n".join(batch) + ";\n")
                batch.clear()

        for v in rows(a.backup_copy):
            if int(v[0]) < a.from_id:
                continue
            total += 1
            if implausible(v):
                bad += 1
                continue
            m, t = int(v[1]), v[9]
            vip = (Decimal(v[2]), Decimal(v[3]), Decimal(v[4]))
            at = when(t)
            silver = m not in last or vip != last[m] or at - last_at[m] >= HEARTBEAT
            d = days.setdefault((t[:10], m), [0, 0])
            d[0] += 1
            if not silver:
                continue
            last[m], last_at[m] = vip, at
            d[1] += 1
            kept += 1
            first_t = first_t or t
            last_t = t
            out.writerow([t, m, v[2], v[3], v[4], v[5]])
            batch.append(f"('{t}',{m},{v[2]},{v[3]},{v[4]},{v[5]})")
            if len(batch) >= BATCH:
                flush()
        flush()
        sql.write("COMMIT;\n")

    base = os.path.join(folder, f"silver_history_{first_t[:10]}_to_{last_t[:10]}")
    os.replace(tmp_sql, base + ".sql.gz")
    os.replace(tmp_csv, base + ".csv.gz")
    lines = [f"Silver history from row id {a.from_id} ({first_t}) to {last_t}",
             f"readings read {total:,}, impossible skipped {bad:,}, silver {kept:,} ({kept / total:.1%}), "
             f"repeats skipped {total - bad - kept:,}", "",
             f"{'day':<12}" + "".join(f"{'meter ' + str(m) + ' all':>16}{'silver':>10}" for m in (1, 2, 3))]
    for day in sorted({d for d, _ in days}):
        lines.append(f"{day:<12}" + "".join(f"{days.get((day, m), [0, 0])[0]:>16,}{days.get((day, m), [0, 0])[1]:>10,}"
                                             for m in (1, 2, 3)))
    open(base + "_report.txt", "w", encoding="utf-8").write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print("\nwritten:", base + ".sql.gz", base + ".csv.gz", base + "_report.txt", sep="\n  ")


if __name__ == "__main__":
    main()
