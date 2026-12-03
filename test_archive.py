#!/usr/bin/env python3
"""Test pzem_archive.py on the Pi against the TEST databases and a fake Google Drive (the folder test/fake_drive,
used by rclone exactly like a cloud remote). The test fills the test tables with made-up days and months using
the test admin login, then runs pzem_archive.py as the service will (its own archive login, --today to pretend a
date), and checks the files, archive_log, the partitions and the drops. Touches no real data.

    venv/bin/python test_archive.py      (after: sudo python3 setup_db.py test; needs pyarrow and ./rclone)

Runs (keep_days = 3: today and the 2 days before stay on the SD card):
  1  today 10 Dec, first run: partitions made from the oldest row; 5, 7, 8, 9 Dec and Oct, Nov archived;
     5 Dec, 6 Dec (empty), 7 Dec dropped
  2  same day again: nothing new, nothing re-uploaded
  3  late rows came into 8 Dec and November, today 11 Dec: both archived again with the new rows, 8 Dec dropped
  4  late rows into 9 Dec, today 12 Dec, but the upload fails (rclone broken): 9 Dec must NOT be dropped
  5  same day, upload works again: 9 Dec archived again and dropped
"""
import configparser
import csv
import datetime as dt
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from decimal import Decimal

import pymysql
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
TEST_DIR = os.path.join(HERE, "test")
ARCHIVE_INI = os.path.join(TEST_DIR, "archive.ini")


def ini(path):
    cfg = configparser.ConfigParser(interpolation=None)
    if not cfg.read(path):
        sys.exit(f"{path} missing: run  sudo python3 setup_db.py test  first")
    return cfg


ADMIN = ini(os.path.join(TEST_DIR, "admin.ini"))["db"]
CFG = ini(ARCHIVE_INI)
BRONZE, SILVER, LOG = CFG["db"]["bronze_table"], CFG["db"]["silver_table"], CFG["db"]["log_table"]
DRIVE, WORK = CFG["archive"]["remote"], CFG["archive"]["work_dir"]
if "test" not in BRONZE or not os.path.abspath(DRIVE).startswith(TEST_DIR):
    sys.exit("refusing: archive.ini does not point at the test databases and test/fake_drive")


def db():
    return pymysql.connect(host=ADMIN["host"], user=ADMIN["user"], password=ADMIN["password"], autocommit=True)


def sql(statement, args=None, many=False):
    with db() as c, c.cursor() as cur:
        (cur.executemany if many else cur.execute)(statement, args)
        return cur.fetchall()


def parts(table):
    schema, name = table.split(".")
    return [r[0] for r in sql("SELECT partition_name FROM information_schema.partitions WHERE table_schema = %s "
                              "AND table_name = %s ORDER BY partition_ordinal_position", (schema, name))]


def reset():
    for t in (BRONZE, SILVER):
        sql(f"TRUNCATE TABLE {t}")
        sql(f"ALTER TABLE {t} PARTITION BY RANGE COLUMNS (recorded_at) "
            f"(PARTITION pfuture VALUES LESS THAN (MAXVALUE))")
    sql(f"DELETE FROM {LOG}")
    for d in (DRIVE, WORK):
        shutil.rmtree(d, ignore_errors=True)


def bronze_rows(times):
    return [(t, m, Decimal(f"{220 + k % 30}.{k % 10}"), Decimal(f"{k % 40}.{k % 1000:03d}"),
             Decimal(f"{k * 7 % 9000}.{k % 10}"), 1000 + k, Decimal(f"{49 + k % 3}.{k % 10}"),
             Decimal(f"0.{k % 100:02d}"), k % 2) for k, (t, m) in enumerate(times)]


def add_bronze(times):
    sql(f"INSERT INTO {BRONZE} (recorded_at, meter, voltage, current, power, energy_wh, frequency, pf, alarm) "
        f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", bronze_rows(times), many=True)


def add_silver(times):
    sql(f"INSERT INTO {SILVER} (recorded_at, meter, voltage, current, power, energy_wh) "
        f"VALUES (%s, %s, %s, %s, %s, %s)", [r[:6] for r in bronze_rows(times)], many=True)


def day_times(day, n_per_meter, meters=(1, 2, 3)):
    start = dt.datetime.combine(day, dt.time())
    step = 86400 / n_per_meter
    return [(start + dt.timedelta(seconds=i * step, milliseconds=m * 7 + i % 1000), m)
            for i in range(n_per_meter) for m in meters]


def month_times(first, n):
    return [(dt.datetime.combine(first, dt.time()) + dt.timedelta(hours=i * 5, milliseconds=i), 1 + i % 3)
            for i in range(n)]


def archive(today, config=ARCHIVE_INI):
    done = subprocess.run([sys.executable, os.path.join(HERE, "pzem_archive.py"), "--config", config,
                           "--today", today], capture_output=True, text=True)
    print("    | " + done.stdout.strip().replace("\n", "\n    | "))
    if done.stderr.strip():
        print("    ! " + done.stderr.strip().replace("\n", "\n    ! "))
    return done.returncode


def log_rows():
    return {(r[0], r[1]): r[2:] for r in sql(
        f"SELECT layer, period, rows_total, dropped_at IS NOT NULL, csv_md5, parquet_md5, csv_path, parquet_path "
        f"FROM {LOG}")}


def md5(path):
    return hashlib.md5(open(path, "rb").read()).hexdigest()


def files(layer, period):
    y, m = period[:4], period[5:7]
    sub = f"{layer}/{y}/{m}" if layer == "bronze" else f"{layer}/{y}"
    base = f"pzem_{layer}_{period}"
    return {k: os.path.join(DRIVE, top, sub, base + ext) for k, top, ext in (
        ("csv", "csvFile", ".csv.gz"), ("parquet", "parquet", ".parquet"),
        ("json_csv", "csvFile", ".json"), ("json_parquet", "parquet", ".json"))}


def table_rows(table, cols, start, end):
    return sql(f"SELECT {cols} FROM {table} WHERE recorded_at >= %s AND recorded_at < %s ORDER BY id",
               (start, end))


def fmt(v):
    if isinstance(v, dt.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S.") + "%03d" % (v.microsecond // 1000)
    return str(v)


BRONZE_COLS = "id, recorded_at, meter, voltage, current, power, energy_wh, frequency, pf, alarm"
SILVER_COLS = "id, recorded_at, meter, voltage, current, power, energy_wh"
failures = []


def check(what, ok):
    print(("  PASS  " if ok else "  FAIL  ") + what)
    if not ok:
        failures.append(what)


def check_archived(layer, period, expected):
    """The files of one period hold exactly expected (rows as the database gives them), and agree with the log."""
    f = files(layer, period)
    if not all(os.path.exists(p) for p in f.values()):
        check(f"{layer} {period}: all 4 files in fake_drive", False)
        return
    with gzip.open(f["csv"], "rt", encoding="utf-8", newline="") as g:
        got_csv = list(csv.reader(g))
    want_csv = [[fmt(v) for v in r] for r in expected]
    cols = [c.strip() for c in (BRONZE_COLS if layer == "bronze" else SILVER_COLS).split(",")]
    tbl = pq.read_table(f["parquet"])
    got_pq = [tuple(r[c] for c in cols) for r in tbl.to_pylist()]
    note = json.load(open(f["json_csv"]))
    logged = log_rows().get((layer, period))
    check(f"{layer} {period}: csv.gz = header + the {len(expected)} rows, exactly",
          got_csv[0] == cols and got_csv[1:] == want_csv)
    check(f"{layer} {period}: parquet = the same rows with exact types (decimal, ms timestamp)",
          got_pq == [tuple(r) for r in expected] and str(tbl.schema.field("voltage").type) == "decimal128(6, 1)"
          and str(tbl.schema.field("recorded_at").type) == "timestamp[ms]")
    check(f"{layer} {period}: json note (both copies) has rows, md5s; archive_log agrees",
          open(f["json_csv"]).read() == open(f["json_parquet"]).read()
          and note["rows_total"] == len(expected) and note["files"]["csv"]["md5"] == md5(f["csv"])
          and note["files"]["parquet"]["md5"] == md5(f["parquet"]) and logged is not None
          and logged[0] == len(expected) and logged[2] == md5(f["csv"]) and logged[3] == md5(f["parquet"]))


def day(s):
    return dt.date.fromisoformat(s)


def bronze_day(d):
    return table_rows(BRONZE, BRONZE_COLS, d, d + dt.timedelta(days=1))


# ================================================================== run 1 ====
print("\n=== Run 1: today 10 Dec, first run\n")
reset()
for d in ("2026-12-05", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10"):
    add_bronze(day_times(day(d), 400))
add_bronze([(dt.datetime(2026, 12, 8, 23, 59, 59, 999000), 1), (dt.datetime(2026, 12, 9, 0, 0, 0), 1)])
add_silver(month_times(dt.date(2026, 10, 1), 60) + month_times(dt.date(2026, 11, 1), 90)
           + month_times(dt.date(2026, 12, 1), 30))
expect = {d: bronze_day(day(d)) for d in ("2026-12-05", "2026-12-07", "2026-12-08", "2026-12-09")}
expect_silver = {"2026-10": table_rows(SILVER, SILVER_COLS, "2026-10-01", "2026-11-01"),
                 "2026-11": table_rows(SILVER, SILVER_COLS, "2026-11-01", "2026-12-01")}
rc = archive("2026-12-10")
check("exit status 0", rc == 0)
check("bronze partitions: 8-13 Dec + pfuture (5, 6, 7 Dec dropped; 3 days ahead)",
      parts(BRONZE) == [f"p202612{d:02d}" for d in range(8, 14)] + ["pfuture"])
check("silver partitions: Oct, Nov, Dec, Jan, Feb + pfuture (never dropped)",
      parts(SILVER) == ["p202610", "p202611", "p202612", "p202701", "p202702", "pfuture"])
for d, rows in expect.items():
    check_archived("bronze", d, rows)
for m, rows in expect_silver.items():
    check_archived("silver", m, rows)
logs = log_rows()
check("archive_log: bronze 5, 7, 8, 9 Dec and silver Oct, Nov; nothing else",
      sorted(logs) == [("bronze", "2026-12-05"), ("bronze", "2026-12-07"), ("bronze", "2026-12-08"),
                       ("bronze", "2026-12-09"), ("silver", "2026-10"), ("silver", "2026-11")])
check("archive_log: 5 and 7 Dec marked dropped, 8 and 9 Dec not",
      [logs[("bronze", d)][1] for d in ("2026-12-05", "2026-12-07", "2026-12-08", "2026-12-09")] == [1, 1, 0, 0])
check("no files for 6 Dec (empty), 10 Dec (today) or December silver (not finished)",
      not any(os.path.exists(files(l, p)["csv"]) for l, p in
              (("bronze", "2026-12-06"), ("bronze", "2026-12-10"), ("silver", "2026-12"))))
def times_in(period):
    with gzip.open(files("bronze", period)["csv"], "rt", encoding="utf-8") as g:
        return {r[1] for r in list(csv.reader(g))[1:]}


t8, t9 = times_in("2026-12-08"), times_in("2026-12-09")
check("23:59:59.999 is in the 8 Dec file, 00:00:00.000 in the 9 Dec file (and not the other way round)",
      "2026-12-08 23:59:59.999" in t8 and "2026-12-09 00:00:00.000" in t9
      and "2026-12-09 00:00:00.000" not in t8 and "2026-12-08 23:59:59.999" not in t9)
check("8, 9, 10 Dec still on the SD card with all their rows",
      [len(bronze_day(day(d))) for d in ("2026-12-08", "2026-12-09", "2026-12-10")] == [1201, 1201, 1200])
check("work folder left empty", [n for n in os.listdir(WORK) if n != ".lock"] == [])

# ================================================================== run 2 ====
print("\n=== Run 2: same day again\n")
stamps = {p: os.stat(p).st_mtime_ns for p in (os.path.join(r, n) for r, _, ns in os.walk(DRIVE) for n in ns)}
before = log_rows()
rc = archive("2026-12-10")
after = {p: os.stat(p).st_mtime_ns for p in (os.path.join(r, n) for r, _, ns in os.walk(DRIVE) for n in ns)}
check("exit status 0, nothing uploaded again, archive_log unchanged", rc == 0 and after == stamps
      and log_rows() == before)

# ================================================================== run 3 ====
print("\n=== Run 3: late rows in 8 Dec and November, today 11 Dec\n")
add_bronze([(dt.datetime(2026, 12, 8, 12, 0, 0, k * 1000), 2) for k in range(5)])
add_silver([(dt.datetime(2026, 11, 30, 23, 0, 0, k * 1000), 3) for k in range(2)])
late8 = bronze_day(day("2026-12-08"))
late_nov = table_rows(SILVER, SILVER_COLS, "2026-11-01", "2026-12-01")
expect10 = bronze_day(day("2026-12-10"))
rc = archive("2026-12-11")
check("exit status 0", rc == 0)
check_archived("bronze", "2026-12-08", late8)
check_archived("silver", "2026-11", late_nov)
check_archived("bronze", "2026-12-10", expect10)
check("8 Dec re-archived with 1206 rows, then dropped; 9 Dec kept",
      log_rows()[("bronze", "2026-12-08")][:2] == (1206, 1) and "p20261208" not in parts(BRONZE)
      and "p20261209" in parts(BRONZE) and parts(BRONZE)[-2] == "p20261214")

# ================================================================== run 4 ====
print("\n=== Run 4: late rows in 9 Dec, today 12 Dec, upload broken\n")
add_bronze([(dt.datetime(2026, 12, 9, 6, 0, 0, k * 1000), 3) for k in range(3)])
broken = configparser.ConfigParser(interpolation=None)
broken.read(ARCHIVE_INI)
broken["archive"]["rclone"] = "/bin/false"
tmp = tempfile.mkdtemp(prefix="pzem_archive_test_")
broken_ini = os.path.join(tmp, "archive.ini")
with open(broken_ini, "w") as f:
    broken.write(f)
os.chmod(broken_ini, 0o600)
rc = archive("2026-12-12", broken_ini)
shutil.rmtree(tmp)
check("exit status 1 (it failed and says so)", rc == 1)
check("9 Dec NOT dropped: its 1204 rows differ from the 1201 that were uploaded",
      "p20261209" in parts(BRONZE) and len(bronze_day(day("2026-12-09"))) == 1204
      and log_rows()[("bronze", "2026-12-09")][:2] == (1201, 0))
check("partitions ahead still made (up to 15 Dec)", parts(BRONZE)[-2] == "p20261215")

# ================================================================== run 5 ====
print("\n=== Run 5: same day, upload works again\n")
late9 = bronze_day(day("2026-12-09"))
expect11 = bronze_day(day("2026-12-11"))
rc = archive("2026-12-12")
check("exit status 0", rc == 0)
check_archived("bronze", "2026-12-09", late9)
check("9 Dec archived with 1204 rows and dropped; 10, 11, 12 Dec kept",
      log_rows()[("bronze", "2026-12-09")][:2] == (1204, 1)
      and parts(BRONZE)[:3] == ["p20261210", "p20261211", "p20261212"])
check("11 Dec had no rows: no file, no log", not expect11 and ("bronze", "2026-12-11") not in log_rows())

print("\n=== --status\n")
done = subprocess.run([sys.executable, os.path.join(HERE, "pzem_archive.py"), "--config", ARCHIVE_INI,
                       "--status"], capture_output=True, text=True)
print(done.stdout)
check("--status works", done.returncode == 0 and "archive_log" in done.stdout)

reset()
print("\n%s\n" % ("ALL PASSED" if not failures else f"{len(failures)} FAILED: " + "; ".join(failures)))
sys.exit(1 if failures else 0)
