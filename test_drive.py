#!/usr/bin/env python3
"""Real Google Drive test of pzem_archive.py: the TEST databases are archived to gdrive:pzem_test (never
gdrive:pzem), then every file is downloaded back and compared with the database. Also measures a realistic full day
(3 meters, a reading every 0.3 s, ~860,000 rows) to show how much Drive space a real day takes.

    venv/bin/python test_drive.py      (after setup_db.py test and ./rclone config with the remote gdrive)

The files stay in pzem_test on Drive so you can look at them; remove them with
    ./rclone purge gdrive:pzem_test
"""
import configparser
import csv
import datetime as dt
import gzip
import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
from decimal import Decimal

import pymysql
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
TEST_DIR = os.path.join(HERE, "test")
REMOTE = "gdrive:pzem_test"
RCLONE = os.path.join(HERE, "rclone")


def ini(path):
    cfg = configparser.ConfigParser(interpolation=None)
    if not cfg.read(path):
        sys.exit(f"{path} missing: run  sudo python3 setup_db.py test  first")
    return cfg


ADMIN = ini(os.path.join(TEST_DIR, "admin.ini"))["db"]
CFG = ini(os.path.join(TEST_DIR, "archive.ini"))
BRONZE, SILVER, LOG = CFG["db"]["bronze_table"], CFG["db"]["silver_table"], CFG["db"]["log_table"]
if "test" not in BRONZE:
    sys.exit("refusing: archive.ini does not point at the test databases")
TMP = tempfile.mkdtemp(prefix="pzem_drive_test_")
CFG["archive"]["remote"] = REMOTE
CFG["archive"]["work_dir"] = os.path.join(TMP, "work")
DRIVE_INI = os.path.join(TMP, "archive.ini")
with open(os.open(DRIVE_INI, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
    CFG.write(f)


def sql(statement, args=None, many=False):
    with pymysql.connect(host=ADMIN["host"], user=ADMIN["user"], password=ADMIN["password"],
                         autocommit=True) as c, c.cursor() as cur:
        (cur.executemany if many else cur.execute)(statement, args)
        return cur.fetchall()


def reset():
    for t in (BRONZE, SILVER):
        sql(f"TRUNCATE TABLE {t}")
        sql(f"ALTER TABLE {t} PARTITION BY RANGE COLUMNS (recorded_at) "
            f"(PARTITION pfuture VALUES LESS THAN (MAXVALUE))")
    sql(f"DELETE FROM {LOG}")


def realistic_day(day):
    """3 meters read every 0.3 s; the meter refreshes once a second, so values repeat ~3 times."""
    rows, start = [], dt.datetime.combine(day, dt.time())
    rnd = random.Random(day.toordinal())
    for m in (1, 2, 3):
        e, v, i = 100000 * m, 230.0, 5.0 * m
        for k in range(288000):
            if k % 3 == 0:  # a new value once a second
                v = min(250.0, max(200.0, v + rnd.choice((-0.1, 0, 0, 0.1))))
                i = min(40.0, max(0.0, i + rnd.choice((-0.012, 0, 0.011))))
                e += rnd.random() < 0.3
            p = v * i * 0.93
            rows.append((start + dt.timedelta(milliseconds=k * 300 + m * 37), m, Decimal(f"{v:.1f}"),
                         Decimal(f"{i:.3f}"), Decimal(f"{p:.1f}"), e, Decimal("50.0"), Decimal("0.93"), 0))
    return rows


def add_bronze(rows):
    for n in range(0, len(rows), 20000):
        sql(f"INSERT INTO {BRONZE} (recorded_at, meter, voltage, current, power, energy_wh, frequency, pf, alarm) "
            f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", rows[n:n + 20000], many=True)


def rclone(*args):
    done = subprocess.run([RCLONE, *args], capture_output=True, text=True)
    return done.returncode, done.stdout


failures = []


def check(what, ok):
    print(("  PASS  " if ok else "  FAIL  ") + what)
    if not ok:
        failures.append(what)


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


BRONZE_COLS = ["id", "recorded_at", "meter", "voltage", "current", "power", "energy_wh", "frequency", "pf", "alarm"]
SILVER_COLS = BRONZE_COLS[:7]

print("\n=== Filling the test tables: 1 Dec small (300 rows), 2 Dec realistic (864,000 rows), November silver\n")
reset()
small = [(dt.datetime(2026, 12, 1, 10, 0, 0) + dt.timedelta(seconds=k), 1 + k % 3, Decimal("231.5"),
          Decimal("2.345"), Decimal("505.0"), 5000 + k, Decimal("50.1"), Decimal("0.93"), k % 2) for k in range(300)]
add_bronze(small)
add_bronze(realistic_day(dt.date(2026, 12, 2)))
sql(f"INSERT INTO {SILVER} (recorded_at, meter, voltage, current, power, energy_wh) VALUES (%s, %s, %s, %s, %s, %s)",
    [(dt.datetime(2026, 11, 1) + dt.timedelta(minutes=k * 7), 1 + k % 3, Decimal("229.9"), Decimal("1.111"),
      Decimal("240.0"), 7000 + k) for k in range(6000)], many=True)
want = {
    ("bronze", "2026-12-01"): sql(f"SELECT {', '.join(BRONZE_COLS)} FROM {BRONZE} WHERE recorded_at < '2026-12-02' "
                                  f"ORDER BY id"),
    ("bronze", "2026-12-02"): sql(f"SELECT {', '.join(BRONZE_COLS)} FROM {BRONZE} WHERE recorded_at >= '2026-12-02' "
                                  f"ORDER BY id"),
    ("silver", "2026-11"): sql(f"SELECT {', '.join(SILVER_COLS)} FROM {SILVER} ORDER BY id"),
}

print("=== Archiving to Google Drive (today = 5 Dec, so 1 and 2 Dec are archived and dropped)\n")
t0 = dt.datetime.now()
done = subprocess.run([sys.executable, os.path.join(HERE, "pzem_archive.py"), "--config", DRIVE_INI,
                       "--today", "2026-12-05"], capture_output=True, text=True)
print("    | " + done.stdout.strip().replace("\n", "\n    | "))
check(f"archiver exit status 0 ({(dt.datetime.now() - t0).seconds} s)", done.returncode == 0)

rc, listing = rclone("lsf", "-R", "--files-only", REMOTE)
names = sorted(listing.split())
print("\n  in gdrive:pzem_test:\n    " + "\n    ".join(names) + "\n")
expected = sorted(f"{top}/{layer}/{sub}/pzem_{layer}_{p}{ext}"
                  for (layer, p), sub in ((("bronze", "2026-12-01"), "2026/12"), (("bronze", "2026-12-02"), "2026/12"),
                                          (("silver", "2026-11"), "2026"))
                  for top, exts in (("csvFile", (".csv.gz", ".json")), ("parquet", (".parquet", ".json")))
                  for ext in exts)
check("Drive holds exactly the 12 expected files in the agreed folders", names == expected)

logs = {(r[0], r[1]): r[2:] for r in sql(f"SELECT layer, period, csv_path, csv_md5, parquet_path, parquet_md5, "
                                         f"csv_bytes, parquet_bytes, rows_total FROM {LOG}")}
for key, rows in want.items():
    csv_path, csv_md5, pq_path, pq_md5, csv_bytes, pq_bytes, total = logs[key]
    local_csv, local_pq = os.path.join(TMP, "back.csv.gz"), os.path.join(TMP, "back.parquet")
    ok = rclone("copyto", csv_path, local_csv)[0] == 0 and rclone("copyto", pq_path, local_pq)[0] == 0
    check(f"{key[0]} {key[1]}: downloaded back from Drive; MD5s equal archive_log",
          ok and md5(local_csv) == csv_md5 and md5(local_pq) == pq_md5)
    with gzip.open(local_csv, "rt", encoding="utf-8") as g:
        back_csv = list(csv.reader(g))
    cols = BRONZE_COLS if key[0] == "bronze" else SILVER_COLS
    back_pq = pq.read_table(local_pq).to_pylist()
    check(f"{key[0]} {key[1]}: the {total:,} rows read back from both files equal the database",
          len(back_csv) - 1 == len(rows) == total == len(back_pq)
          and [tuple(r[c] for c in cols) for r in back_pq] == [tuple(r) for r in rows]
          and back_csv[1][0] == str(rows[0][0]) and back_csv[-1][0] == str(rows[-1][0]))
    print(f"        size on Drive: csv.gz {csv_bytes / 2**20:.1f} MB, parquet {pq_bytes / 2**20:.1f} MB")

parts = [r[0] for r in sql("SELECT partition_name FROM information_schema.partitions WHERE table_schema = %s "
                           "AND table_name = 'readings' ORDER BY partition_ordinal_position", (BRONZE.split(".")[0],))]
check("1 and 2 Dec dropped from the SD card after the checks", "p20261201" not in parts and "p20261202" not in parts)

def drive_files():
    """(path, size, modified) of every file, sorted: Google Drive lists in a different order each time."""
    rc, out = rclone("lsjson", "-R", "--files-only", REMOTE)
    return sorted((f["Path"], f["Size"], f["ModTime"]) for f in json.loads(out)) if rc == 0 else None


print("\n=== Running again: nothing new must be uploaded\n")
before = drive_files()
done = subprocess.run([sys.executable, os.path.join(HERE, "pzem_archive.py"), "--config", DRIVE_INI,
                       "--today", "2026-12-05"], capture_output=True, text=True)
print("    | " + done.stdout.strip().replace("\n", "\n    | "))
check("second run: exit 0 and the Drive files unchanged (same names, sizes, times)",
      done.returncode == 0 and before is not None and drive_files() == before)

d2 = logs[("bronze", "2026-12-02")]
day_mb = (d2[4] + d2[5]) / 2**20
print(f"\n  a realistic day (864,000 rows) takes {day_mb:.1f} MB on Drive (csv.gz + parquet), "
      f"about {day_mb * 30 / 1024:.2f} GB a month")
reset()
shutil.rmtree(TMP, ignore_errors=True)
print("\n%s\n" % ("ALL PASSED" if not failures else f"{len(failures)} FAILED: " + "; ".join(failures)))
sys.exit(1 if failures else 0)
