#!/usr/bin/env python3
"""Nightly archiver of the PZEM medallion databases (run by pzem-archive.timer, about 00:20).

Each run, in this order:
  1. Partitions ahead: splits new day partitions (bronze, pYYYYMMDD) and month partitions (silver, pYYYYMM) off
     pfuture, bronze_ahead_days / silver_ahead_months ahead, so every day / month has its own partition.
  2. Bronze: every finished day (before today) not archived yet, or whose row count changed since it was archived
     (e.g. a spool file loaded late), is exported to .csv.gz and .parquet, uploaded with rclone, and checked
     (the cloud copy's MD5 must equal the local file's, the file's rows must equal the partition's). Only then a row
     goes into archive_log.
  3. Silver: the same for every finished month (from the 2nd of the next month on). Silver is never dropped.
  4. Drop: bronze days older than keep_days (today counts as one) are dropped from the SD card, only when
     archive_log says they were uploaded and checked AND a fresh count still equals what was uploaded.
     An empty day (collector off) has nothing to lose and is dropped without a file.

Cloud layout (remote = gdrive:pzem in prod, a plain folder in tests; rclone makes the folders):
  csvFile/bronze/YYYY/MM/pzem_bronze_YYYY-MM-DD.csv.gz   parquet/bronze/YYYY/MM/pzem_bronze_YYYY-MM-DD.parquet
  csvFile/silver/YYYY/pzem_silver_YYYY-MM.csv.gz         parquet/silver/YYYY/pzem_silver_YYYY-MM.parquet
  each with a .json note next to it: rows (total, per meter), first/last time, columns, MD5s, when, which host.

Usage: pzem_archive.py --config archive.ini [--today YYYY-MM-DD] [--status]
  --today   pretend it is that day (tests); also skips the wait for the system clock
  --status  print partitions, their rows and what archive_log says, change nothing
Times are local Pi time (Asia/Kolkata), as recorded_at stores them; files keep them as they are (no offset).
Exit status 0 = everything done, 1 = something failed (it is logged; the next run tries again).
"""
import argparse
import configparser
import csv
import datetime as dt
import fcntl
import gzip
import hashlib
import json
import logging
import os
import re
import socket
import subprocess
import sys
import time

log = logging.getLogger("pzem_archive")

CLOCK_SYNCED = "/run/systemd/timesync/synchronized"
CLOCK_WAIT = 900          # seconds to wait for the clock at boot before giving up this run
MAX_BACK_DAYS = 62        # first run on a table holding old rows: older rows share the first partition
BATCH = 100_000           # rows per parquet row group / per fetch
EPOCH = dt.datetime(1970, 1, 1)
TIMEZONE = "Asia/Kolkata (local Pi time, stored without offset)"

LAYERS = {
    "bronze": {
        "columns": ["id", "recorded_at", "meter", "voltage", "current", "power", "energy_wh", "frequency", "pf",
                    "alarm"],
        "types": {"voltage": (6, 1), "current": (8, 3), "power": (9, 1), "frequency": (4, 1), "pf": (3, 2)},
    },
    "silver": {
        "columns": ["id", "recorded_at", "meter", "voltage", "current", "power", "energy_wh"],
        "types": {"voltage": (6, 1), "current": (8, 3), "power": (9, 1)},
    },
}


class Failed(Exception):
    """A step failed in a way that is already explained in the message; the run goes on with the next item."""


# ---------------------------------------------------------------- config ----
def load_config(path):
    cfg = configparser.ConfigParser(interpolation=None)
    if not cfg.read(path):
        sys.exit(f"ERROR: {path} not found or not readable")
    for section, keys in {"db": ("user", "password", "bronze_table", "silver_table", "log_table"),
                          "archive": ("remote", "rclone", "work_dir", "keep_days")}.items():
        missing = [k for k in keys if not cfg.get(section, k, fallback="")]
        if missing:
            sys.exit(f"ERROR: {path} [{section}] is missing: {', '.join(missing)}")
    for k in ("bronze_table", "silver_table", "log_table"):
        if not re.fullmatch(r"\w+\.\w+", cfg["db"][k]):
            sys.exit(f"ERROR: {path} [db] {k} must look like database.table")
    return cfg


def q(name):
    """database.table -> `database`.`table`"""
    return ".".join(f"`{part}`" for part in name.split("."))


# --------------------------------------------------------------------- db ----
def connect(cfg):
    import pymysql
    d = cfg["db"]
    try:
        return pymysql.connect(host=d.get("host", "localhost"), user=d["user"], password=d["password"],
                               database=d.get("database") or None, autocommit=True, connect_timeout=10,
                               read_timeout=3600, write_timeout=600)
    except pymysql.err.OperationalError as exc:
        sys.exit(f"ERROR: cannot log in to MariaDB as {d['user']}: {exc}")


def query(conn, sql, args=None):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def partitions(conn, table):
    """[(name, rows estimate)] of table in order, pfuture last."""
    schema, name = table.split(".")
    return query(conn, "SELECT partition_name, table_rows FROM information_schema.partitions "
                       "WHERE table_schema = %s AND table_name = %s ORDER BY partition_ordinal_position",
                 (schema, name))


def count(conn, table, part):
    """(total rows, {meter: rows}, first recorded_at, last recorded_at) of one partition."""
    rows = query(conn, f"SELECT meter, COUNT(*), MIN(recorded_at), MAX(recorded_at) "
                       f"FROM {q(table)} PARTITION (`{part}`) GROUP BY meter ORDER BY meter")
    per_meter = {str(m): n for m, n, _, _ in rows}
    first = min((r[2] for r in rows), default=None)
    last = max((r[3] for r in rows), default=None)
    return sum(per_meter.values()), per_meter, first, last


# ------------------------------------------------------------- periods ----
def day_name(day):
    return "p" + day.strftime("%Y%m%d")


def month_name(month):
    return "p" + month.strftime("%Y%m")


def next_month(month):
    return (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)


def parse_part(layer, name):
    """The day (bronze) or first day of the month (silver) of a partition name, or None (pfuture, others)."""
    try:
        if layer == "bronze" and re.fullmatch(r"p\d{8}", name):
            return dt.datetime.strptime(name[1:], "%Y%m%d").date()
        if layer == "silver" and re.fullmatch(r"p\d{6}", name):
            return dt.datetime.strptime(name[1:], "%Y%m").date()
    except ValueError:
        pass
    return None


def period_of(layer, start):
    return start.isoformat() if layer == "bronze" else start.strftime("%Y-%m")


def period_end(layer, start):
    return start + dt.timedelta(days=1) if layer == "bronze" else next_month(start)


# ---------------------------------------------------------- partitions ----
def ensure_partitions(conn, layer, table, today, ahead):
    """Split partitions off pfuture up to `ahead` days (bronze) / months (silver) after today."""
    parts = partitions(conn, table)
    names = [p for p, _ in parts]
    if "pfuture" not in names:
        raise Failed(f"{table} has no pfuture partition: was it made by setup_db.py?")
    starts = [s for s in (parse_part(layer, n) for n in names) if s]
    if layer == "bronze":
        end = today + dt.timedelta(days=ahead)
        step = lambda d: d + dt.timedelta(days=1)  # noqa: E731
        name_of = day_name
    else:
        end = today.replace(day=1)
        for _ in range(ahead):
            end = next_month(end)
        step, name_of = next_month, month_name

    if starts:
        start = step(max(starts))
    else:
        # first run: begin at the oldest row already waiting in pfuture (the collector may have run before this)
        oldest = query(conn, f"SELECT MIN(recorded_at) FROM {q(table)} PARTITION (pfuture)")[0][0]
        start = min(today, oldest.date()) if oldest else today
        if layer == "silver":
            start = start.replace(day=1)
        elif start < today - dt.timedelta(days=MAX_BACK_DAYS):
            log.warning("%s: rows from %s on, older than %d days: they share the first day partition",
                        table, start, MAX_BACK_DAYS)
            start = today - dt.timedelta(days=MAX_BACK_DAYS)
    new = []
    while start <= end:
        new.append(start)
        start = step(start)
    if not new:
        return
    defs = ", ".join(f"PARTITION `{name_of(s)}` VALUES LESS THAN ('{period_end(layer, s)} 00:00:00')" for s in new)
    try:
        query(conn, f"ALTER TABLE {q(table)} REORGANIZE PARTITION pfuture INTO "
                    f"({defs}, PARTITION pfuture VALUES LESS THAN (MAXVALUE))")
    except Exception as exc:
        raise Failed(f"cannot add partitions to {table}: {exc}")
    log.info("%s: added partitions %s .. %s", table, name_of(new[0]), name_of(new[-1]))


# --------------------------------------------------------------- export ----
def md5_of(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def text(value):
    if isinstance(value, dt.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.") + "%03d" % (value.microsecond // 1000)
    return str(value)


def export(conn, layer, table, part, csv_path, parquet_path):
    """Write the partition to csv_path (.csv.gz) and parquet_path in one consistent read.
    Returns (total, per_meter, first, last) as counted in that same read."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pymysql.cursors

    spec = LAYERS[layer]
    cols = spec["columns"]
    fields = []
    for c in cols:
        if c == "id":
            t = pa.uint64()
        elif c == "recorded_at":
            t = pa.timestamp("ms")
        elif c == "meter":
            t = pa.uint8()
        elif c == "energy_wh":
            t = pa.uint32()
        elif c == "alarm":
            t = pa.int8()
        else:
            t = pa.decimal128(*spec["types"][c])
        fields.append(pa.field(c, t, nullable=False))
    schema = pa.schema(fields, metadata={"source": f"{table} PARTITION {part}", "timezone": TIMEZONE})

    query(conn, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    query(conn, "START TRANSACTION WITH CONSISTENT SNAPSHOT")
    try:
        total, per_meter, first, last = count(conn, table, part)
        written = 0
        with gzip.open(csv_path, "wt", newline="", encoding="utf-8") as gz, \
                pq.ParquetWriter(parquet_path, schema, compression="zstd") as pw:
            out = csv.writer(gz, lineterminator="\n")
            out.writerow(cols)
            with conn.cursor(pymysql.cursors.SSCursor) as cur:
                cur.execute(f"SELECT {', '.join('`%s`' % c for c in cols)} FROM {q(table)} PARTITION (`{part}`) "
                            f"ORDER BY id")
                while True:
                    rows = cur.fetchmany(BATCH)
                    if not rows:
                        break
                    out.writerows([text(v) for v in r] for r in rows)
                    columns = list(zip(*rows))
                    arrays = []
                    for i, c in enumerate(cols):
                        values = columns[i]
                        if c == "recorded_at":
                            values = [(v - EPOCH) // dt.timedelta(milliseconds=1) for v in values]
                        arrays.append(pa.array(values, type=schema.field(c).type))
                    pw.write_batch(pa.record_batch(arrays, schema=schema))
                    written += len(rows)
        query(conn, "COMMIT")
    except Exception:
        query(conn, "ROLLBACK")
        raise
    if written != total:
        raise Failed(f"{table} {part}: counted {total} rows but exported {written}")
    return total, per_meter, first, last


def check_files(csv_path, parquet_path, total):
    """Read both files back: each must hold exactly total rows."""
    import pyarrow.parquet as pq
    with gzip.open(csv_path, "rt", encoding="utf-8") as f:
        csv_rows = sum(1 for _ in f) - 1  # minus the header
    parquet_rows = pq.ParquetFile(parquet_path).metadata.num_rows
    if csv_rows != total or parquet_rows != total:
        raise Failed(f"files hold {csv_rows} (csv) / {parquet_rows} (parquet) rows, the partition {total}")


# --------------------------------------------------------------- rclone ----
class Cloud:
    def __init__(self, cfg):
        a = cfg["archive"]
        self.remote = a["remote"].rstrip("/")
        self.cmd = [a["rclone"]]
        conf = a.get("rclone_config", "")
        if conf and os.path.exists(conf):
            self.cmd += ["--config", conf]
        self.cmd += ["--retries", "3", "--low-level-retries", "10"]

    def path(self, rel):
        return f"{self.remote}/{rel}"

    def run(self, *args, timeout=3600):
        try:
            done = subprocess.run(self.cmd + list(args), capture_output=True, text=True, timeout=timeout)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise Failed(f"rclone {args[0]} failed: {exc}")
        if done.returncode:
            raise Failed(f"rclone {args[0]} failed ({done.returncode}): {done.stderr.strip()[-500:]}")
        return done.stdout

    def upload(self, local, rel, md5):
        """Copy local to rel and check the cloud copy's MD5. Returns the full remote path."""
        dest = self.path(rel)
        self.run("copyto", "--checksum", local, dest)
        # list the file's folder, only that name: much faster on Google Drive than md5sum of a file path
        folder, _, name = dest.rpartition("/")
        listed = self.run("md5sum", "--max-depth", "1", "--include", "/" + name, folder).split()
        if not listed or listed[0].lower() != md5:
            raise Failed(f"uploaded {dest} but its MD5 in the cloud is {listed[:1]}, not {md5}")
        return dest


# -------------------------------------------------------------- archive ----
def files_for(layer, start):
    p = period_of(layer, start)
    sub = f"{layer}/{start:%Y}/{start:%m}" if layer == "bronze" else f"{layer}/{start:%Y}"
    base = f"pzem_{layer}_{p}"
    return (f"csvFile/{sub}/{base}.csv.gz", f"parquet/{sub}/{base}.parquet",
            f"csvFile/{sub}/{base}.json", f"parquet/{sub}/{base}.json")


def logged(conn, log_table, layer, period):
    rows = query(conn, f"SELECT rows_total, dropped_at FROM {q(log_table)} WHERE layer = %s AND period = %s",
                 (layer, period))
    return rows[0] if rows else None


def archive_one(conn, cfg, cloud, layer, table, part, start):
    """Export, upload, check and log one partition."""
    a, log_table = cfg["archive"], cfg["db"]["log_table"]
    period = period_of(layer, start)
    csv_rel, pq_rel, json_csv_rel, json_pq_rel = files_for(layer, start)
    work = a["work_dir"]
    os.makedirs(work, exist_ok=True)
    local_csv = os.path.join(work, os.path.basename(csv_rel))
    local_pq = os.path.join(work, os.path.basename(pq_rel))
    local_json = os.path.join(work, os.path.basename(json_csv_rel))
    try:
        t0 = time.monotonic()
        total, per_meter, first, last = export(conn, layer, table, part, local_csv, local_pq)
        check_files(local_csv, local_pq, total)
        csv_md5, pq_md5 = md5_of(local_csv), md5_of(local_pq)
        csv_bytes, pq_bytes = os.path.getsize(local_csv), os.path.getsize(local_pq)
        csv_dest = cloud.upload(local_csv, csv_rel, csv_md5)
        pq_dest = cloud.upload(local_pq, pq_rel, pq_md5)
        note = {
            "layer": layer, "period": period, "table": table, "partition": part,
            "rows_total": total, "rows_per_meter": per_meter,
            "first_at": text(first) if first else None, "last_at": text(last) if last else None,
            "columns": LAYERS[layer]["columns"], "timezone": TIMEZONE,
            "files": {"csv": {"path": csv_dest, "md5": csv_md5, "bytes": csv_bytes},
                      "parquet": {"path": pq_dest, "md5": pq_md5, "bytes": pq_bytes}},
            "created_at": dt.datetime.now().isoformat(timespec="seconds"), "host": socket.gethostname(),
            "made_by": "pzem_archive.py",
        }
        with open(local_json, "w", encoding="utf-8") as f:
            json.dump(note, f, indent=2)
            f.write("\n")
        json_md5 = md5_of(local_json)
        cloud.upload(local_json, json_csv_rel, json_md5)
        cloud.upload(local_json, json_pq_rel, json_md5)
        query(conn, f"INSERT INTO {q(log_table)} (layer, period, partition_name, rows_total, rows_per_meter, "
                    f"first_at, last_at, csv_path, csv_md5, csv_bytes, parquet_path, parquet_md5, parquet_bytes, "
                    f"uploaded_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()) "
                    f"ON DUPLICATE KEY UPDATE partition_name = VALUES(partition_name), "
                    f"rows_total = VALUES(rows_total), rows_per_meter = VALUES(rows_per_meter), "
                    f"first_at = VALUES(first_at), last_at = VALUES(last_at), csv_path = VALUES(csv_path), "
                    f"csv_md5 = VALUES(csv_md5), csv_bytes = VALUES(csv_bytes), "
                    f"parquet_path = VALUES(parquet_path), parquet_md5 = VALUES(parquet_md5), "
                    f"parquet_bytes = VALUES(parquet_bytes), uploaded_at = NOW(), dropped_at = NULL",
              (layer, period, part, total, json.dumps(per_meter), first, last, csv_dest, csv_md5, csv_bytes,
               pq_dest, pq_md5, pq_bytes))
        log.info("%s %s: %d rows uploaded and checked (csv.gz %.1f MB, parquet %.1f MB, %.0f s)", layer, period,
                 total, csv_bytes / 2**20, pq_bytes / 2**20, time.monotonic() - t0)
    finally:
        for p in (local_csv, local_pq, local_json):
            try:
                os.remove(p)
            except FileNotFoundError:
                pass


def archive_layer(conn, cfg, cloud, layer, today):
    """Archive every finished partition of layer that is new or changed. Returns the number of failures."""
    table = cfg["db"][f"{layer}_table"]
    errors = 0
    for part, _ in partitions(conn, table):
        start = parse_part(layer, part)
        if not start:
            continue
        # finished: bronze days before today; silver months once the 2nd of the next month has come
        if (layer == "bronze" and start >= today) or \
                (layer == "silver" and next_month(start) + dt.timedelta(days=1) > today):
            continue
        period = period_of(layer, start)
        try:
            total = count(conn, table, part)[0]
            done = logged(conn, cfg["db"]["log_table"], layer, period)
            if total == 0 or (done and done[0] == total):
                continue
            if done:
                log.warning("%s %s: now %d rows, %d when archived (rows came in late): archiving it again",
                            layer, period, total, done[0])
            archive_one(conn, cfg, cloud, layer, table, part, start)
        except Failed as exc:
            log.error("%s %s: %s; not archived, the next run tries again", layer, period, exc)
            errors += 1
        except Exception as exc:
            log.error("%s %s: %s: %s; not archived, the next run tries again", layer, period,
                      type(exc).__name__, exc)
            errors += 1
    return errors


def drop_old(conn, cfg, today):
    """Drop bronze days older than keep_days that are safely archived (or empty). Returns failures."""
    table, log_table = cfg["db"]["bronze_table"], cfg["db"]["log_table"]
    keep = int(cfg["archive"]["keep_days"])
    oldest_kept = today - dt.timedelta(days=keep - 1)
    errors = 0
    for part, _ in partitions(conn, table):
        start = parse_part("bronze", part)
        if not start or start >= oldest_kept:
            continue
        period = period_of("bronze", start)
        total = count(conn, table, part)[0]  # fresh count, right before the drop
        done = logged(conn, log_table, "bronze", period)
        if total and not (done and done[0] == total):
            log.error("bronze %s: %d rows, archive_log says %s: not dropped (not archived, or changed since)",
                      period, total, f"{done[0]} rows" if done else "nothing")
            errors += 1
            continue
        try:
            query(conn, f"ALTER TABLE {q(table)} DROP PARTITION `{part}`")
        except Exception as exc:
            log.error("bronze %s: cannot drop partition %s: %s", period, part, exc)
            errors += 1
            continue
        if done:
            query(conn, f"UPDATE {q(log_table)} SET dropped_at = NOW() WHERE layer = 'bronze' AND period = %s",
                  (period,))
        log.info("bronze %s: dropped partition %s from the SD card (%d rows, %s)", period, part, total,
                 "archived" if total else "empty")
    return errors


def status(conn, cfg):
    log_table = cfg["db"]["log_table"]
    for layer in ("bronze", "silver"):
        table = cfg["db"][f"{layer}_table"]
        print(f"{table}:")
        for part, _ in partitions(conn, table):
            total = count(conn, table, part)[0]
            start = parse_part(layer, part)
            done = logged(conn, log_table, layer, period_of(layer, start)) if start else None
            print(f"  {part:<10} {total:>10} rows   archive_log: "
                  f"{f'{done[0]} rows uploaded' if done else '-'}")
    print(f"{log_table}:")
    for row in query(conn, f"SELECT layer, period, rows_total, uploaded_at, dropped_at, csv_path "
                           f"FROM {q(log_table)} ORDER BY layer, period"):
        print("  " + "  ".join(str(v) for v in row))


def wait_for_clock():
    """The Pi has no RTC: never decide what is 'old' before the clock is set from a time server."""
    deadline = time.monotonic() + CLOCK_WAIT
    while not os.path.exists(CLOCK_SYNCED):
        if time.monotonic() >= deadline:
            return False
        time.sleep(10)
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--config", default="/etc/pzem_medallion/archive.ini")
    ap.add_argument("--today", help="YYYY-MM-DD, for tests")
    ap.add_argument("--status", action="store_true")
    args = ap.parse_args()
    fmt = "%(levelname)s: %(message)s" if os.environ.get("INVOCATION_ID") else "%(asctime)s %(levelname)s: %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt, datefmt="%H:%M:%S", stream=sys.stdout)

    cfg = load_config(args.config)
    conn = connect(cfg)
    if args.status:
        status(conn, cfg)
        return 0

    if args.today:
        today = dt.date.fromisoformat(args.today)
    else:
        if not wait_for_clock():
            log.error("system clock not set from a time server after %d min: nothing done, the next run tries "
                      "again", CLOCK_WAIT // 60)
            return 1
        today = dt.date.today()

    work = cfg["archive"]["work_dir"]
    os.makedirs(work, exist_ok=True)
    lock = open(os.path.join(work, ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log.info("another pzem_archive.py is running: nothing done")
        return 0

    a = cfg["archive"]
    errors = 0
    for layer, ahead in (("bronze", int(a.get("bronze_ahead_days", "3"))),
                         ("silver", int(a.get("silver_ahead_months", "2")))):
        try:
            ensure_partitions(conn, layer, cfg["db"][f"{layer}_table"], today, ahead)
        except Failed as exc:
            log.error("%s", exc)
            errors += 1
    cloud = Cloud(cfg)
    errors += archive_layer(conn, cfg, cloud, "bronze", today)
    errors += archive_layer(conn, cfg, cloud, "silver", today)
    errors += drop_old(conn, cfg, today)
    log.info("done for %s: %s", today, f"{errors} problem(s), see above" if errors else "all good")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
