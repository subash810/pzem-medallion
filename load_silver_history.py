#!/usr/bin/env python3
"""Put the silver history (made on the PC) into pzem_silver.readings, in time order, so the ids follow time
(the pages list rows by id, newest first).

    sudo python3 load_silver_history.py history/silver_history_2026-11-12_to_2026-12-03.sql.gz \\
                                        history/silver_gap_2026-12-03.sql.gz
    python3 load_silver_history.py --test FILES...   # the same on pzem_test_silver with the test admin login
                                                     # (test/admin.ini): no sudo, no service stop / start

  1. pzem_silver.readings_new: same table, with its own partition for November (p202611)
  2. the history files go into readings_new (pzem-collector keeps running meanwhile)
  3. pzem-collector is stopped (it saves its buffer first)
  4. the rows it saved since 15:05 are copied after the history, in time order
  5. readings_new becomes readings; the old table is dropped (its rows are all in the new one)
  6. pzem-collector is started again, also if anything above failed
Nothing in myapp, pzem_bronze or the PC backup is touched. Stops at the first problem, before the swap.
"""
import configparser
import os
import subprocess
import sys
import tempfile

TEST = "--test" in sys.argv
DB = "pzem_test_silver" if TEST else "pzem_silver"
MARIADB = ["mariadb"]  # as root over the unix socket (sudo); --test: the test admin login
if TEST:
    _a = configparser.ConfigParser(interpolation=None)
    _a.read(os.path.join(os.path.dirname(os.path.abspath(__file__)), "test", "admin.ini"))
    _fd, _opt = tempfile.mkstemp(prefix="pzem-load-")
    os.write(_fd, f"[client]\nuser={_a['db']['user']}\npassword={_a['db']['password']}\n".encode())
    os.close(_fd)
    MARIADB = ["mariadb", f"--defaults-extra-file={_opt}"]


def systemctl(action):
    if TEST:
        print(f"(test: systemctl {action} pzem-collector skipped)")
        return
    subprocess.run(["systemctl", action, "pzem-collector"], check=True)


def sql(statement, db=DB):
    done = subprocess.run(MARIADB + ["--batch", "-N", db], input=statement, text=True, capture_output=True)
    if done.returncode:
        sys.exit("MariaDB refused:\n" + done.stderr.strip())
    return done.stdout.strip()


def load(path):
    """Pipe one .sql.gz into readings_new (its INSERTs name `readings`)."""
    zcat = subprocess.Popen(["zcat", path], stdout=subprocess.PIPE)
    sed = subprocess.Popen(["sed", "s/^INSERT INTO `readings` /INSERT INTO `readings_new` /"], stdin=zcat.stdout,
                           stdout=subprocess.PIPE)
    zcat.stdout.close()
    db = subprocess.run(MARIADB + [DB], stdin=sed.stdout, capture_output=True, text=True)
    if zcat.wait() or sed.wait() or db.returncode:
        sys.exit(f"loading {path} failed: {db.stderr.strip()}")


def rows_in(path):
    out = subprocess.run(f"zcat '{path}' | grep -c \"^('\"", shell=True, capture_output=True, text=True)
    return int(out.stdout.strip())


def main():
    if os.geteuid() != 0 and not TEST:
        sys.exit("run it with sudo")
    files = [a for a in sys.argv[1:] if a != "--test"]
    if not files or not all(os.path.isfile(f) for f in files):
        sys.exit("usage: sudo python3 load_silver_history.py FILE.sql.gz ...")
    if sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '{DB}' "
           f"AND table_name IN ('readings_new', 'readings_before_history')") != "0":
        sys.exit("readings_new or readings_before_history already exists: was this already run?")
    expected = sum(rows_in(f) for f in files)
    print(f"history rows in the files: {expected:,}")

    sql("CREATE TABLE readings_new LIKE readings")
    # November gets its own partition, split off the first one (p202612; pfuture on an empty test table)
    first, bound = sql(f"SELECT partition_name, partition_description FROM information_schema.partitions "
                       f"WHERE table_schema = '{DB}' AND table_name = 'readings_new' "
                       f"ORDER BY partition_ordinal_position LIMIT 1").split("\t")
    if first != "p202611":
        sql(f"ALTER TABLE readings_new REORGANIZE PARTITION `{first}` INTO ("
            f"PARTITION p202611 VALUES LESS THAN ('2026-12-01 00:00:00'), "
            f"PARTITION `{first}` VALUES LESS THAN ({bound}))")
    for f in files:
        print(f"loading {f} ...", flush=True)
        load(f)
    got = int(sql("SELECT COUNT(*) FROM readings_new"))
    if got != expected:
        sql("DROP TABLE readings_new")
        sys.exit(f"readings_new has {got:,} rows, the files {expected:,}: dropped it, nothing changed")
    print(f"history loaded: {got:,} rows")

    print("stopping pzem-collector (it saves its buffer first) ...", flush=True)
    systemctl("stop")
    try:
        live = int(sql("SELECT COUNT(*) FROM readings"))
        newest_history = sql("SELECT MAX(recorded_at) FROM readings_new")
        oldest_live = sql("SELECT MIN(recorded_at) FROM readings")
        if live and oldest_live <= newest_history:
            sys.exit(f"live rows start {oldest_live}, before the history ends {newest_history}: nothing swapped")
        sql("INSERT INTO readings_new (recorded_at, meter, voltage, current, power, energy_wh) "
            "SELECT recorded_at, meter, voltage, current, power, energy_wh FROM readings ORDER BY recorded_at, id")
        total = int(sql("SELECT COUNT(*) FROM readings_new"))
        if total != got + live:
            sys.exit(f"readings_new has {total:,} rows, expected {got + live:,}: nothing swapped")
        sql("RENAME TABLE readings TO readings_before_history, readings_new TO readings")
        sql("DROP TABLE readings_before_history")
        print(f"swapped: {DB}.readings now holds {total:,} rows ({got:,} history + {live:,} since 15:05)")
    finally:
        systemctl("start")
        print("pzem-collector:", subprocess.run(["systemctl", "is-active", "pzem-collector"],
                                                capture_output=True, text=True).stdout.strip())
    print(sql("SELECT partition_name, table_rows FROM information_schema.partitions "
              f"WHERE table_schema = '{DB}' AND table_name = 'readings' ORDER BY partition_ordinal_position"))
    print(sql("SELECT meter, COUNT(*), MIN(recorded_at), MAX(recorded_at) FROM readings GROUP BY meter"))
    if TEST:
        os.remove(_opt)


if __name__ == "__main__":
    main()
