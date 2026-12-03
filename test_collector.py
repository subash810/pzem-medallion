#!/usr/bin/env python3
"""Test pzem_collector.py on the Pi against the TEST databases (pzem_test_bronze, pzem_test_silver): fake meters
answer through a fake serial port, the collector writes with its own login (test/collector.ini), and the test
reads the tables back with the test admin login (test/admin.ini). Touches no real meter, no myapp, no prod table.

    python3 test_collector.py          (after: sudo python3 setup_db.py test)

Scenario 1, database up: runs of repeats, a corrupted reply and a bad CRC, a second meter.
Scenario 2, heartbeat: a meter whose values never change still gets a silver row every HEARTBEAT seconds.
Scenario 3, database down at first (wrong password): rows go to a spool file, loaded into both tables later.
"""
import configparser
import os
import shutil
import signal
import struct
import sys
import tempfile
import threading
import time
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
TEST_DIR = os.path.join(HERE, "test")


# ------------------------------------------------------------ fake meter ----
def crc16(data):
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if crc & 1 else crc >> 1
    return struct.pack("<H", crc)


def reply(v, i, p, e, f=49.9, pf=0.93, alarm=False, addr=1):
    ci, cp = round(i * 1000), round(p * 10)
    regs = [round(v * 10), ci & 0xFFFF, ci >> 16, cp & 0xFFFF, cp >> 16, e & 0xFFFF, e >> 16,
            round(f * 10), round(pf * 100), 0xFFFF if alarm else 0]
    body = bytes([addr, 0x04, 20]) + struct.pack(">10H", *regs)
    return body + crc16(body)


SCRIPTS, DONE, LAST, SERVED, BAD = {}, {}, {}, {}, set()


class FakeSerial:
    def __init__(self, port, *args, **kwargs):
        if port not in SCRIPTS:
            raise OSError(2, f"No such file or directory: {port}")
        self.port = port

    def reset_input_buffer(self):
        pass

    def write(self, data):
        assert data == bytes.fromhex("01 04 00 00 00 0A 70 0D"), data.hex(" ")

    def read(self, n):
        if SCRIPTS[self.port]:
            r = SCRIPTS[self.port].pop(0)
        else:
            DONE[self.port].set()
            time.sleep(0.005)
            r = LAST[self.port]  # keeps repeating the last reply, like a meter whose values do not change
        if r not in BAD:
            SERVED[self.port] += 1
        return r

    def close(self):
        pass


serial_mod = types.ModuleType("serial")
serial_mod.Serial = FakeSerial
serial_mod.SerialException = OSError
sys.modules["serial"] = serial_mod

import pymysql  # noqa: E402
import pzem_collector as P  # noqa: E402


# ------------------------------------------------------------------- db ----
def ini(role):
    cfg = configparser.ConfigParser(interpolation=None)
    path = os.path.join(TEST_DIR, role + ".ini")
    if not cfg.read(path):
        sys.exit(f"{path} missing: run  sudo python3 setup_db.py test  first")
    return path, cfg["db"]


ADMIN_PATH, ADMIN = ini("admin")
COLL_PATH, COLL = ini("collector")
BRONZE, SILVER = COLL["bronze_table"], COLL["silver_table"]
if "test" not in BRONZE or "test" not in SILVER:
    sys.exit("refusing: collector.ini does not point at the test databases")


def admin():
    return pymysql.connect(host=ADMIN["host"], user=ADMIN["user"], password=ADMIN["password"], autocommit=True)


def empty_tables():
    with admin() as c, c.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {BRONZE}")
        cur.execute(f"TRUNCATE TABLE {SILVER}")


def fetch(table, cols):
    with admin() as c, c.cursor() as cur:
        cur.execute(f"SELECT {cols} FROM {table} ORDER BY id")
        return cur.fetchall()


# ---------------------------------------------------------------- runner ----
def run(scripts, db_down_for=None, steady_for=0.3, interval=0.02, heartbeat=60):
    """Run P.main() on the fake ports until every script is read (plus steady_for seconds of the last reply)."""
    empty_tables()
    tmp = tempfile.mkdtemp(prefix="pzem_collector_test_")
    synced = os.path.join(tmp, "synced")
    open(synced, "w").close()
    bad_ini = os.path.join(tmp, "bad.ini")
    with open(bad_ini, "w") as f:
        f.write(f"[db]\nhost = localhost\nuser = {COLL['user']}\npassword = wrong-on-purpose\n"
                f"database = {COLL['database']}\nbronze_table = {BRONZE}\nsilver_table = {SILVER}\n")
    P.INI = bad_ini if db_down_for else COLL_PATH
    P.CLOCK_SYNCED, P.SPOOL_DIR = synced, os.path.join(tmp, "spool")
    P.FLUSH_EVERY, P.SPOOL_EVERY, P.HEARTBEAT = 0.4, 0.3, heartbeat
    for d in (SCRIPTS, DONE, LAST, SERVED):
        d.clear()
    for port, replies in scripts.items():
        SCRIPTS[port] = list(replies)
        DONE[port] = threading.Event()
        LAST[port] = replies[-1]
        SERVED[port] = 0
    spooled = []

    def driver():
        for ev in DONE.values():
            ev.wait(10)
        time.sleep(steady_for)
        if db_down_for:
            time.sleep(db_down_for)  # long enough for the writer to spool the readings
            spooled.extend(os.listdir(P.SPOOL_DIR) if os.path.isdir(P.SPOOL_DIR) else [])
            P.INI = COLL_PATH        # the database is "back"
            time.sleep(1.5)          # the next save loads the spool file
        signal.raise_signal(signal.SIGINT)

    threading.Thread(target=driver, daemon=True).start()
    sys.argv = [sys.argv[0], str(interval)] + [f"{m}={port}" for m, port in enumerate(scripts, 1)]
    P.main()
    left = os.listdir(P.SPOOL_DIR) if os.path.isdir(P.SPOOL_DIR) else []
    shutil.rmtree(tmp, ignore_errors=True)
    bronze = fetch(BRONZE, "recorded_at, meter, voltage, current, power, energy_wh, frequency, pf, alarm")
    silver = fetch(SILVER, "recorded_at, meter, voltage, current, power, energy_wh")
    return bronze, silver, spooled, left


failures = []


def check(what, ok):
    print(("  PASS  " if ok else "  FAIL  ") + what)
    if not ok:
        failures.append(what)


def vip(rows):
    return [(float(r[2]), float(r[3]), float(r[4]), r[5]) for r in rows]


# ------------------------------------------------------------ scenario 1 ----
print("\n=== Scenario 1: database up\n")
corrupt = reply(217.0, 33.683, 6834.0, 796389, pf=39.7)
bad_crc = reply(217.0, 33.683, 6834.0, 796389)[:-1] + b"\x00"
BAD.update({corrupt, bad_crc})
m1 = ([reply(209.3, 36.277, 7097.4, 796384)] + [reply(209.3, 36.277, 7097.4, 796385)] * 2
      + [reply(211.7, 35.367, 6922.5, 796386)] * 2 + [reply(211.7, 35.367, 6922.5, 796387)]
      + [reply(211.7, 35.367, 6922.5, 796388)]
      + [reply(217.0, 33.683, 6834.0, 796388)] + [reply(217.0, 33.683, 6834.0, 796389)] * 2
      + [corrupt, bad_crc]
      + [reply(217.1, 33.683, 6834.0, 796390, alarm=True)]
      + [reply(217.0, 33.683, 6834.0, 796390)] * 3)
m2 = [reply(230.0, 0.0, 0.0, 18)] * 6 + [reply(230.1, 0.0, 0.0, 18)] * 2 + [reply(230.1, 0.512, 110.0, 18, pf=0.5)]
bronze, silver, _, left = run({"FAKE1": m1, "FAKE2": m2})
b1, b2 = [r for r in bronze if r[1] == 1], [r for r in bronze if r[1] == 2]
s1, s2 = [r for r in silver if r[1] == 1], [r for r in silver if r[1] == 2]
print(f"\n  bronze: {len(b1)} + {len(b2)} rows, silver: {len(s1)} + {len(s2)} rows\n")
check(f"bronze holds every valid reply (meter 1: {SERVED['FAKE1']}, meter 2: {SERVED['FAKE2']}), none of the 2 bad",
      len(b1) == SERVED["FAKE1"] and len(b2) == SERVED["FAKE2"])
check("bronze starts with the script exactly, repeats included (first 7 of meter 1)",
      vip(b1[:7]) == [(209.3, 36.277, 7097.4, 796384), (209.3, 36.277, 7097.4, 796385),
                      (209.3, 36.277, 7097.4, 796385), (211.7, 35.367, 6922.5, 796386),
                      (211.7, 35.367, 6922.5, 796386), (211.7, 35.367, 6922.5, 796387),
                      (211.7, 35.367, 6922.5, 796388)])
check("bronze keeps frequency, pf and alarm (217.1 V row has alarm 1, meter 2's last has pf 0.50)",
      [r[8] for r in b1 if float(r[2]) == 217.1] == [1] and float(b2[8][7]) == 0.5 and float(b1[0][6]) == 49.9)
check("corrupted (PF 39.7) and bad-CRC replies are in neither table",
      all(float(r[7]) <= 1 for r in bronze))
check("silver meter 1: 5 rows, the first of each run",
      vip(s1) == [(209.3, 36.277, 7097.4, 796384), (211.7, 35.367, 6922.5, 796386),
                  (217.0, 33.683, 6834.0, 796388), (217.1, 33.683, 6834.0, 796390),
                  (217.0, 33.683, 6834.0, 796390)])
check("silver meter 2: 3 rows", [(v, i, p) for v, i, p, _ in vip(s2)] ==
      [(230.0, 0.0, 0.0), (230.1, 0.0, 0.0), (230.1, 0.512, 110.0)])
check("every silver row is also in bronze, same time and values",
      set((r[0], r[1]) + tuple(vip([r])[0]) for r in silver) <=
      set((r[0], r[1]) + tuple(vip([r])[0]) for r in bronze))
check("times have milliseconds and go forward per meter",
      all(a[0] <= b[0] for rs in (b1, b2) for a, b in zip(rs, rs[1:]))
      and any(r[0].microsecond for r in bronze))
check("no spool file left", left == [])

# ------------------------------------------------------------ scenario 2 ----
print("\n=== Scenario 2: heartbeat (HEARTBEAT = 0.5 s for the test, 60 s in real use)\n")
bronze, silver, _, left = run({"FAKE1": [reply(231.0, 1.0, 200.0, 50)]}, steady_for=2.2, heartbeat=0.5)
gaps = [(b[0] - a[0]).total_seconds() for a, b in zip(silver, silver[1:])]
print(f"  bronze {len(bronze)} rows, silver {len(silver)} rows, gaps between silver rows: "
      + ", ".join(f"{g:.2f}" for g in gaps) + "\n")
check("a steady meter: 1 first row + a heartbeat about every 0.5 s", 4 <= len(silver) <= 7)
check("heartbeat gaps are at least 0.5 s and not much more", gaps and all(0.5 <= g < 0.6 for g in gaps))
check("bronze still holds every reading", len(bronze) == SERVED["FAKE1"] and len(bronze) > 50)

# ------------------------------------------------------------ scenario 3 ----
print("\n=== Scenario 3: database down at first (wrong password), back later\n")
bronze, silver, spooled, left = run({"FAKE1": m1}, db_down_for=1.0)
print(f"\n  spool files while down: {spooled}\n")
check("while down, the readings went to a spool file", any(n.endswith(".csv") for n in spooled))
check("once back: bronze has every valid reply", len(bronze) == SERVED["FAKE1"])
check("once back: silver has the same 5 rows as scenario 1", vip(silver) == vip(s1))
check("spool files deleted after loading", [n for n in left if n.endswith(".csv")] == [])

empty_tables()
print("\n%s\n" % ("ALL PASSED" if not failures else f"{len(failures)} FAILED: " + "; ".join(failures)))
sys.exit(1 if failures else 0)
