#!/usr/bin/env python3
r"""Poll one or more PZEM-004T v3 meters (Modbus-RTU) several times a second and store every reading twice over:
all of it in BRONZE, and the useful part in SILVER. The one program that reads the meters (a serial port can be
read by one program only); built from pzem_read.py / pzem_read_nonduplicate.py, which stay as they are.

  BRONZE  pzem_bronze.readings: every valid reading, every column (recorded_at, meter, voltage, current, power,
          energy_wh, frequency, pf, alarm), exactly as the meter gave it. Daily partitions; pzem_archive.py
          exports each day to Google Drive and drops it from the SD card after a few days.
  SILVER  pzem_silver.readings: recorded_at, meter, voltage, current, power, energy_wh of the readings whose
          voltage, current or power differs from the meter's last silver reading, plus one every HEARTBEAT
          seconds while nothing changes (so a steady meter still shows it is alive). Monthly partitions, kept.

Repeats: the PZEM refreshes its values only about once a second, so polling every 0.3 s returns the same reading
3-8 times in a row; silver skips those, bronze keeps them. Energy is not compared (a running total that can tick up
by 1 Wh during a run of repeats; the next silver reading carries the new total). The first reading of each meter
after a start always goes to silver.

Flow:  PZEM 1 -> reader 1 (every interval) -\                       one transaction a minute:
       PZEM 2 -> reader 2 (every interval) ---> RAM buffer -> writer ---> every row       -> bronze
       PZEM 3 -> reader 3 (every interval) -/   (full rows,        |  ---> rows marked silver -> silver
                                                 each marked       | database down
                                                 silver or not)    v
                                 spool files on the SD card (SPOOL_DIR), loaded into both tables later

Usage: python3 pzem_collector.py [interval] METER=PORT[@ADDRESS] ...
       e.g. python3 pzem_collector.py 0.3 1=/dev/ttyAMA0 2=/dev/ttyAMA2 3=/dev/ttyAMA3
  METER     number saved with each of its readings (column meter); since 19-11-2026 each meter is on a
            different mains line
  PORT      the meter's serial port; each meter has its own, so all are read at the same time
  ADDRESS   Modbus address, default 0x01; use 0xF8 (general address) if the unit's address is unknown
  interval  seconds between readings of each meter, default 0.3
The older one-meter form still works and saves as meter 1:  python3 pzem_collector.py [port] [address] [interval]
It cannot run at the same time as pzem_read.py or pzem_read_nonduplicate.py: pzem-collector.service stops theirs.
Environment (for tests): PZEM_COLLECTOR_INI (default /etc/pzem_medallion/collector.ini), PZEM_SPOOL_DIR.

Saving (one SD-card write a minute instead of one per reading):
  - Readings collect in RAM; the writer saves them to bronze and silver in one transaction every
    FLUSH_EVERY seconds (both tables get their rows, or neither). Each row keeps the time it was read
    (recorded_at, to the millisecond: the column is DATETIME(3)), not the time it was saved.
  - Database down: the readings stay in RAM, and once they cover SPOOL_EVERY seconds they are
    written to a spool file in SPOOL_DIR. Whenever the database can be reached (every minute, and
    at start-up, e.g. after a reboot) the spool files are loaded first, oldest first, and each file
    is deleted only after the database confirmed it, so the rows stay in time order.
  - Stop (systemctl stop / restart, a clean shutdown): the buffer is saved first, to the database
    or, if it is down, to a spool file. A power cut loses what is still in RAM: up to FLUSH_EVERY
    seconds of readings, or up to SPOOL_EVERY seconds while the database is down.

Clock after a power cut: the Pi has no RTC battery, so it starts with the last time it saved (minutes
or days behind) and jumps to the right time once systemd-timesyncd reaches a time server. Until then
readings are held in RAM with their monotonic time, which never jumps, and stamped once the clock is
right; after CLOCK_WAIT seconds without a time server the clock is used as it is.

DB login and table names are read from INI ([db] host/user/password/database/bronze_table/silver_table), written
by setup_db.py. That login may only INSERT into the two tables.

Corrupted readings: a reply can pass the CRC check and still hold impossible values (3 Nov: 6080 V, PF 39.7).
Readings outside LIMITS are dropped and logged, never saved. Should MariaDB still refuse a batch, its rows are
saved one by one and only the refused ones are set aside, in a .refused file in SPOOL_DIR (never loaded again):
before, one such reading made MariaDB refuse up to 10 minutes of good readings of every meter.

Error handling: every failure prints one clear line saying what went wrong and what to check;
a problem that repeats is logged at most every WARN_EVERY seconds, plus a summary once a minute.
Problems with a serial port or the database never stop the loop: a port that cannot be opened is
tried again every OPEN_RETRY seconds while the other meters keep being read. Only a fatal problem
(bad arguments, pyserial missing, a bug) exits, with a non-zero status so systemd restarts it.
"""
import collections
import configparser
import glob
import logging
import os
import shutil
import signal
import struct
import sys
import threading
import time
import traceback

log = logging.getLogger("pzem")

# ----------------------------------------------------------------- config ----
INI = os.environ.get("PZEM_COLLECTOR_INI", "/etc/pzem_medallion/collector.ini")
BRONZE_TABLE = "pzem_bronze.readings"  # replaced by bronze_table / silver_table from INI when it has them
SILVER_TABLE = "pzem_silver.readings"
# its own folder, never pzem_read.py's (spool) or pzem_read_nonduplicate.py's (spool_nodup): other columns there.
# /var/lib/pzem is made for the service by systemd (StateDirectory=pzem)
SPOOL_DIR = os.environ.get("PZEM_SPOOL_DIR", "/var/lib/pzem/spool_medallion")
HEARTBEAT = 60         # seconds: a meter whose values do not change still gets a silver row this often
FLUSH_EVERY = 60       # seconds between database saves
SPOOL_EVERY = 600      # database down: seconds of readings kept in RAM before they go to a spool file
MIN_FREE_MB = 200      # no spool file is written when the SD card has less free space than this
MAX_PENDING = 108000   # most readings kept in RAM when they cannot be saved anywhere (3 h of three meters at 0.3 s)
SERIAL_TIMEOUT = 0.2   # seconds to wait for the meter's 25-byte reply (it normally takes 35-70 ms)
WARN_EVERY = 10        # seconds between repeated warnings about the same problem
BAD_STREAK = 3         # failed polls in a row before the meter is reported as not answering
OPEN_RETRY = 30        # seconds between tries to open a serial port that could not be opened
CLOCK_SYNCED = "/run/systemd/timesync/synchronized"  # made by systemd-timesyncd once the clock is set (gone at boot)
CLOCK_WAIT = 1800      # seconds to hold readings for that file before using the clock as it is
# A buffered row: the bronze columns, then whether it also goes to silver (1/0). Silver's columns are the first
# SILVER_N of them. Spool files hold the whole row, so both tables are filled right when a file is loaded.
BRONZE_COLUMNS = "recorded_at,meter,voltage,current,power,energy_wh,frequency,pf,alarm"
SILVER_COLUMNS = "recorded_at,meter,voltage,current,power,energy_wh"
BRONZE_N = len(BRONZE_COLUMNS.split(","))
SILVER_N = len(SILVER_COLUMNS.split(","))
COLUMNS = BRONZE_COLUMNS + ",silver"  # spool file header
SAME_IF = ("voltage", "current", "power")  # a reading equal to the meter's last silver one in all of these repeats


def insert_sql(table, columns):
    return (f"INSERT INTO {table} ({columns.replace(',', ', ')}) "
            f"VALUES ({', '.join(['%s'] * len(columns.split(',')))})")
MODBUS_EXC = {1: "illegal function", 2: "illegal register address", 3: "illegal data value",
              4: "slave device failure"}
# Highest value a real reading can have; anything above is a corrupted reply that passed the CRC check. Generous on
# purpose: real readings go past the meter's specification (frequency up to 278 Hz while the mains switches off),
# so frequency is limited only by what pzem_read.py's column holds. Every value within these limits fits its column.
LIMITS = {"voltage": 400, "current": 120, "power": 30000, "energy_wh": 10_000_000, "frequency": 999.9, "pf": 1}
GENERAL_ADDRESS = 0xF8  # any single meter answers to it, so the address in its reply is not checked


def setup_logging():
    # Under systemd the journal adds its own timestamp, so only print one when run by hand.
    fmt = "%(levelname)s: %(message)s" if os.environ.get("INVOCATION_ID") else "%(asctime)s %(levelname)s: %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt, datefmt="%H:%M:%S", stream=sys.stdout)


def parse_args(argv):
    """[(meter, port, address), ...] and the interval, from either form in the usage above."""
    args = argv[1:]
    if any("=" in a for a in args):
        interval = args.pop(0) if "=" not in args[0] else "0.3"
        specs = []
        for a in args:
            meter, _, rest = a.partition("=")
            port, _, addr = rest.partition("@")
            specs.append((meter, port, addr or "0x01"))
    else:
        specs = [("1", args[0] if args else "/dev/serial0", args[1] if len(args) > 1 else "0x01")]
        interval = args[2] if len(args) > 2 else "0.3"

    meters = []
    for meter, port, addr in specs:
        if not meter.isdigit() or not 1 <= int(meter) <= 255:
            sys.exit(f"ERROR: meter '{meter}' is not a number from 1 to 255 (use e.g. 1=/dev/ttyAMA0)")
        if not port:
            sys.exit(f"ERROR: meter {meter} has no serial port (use e.g. {meter}=/dev/ttyAMA0)")
        try:
            addr = int(addr, 0)
        except ValueError:
            sys.exit(f"ERROR: address '{addr}' is not a number (use e.g. 0x01, 1 or 0xF8)")
        if not 0 <= addr <= 0xF8:
            sys.exit(f"ERROR: address {addr} out of range (0..0xF8)")
        meters.append((int(meter), port, addr))
    if len({m for m, _, _ in meters}) < len(meters) or len({p for _, p, _ in meters}) < len(meters):
        sys.exit("ERROR: each meter needs its own number and its own serial port")
    try:
        interval = float(interval)
    except ValueError:
        sys.exit(f"ERROR: interval '{interval}' is not a number of seconds")
    if interval <= 0:
        sys.exit("ERROR: interval must be greater than 0 seconds")
    return meters, interval


# ---------------------------------------------------------------- modbus ----
def crc16(data):
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if crc & 1 else crc >> 1
    return struct.pack("<H", crc)


def reply_ok(resp, addr):
    """True for a complete, uncorrupted reply of meter addr to the read request."""
    return (len(resp) == 25 and crc16(resp[:-2]) == resp[-2:] and resp[1] == 0x04 and resp[2] == 20
            and (addr == GENERAL_ADDRESS or resp[0] == addr))


def explain_bad_reply(resp, addr):
    """Return a clear description of why a reply could not be used."""
    if len(resp) == 0:
        return ("no reply from meter (0 bytes). Check: PZEM powered (5 V + GND shared with Pi, mains on its "
                "L/N screws), TX/RX crossed (Pi TX -> PZEM RX, Pi RX -> PZEM TX), correct address")
    if len(resp) >= 5 and resp[1] & 0x80:
        code = resp[2]
        return f"meter returned Modbus error 0x{code:02X} ({MODBUS_EXC.get(code, 'unknown')})"
    if len(resp) != 25:
        return (f"short/garbled reply ({len(resp)} of 25 bytes): {resp.hex(' ')}. "
                "Usually a wiring, baud-rate (needs 9600) or electrical-noise problem")
    if crc16(resp[:-2]) != resp[-2:]:
        return f"CRC mismatch, reply corrupted: {resp.hex(' ')}. Check wiring length / noise"
    if resp[1] != 0x04:
        return f"unexpected function code 0x{resp[1]:02X} in reply: {resp.hex(' ')}"
    if resp[2] != 20:
        return f"reply says {resp[2]} data bytes instead of 20: {resp.hex(' ')}"
    if resp[0] != addr:
        return (f"reply came from address 0x{resp[0]:02X}, not 0x{addr:02X}: {resp.hex(' ')}. "
                "Is another meter wired to the same port?")
    return f"unusable reply: {resp.hex(' ')}"


def implausible(reading):
    """Why reading cannot be real (a value above LIMITS), or None for a usable reading. Checks the values reading
    has: all of them for a reading from the meter, only the saved ones for a row of a spool file."""
    over = [f"{k} {reading[k]:g} > {limit:g}" for k, limit in LIMITS.items() if k in reading and reading[k] > limit]
    return ", ".join(over) or None


def decode(resp):
    r = struct.unpack(">10H", resp[3:23])
    return {
        "voltage":   r[0] / 10,
        "current":   (r[1] | r[2] << 16) / 1000,
        "power":     (r[3] | r[4] << 16) / 10,
        "energy_wh": r[5] | r[6] << 16,
        "frequency": r[7] / 10,
        "pf":        r[8] / 100,
        "alarm":     r[9] == 0xFFFF,
    }


def stamp(t=None):
    """Local time t (default now) to the millisecond, e.g. 2026-11-02 15:04:38.123, as recorded_at stores it."""
    ms = int((time.time() if t is None else t) * 1000)
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ms // 1000)) + ".%03d" % (ms % 1000)


class Clock:
    """Turns the monotonic time a reading arrived into the wall time to save, holding readings back while
    the system clock is not set yet (see "Clock after a power cut" above). One per meter, used only by
    that meter's reader."""

    def __init__(self, meter, synced_file, wait):
        self.meter = meter
        self.synced_file = synced_file
        self.wait = wait
        self.started = time.monotonic()
        self.next_check = 0.0
        self.held = []  # (monotonic time, reading, silver) read before the clock was right, oldest first
        self.ok = os.path.exists(synced_file)
        if not self.ok:
            log.warning("meter %d: system clock not set from a time server yet (no %s): holding readings "
                        "until it is, at most %d min", meter, synced_file, wait // 60)

    def ready(self):
        """True once the clock can be trusted; while not, checks at most once a second."""
        if self.ok:
            return True
        now = time.monotonic()
        if now < self.next_check:
            return False
        self.next_check = now + 1
        if os.path.exists(self.synced_file):
            self.ok = True
            log.info("meter %d: system clock set from a time server; saving the %d readings held until now",
                     self.meter, len(self.held))
        elif now - self.started >= self.wait:
            self.ok = True
            log.warning("meter %d: system clock still not set after %d min (no time server reachable?); "
                        "using it as it is, so times may be off", self.meter, self.wait // 60)
        return self.ok

    def rows(self, read_at, reading, silver):
        """Rows ready to queue for a reading that arrived at monotonic time read_at: none while the clock is
        not right yet (the reading is held), else the held readings first, then this one."""
        if not self.ready():
            self.held.append((read_at, reading, silver))
            return []
        return self.release() + [self.row(read_at, reading, silver)]

    def release(self):
        """Rows for every held reading, stamped with the clock as it is now; empties the hold."""
        rows = [self.row(at, reading, silver) for at, reading, silver in self.held]
        self.held.clear()
        return rows

    def row(self, read_at, reading, silver):
        # wall time now, minus how long ago it was read: right even if the clock jumped in between
        return as_row(stamp(time.time() - (time.monotonic() - read_at)), reading, self.meter, silver)


def as_row(when, reading, meter, silver):
    """One reading as a buffered row: the BRONZE_COLUMNS, then 1 if it also goes to silver (COLUMNS order, as
    written to spool files). row[:BRONZE_N] is its bronze row, row[:SILVER_N] its silver row."""
    return (when, meter, reading["voltage"], reading["current"], reading["power"], reading["energy_wh"],
            reading["frequency"], reading["pf"], int(reading["alarm"]), int(silver))


def same_as(reading, last):
    """True when reading repeats last (the meter's last silver reading, None before the first)."""
    return last is not None and all(reading[k] == last[k] for k in SAME_IF)


def describe(reading):
    return ("%.1f V  %.3f A  %.1f W  %d Wh  %.1f Hz  PF %.2f%s" % (
        reading["voltage"], reading["current"], reading["power"], reading["energy_wh"],
        reading["frequency"], reading["pf"], "  ALARM" if reading["alarm"] else ""))


def open_serial(port):
    """(the open port, None), or (None, a clear reason it could not be opened)."""
    import serial  # main() checked that pyserial is installed
    try:
        return serial.Serial(port, 9600, bytesize=8, parity="N", stopbits=1, timeout=SERIAL_TIMEOUT), None
    except (OSError, serial.SerialException) as exc:
        # pyserial wraps the OS error, so classify by errno (or its text) to give a precise hint
        errno = getattr(exc, "errno", None)
        text = str(exc)
        if errno == 2 or "No such file" in text:
            return None, (f"serial port {port} does not exist. Check 'ls -l /dev/ttyAMA*' and the uart lines "
                          "(dtparam=uart0=on, dtoverlay=uart2-pi5, dtoverlay=uart3-pi5) in /boot/firmware/config.txt; "
                          "a new dtoverlay line needs a reboot")
        if errno == 13 or "Permission denied" in text:
            return None, (f"no permission to open {port}. "
                          f"Fix: sudo usermod -aG dialout {os.environ.get('USER', 'pi5')} then log out and in")
        if errno == 16 or "busy" in text.lower():
            return None, (f"{port} is busy. Another program (or a second pzem_read.py) is already using it. "
                          "pzem_read.py (pzem-read.service) reads the same ports: stop it first. "
                          "Check: sudo systemctl status pzem-read")
        return None, f"cannot open {port}: {text}"


# -------------------------------------------------------------------- db ----
def db_connect():
    """Return a live pymysql connection, or None after logging exactly why."""
    try:
        import pymysql
    except ImportError:
        log.error("pymysql not installed, readings will NOT be stored. Fix: sudo apt install python3-pymysql")
        return None

    cfg = configparser.ConfigParser()
    try:
        found = cfg.read(INI)
    except configparser.Error as exc:
        log.error("%s is not a valid INI file: %s", INI, exc)
        return None
    if not found:
        log.error("%s not found or not readable by user %s, readings will NOT be stored",
                  INI, os.environ.get("USER", "?"))
        return None
    if "db" not in cfg:
        log.error("%s has no [db] section, readings will NOT be stored", INI)
        return None
    d = cfg["db"]
    missing = [k for k in ("user", "password", "database") if not d.get(k)]
    if missing:
        log.error("%s [db] section is missing: %s", INI, ", ".join(missing))
        return None
    global BRONZE_TABLE, SILVER_TABLE
    BRONZE_TABLE = d.get("bronze_table", BRONZE_TABLE)
    SILVER_TABLE = d.get("silver_table", SILVER_TABLE)

    try:
        conn = pymysql.connect(host=d.get("host", "localhost"), user=d["user"], password=d["password"],
                               database=d["database"], autocommit=True, connect_timeout=3,
                               read_timeout=30, write_timeout=30)
        log.info("connected to MariaDB as %s@%s/%s", d["user"], d.get("host", "localhost"), d["database"])
        return conn
    except pymysql.err.OperationalError as exc:
        code = exc.args[0] if exc.args else 0
        if code == 1045:
            log.error("MariaDB refused the login for user '%s' (wrong password in %s?)", d["user"], INI)
        elif code == 1049:
            log.error("MariaDB database '%s' does not exist", d["database"])
        elif code in (2003, 2002):
            log.error("MariaDB is not reachable at %s. Is it running? Check: systemctl status mariadb",
                      d.get("host", "localhost"))
        else:
            log.error("MariaDB connect failed: %s", exc)
        return None
    except Exception as exc:
        log.error("unexpected error connecting to MariaDB: %s: %s", type(exc).__name__, exc)
        return None


def insert_rows(conn, rows):
    """Insert buffered rows in one transaction: every row into bronze, the ones marked silver into silver too
    (both tables get them, or neither). Returns "ok", "data" (MariaDB refused the rows themselves) or "error"."""
    import pymysql
    try:
        conn.begin()
        with conn.cursor() as cur:
            cur.executemany(insert_sql(BRONZE_TABLE, BRONZE_COLUMNS), [r[:BRONZE_N] for r in rows])
            silver = [r[:SILVER_N] for r in rows if r[BRONZE_N]]
            if silver:
                cur.executemany(insert_sql(SILVER_TABLE, SILVER_COLUMNS), silver)
        conn.commit()
        return "ok"
    except Exception as exc:
        code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else 0
        if code == 1146:
            log.error("table %s or %s does not exist, create them first with setup_db.py: %s",
                      BRONZE_TABLE, SILVER_TABLE, exc)
        elif code == 1142:
            log.error("DB user lacks INSERT privilege (setup_db.py grants it): %s", exc)
        elif isinstance(exc, (pymysql.err.OperationalError, pymysql.err.InterfaceError)):
            log.error("lost connection to MariaDB (%s), will reconnect at the next save", exc)
        elif isinstance(exc, (pymysql.err.DataError, pymysql.err.IntegrityError)):
            log.warning("MariaDB refused a batch of %d readings (%s); saving them one by one to find the bad ones",
                        len(rows), exc)
        else:
            log.error("DB insert failed: %s: %s", type(exc).__name__, exc)
        try:
            conn.rollback()
        except Exception:
            pass
        return "data" if isinstance(exc, (pymysql.err.DataError, pymysql.err.IntegrityError)) else "error"


def insert_each(conn, rows):
    """Insert rows one by one in one transaction: (rows MariaDB refused, the last reason), or None when the
    database failed. A refused row undoes only its own INSERTs (bronze and silver, through a savepoint), so it is in
    neither table, and the others are still saved in both."""
    import pymysql
    refused, why = [], None
    bronze_sql, silver_sql = insert_sql(BRONZE_TABLE, BRONZE_COLUMNS), insert_sql(SILVER_TABLE, SILVER_COLUMNS)
    try:
        conn.begin()
        with conn.cursor() as cur:
            for row in rows:
                cur.execute("SAVEPOINT one_row")
                try:
                    cur.execute(bronze_sql, row[:BRONZE_N])
                    if row[BRONZE_N]:
                        cur.execute(silver_sql, row[:SILVER_N])
                except (pymysql.err.DataError, pymysql.err.IntegrityError) as exc:
                    cur.execute("ROLLBACK TO SAVEPOINT one_row")
                    refused.append(row)
                    why = exc
        conn.commit()
        return refused, why
    except Exception as exc:
        log.error("saving the readings one by one failed: %s: %s; will retry at the next save",
                  type(exc).__name__, exc)
        try:
            conn.rollback()
        except Exception:
            pass
        return None


# ----------------------------------------------------------------- spool ----
def spool_files():
    """Spool files waiting to be loaded, oldest first (each name starts with the time it was written)."""
    return sorted(glob.glob(os.path.join(SPOOL_DIR, "*.csv")))


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_spool(rows, seq, ext=".csv", otherwise="stay in RAM"):
    """Write rows to a new file in SPOOL_DIR: a spool file (.csv, loaded into the database later) or readings
    MariaDB refused (.refused, only for a look by hand). Returns its path, or None after logging why it could not
    and what happens to the rows instead (otherwise)."""
    try:
        os.makedirs(SPOOL_DIR, exist_ok=True)
        free_mb = shutil.disk_usage(SPOOL_DIR).free // 2**20
        if free_mb < MIN_FREE_MB:
            log.error("only %d MB free on the SD card, no %s file written; %d readings %s",
                      free_mb, ext, len(rows), otherwise)
            return None
        path = os.path.join(SPOOL_DIR, f"{time.strftime('%Y%m%d-%H%M%S')}-{os.getpid()}-{seq:04d}{ext}")
        # written under a temporary name and renamed once complete and on the card,
        # so a power cut can never leave a half-written file that looks finished
        with open(path + ".tmp", "w") as f:
            f.write(f"# {COLUMNS}\n")
            f.writelines(",".join(str(v) for v in row) + "\n" for row in rows)
            f.flush()
            os.fsync(f.fileno())
        os.replace(path + ".tmp", path)
        fsync_dir(SPOOL_DIR)
        return path
    except OSError as exc:
        log.error("cannot write a %s file in %s: %s; %d readings %s", ext, SPOOL_DIR, exc, len(rows), otherwise)
        return None


def read_spool(path):
    """Rows of one spool file, and how many lines were not valid readings (cut off by a power cut, or values no
    meter can give)."""
    rows, bad = [], 0
    with open(path) as f:
        for line in f:
            if line.startswith("#") or not line.strip():
                continue
            try:
                when, meter, v, c, p, e, fr, pf, alarm, silver = line.rstrip("\n").split(",")
                secs, _, ms = when.partition(".")
                time.strptime(secs, "%Y-%m-%d %H:%M:%S")
                if ms and not (len(ms) == 3 and ms.isdigit()):
                    raise ValueError(when)
                if alarm not in ("0", "1") or silver not in ("0", "1"):
                    raise ValueError(line)
                row = (when, int(meter), float(v), float(c), float(p), int(e), float(fr), float(pf), int(alarm),
                       int(silver))
                if implausible(dict(zip(("voltage", "current", "power", "energy_wh", "frequency", "pf"),
                                        row[2:8]))):
                    raise ValueError(line)
                rows.append(row)
            except ValueError:
                bad += 1
    return rows, bad


def salvage_tmp_files():
    """A .tmp file left in the spool folder was cut off by a power cut: keep its complete lines."""
    for tmp in glob.glob(os.path.join(SPOOL_DIR, "*.csv.tmp")):
        try:
            os.replace(tmp, tmp[:-len(".tmp")])
            log.warning("found unfinished spool file %s (power cut while writing?), loading its complete lines",
                        os.path.basename(tmp))
        except OSError as exc:
            log.error("cannot rename unfinished spool file %s: %s", tmp, exc)


# ---------------------------------------------------------------- writer ----
class Writer:
    """Everything not saved yet, and the database link. Used only by the writer thread."""

    def __init__(self, queue, stats):
        self.queue = queue          # readings from the reader thread (a deque: safe across threads)
        self.stats = stats          # meter counters the reader keeps, reported and reset once a minute
        self.pending = []           # readings taken from the queue but not saved yet, oldest first
        self.pending_since = None   # when the oldest pending reading was taken from the queue (monotonic)
        self.conn = None
        self.seq = 0                # spool files written by this process, keeps names unique
        self.last_report = time.monotonic()

    def connect(self):
        if self.conn is not None:
            try:
                self.conn.ping(reconnect=True)  # MariaDB may have restarted since the last save
                return True
            except Exception:
                self.drop()
        self.conn = db_connect()
        return self.conn is not None

    def drop(self):
        try:
            self.conn.close()
        except Exception:
            pass
        self.conn = None

    def save(self, rows):
        """Save rows: "ok", or "error" when the database cannot be reached (nothing saved then). Should MariaDB
        refuse the batch, the rows are saved one by one and only those it refuses are set aside, so a bad
        reading never holds back the others."""
        if not self.connect():
            return "error"
        result = insert_rows(self.conn, rows)
        if result == "data":
            result = self.save_each(rows)
        if result != "ok":
            self.drop()
        return result

    def save_each(self, rows):
        done = insert_each(self.conn, rows)
        if done is None:
            return "error"
        refused, why = done
        if refused:
            self.seq += 1
            path = write_spool(refused, self.seq, ".refused", "are not kept")
            log.error("MariaDB refused %d of %d readings (%s) and saved the other %d; the refused ones are %s",
                      len(refused), len(rows), why, len(rows) - len(refused),
                      f"in {path}" if path else f"lost, the first was {refused[0]}")
        return "ok"

    def load_spool(self):
        """Load every spool file into the database, oldest first. True when none is left."""
        for path in spool_files():
            name = os.path.basename(path)
            try:
                rows, bad = read_spool(path)
            except OSError as exc:
                log.error("cannot read spool file %s: %s", name, exc)
                return False
            if bad:
                log.warning("spool file %s: skipped %d damaged or impossible lines", name, bad)
            if rows and self.save(rows) != "ok":
                return False
            try:
                os.remove(path)
            except OSError as exc:
                log.error("loaded spool file %s but cannot delete it (%s); delete it by hand "
                          "or its rows are loaded again", name, exc)
                return False
            log.info("loaded %d readings from spool file %s into the database", len(rows), name)
        return True

    def flush(self, final=False):
        while self.queue:
            self.pending.append(self.queue.popleft())
        if self.pending and self.pending_since is None:
            self.pending_since = time.monotonic()

        saved = 0
        # spool files hold older readings than anything in RAM: they go in first, so ids stay in time order
        if self.load_spool() and self.pending and self.save(self.pending) == "ok":
            saved = (len(self.pending), sum(r[BRONZE_N] for r in self.pending))
            self.pending.clear()
            self.pending_since = None

        if self.pending and (final or time.monotonic() - self.pending_since >= SPOOL_EVERY):
            self.seq += 1
            path = write_spool(self.pending, self.seq)
            if path:
                log.warning("database down: wrote %d readings to spool file %s",
                            len(self.pending), os.path.basename(path))
                self.pending.clear()
                self.pending_since = None

        if len(self.pending) > MAX_PENDING:
            drop = len(self.pending) - MAX_PENDING
            del self.pending[:drop]
            log.error("dropped the oldest %d readings: no database and no room for a spool file", drop)
        self.report(saved, final)

    def report(self, saved, final):
        """One line a minute: where the readings went, and what each meter answered."""
        with self.stats["lock"]:
            counts = {m: (s["ok"], s["dup"], s["bad"], s["last"]) for m, s in self.stats["meters"].items()}
            for s in self.stats["meters"].values():
                s["ok"] = s["dup"] = s["bad"] = 0
        now = time.monotonic()
        secs, self.last_report = now - self.last_report, now
        if not (any(ok or bad for ok, _, bad, _ in counts.values()) or saved or self.pending or final):
            return
        if saved:
            where = f"saved {saved[0]} to bronze, {saved[1]} of them to silver"
        elif self.pending and final:
            where = f"{len(self.pending)} readings could not be saved anywhere and are lost"
        elif self.pending:
            left = max(0, SPOOL_EVERY - (now - self.pending_since))
            where = f"{len(self.pending)} waiting in RAM (database down, spool file in {left / 60:.0f} min)"
        else:
            where = "nothing new to save"
        log.info("last %.0f s: %s | %s", secs, where, " | ".join(
            f"meter {m}: {ok} readings to bronze ({ok - dup} to silver, {dup} repeats not), {bad} bad replies, "
            f"{describe(last) if last else 'no valid reading'}"
            for m, (ok, dup, bad, last) in counts.items()))


def writer_loop(writer, stop, readers_done):
    """Save at once (loads spool files left from before, e.g. a reboot), then every FLUSH_EVERY seconds;
    once stopped, wait for the readers' last readings and save everything."""
    try:
        salvage_tmp_files()
    except Exception:
        log.error("checking the spool folder failed:\n%s", traceback.format_exc())
    final = False
    while True:
        try:
            writer.flush(final)
        except Exception:
            log.error("unexpected error while saving, will retry:\n%s", traceback.format_exc())
        if final:
            return
        if stop.wait(FLUSH_EVERY):
            readers_done.wait(10)
            final = True


# ------------------------------------------------------------------ main ----
def read_meter(meter, port, addr, interval, queue, stats, stop, failed):
    """Reader thread of one meter: poll it every interval until stop is set, queueing its readings.
    A port that cannot be opened is tried again every OPEN_RETRY seconds; an unexpected error stops
    the whole poller (failed) so systemd restarts it."""
    req = bytes([addr, 0x04, 0x00, 0x00, 0x00, 0x0A])  # read 10 input registers
    req += crc16(req)                                   # addr 0x01 -> 01 04 00 00 00 0A 70 0D
    mine = stats["meters"][meter]
    clock = Clock(meter, CLOCK_SYNCED, CLOCK_WAIT)
    last_silver = None    # the meter's last reading marked for silver; one the same in SAME_IF is a repeat
    last_silver_at = 0.0  # monotonic time it arrived (for the heartbeat)
    ser = None
    bad_streak = 0
    warned = False  # a warning was logged for the current run of failed polls
    last_warn = 0.0
    last_odd = 0.0  # when a corrupted reading was last logged
    try:
        logged, last_problem = 0.0, None
        while not stop.is_set():
            ser, problem = open_serial(port)
            if ser:
                if last_problem:
                    log.info("meter %d: %s is open now", meter, port)
                break
            # the same reason once, then every 10 minutes (the other meters keep being read meanwhile)
            if problem != last_problem or time.monotonic() - logged >= 600:
                log.error("meter %d: %s; trying again every %d s", meter, problem, OPEN_RETRY)
                logged, last_problem = time.monotonic(), problem
            stop.wait(OPEN_RETRY)

        next_due = time.monotonic()
        while not stop.is_set():
            try:
                ser.reset_input_buffer()
                ser.write(req)
                resp = ser.read(25)
                read_at = time.monotonic()  # the moment the reply arrived
            except Exception as exc:
                # e.g. USB adapter unplugged, port vanished
                resp = None
                with stats["lock"]:
                    mine["bad"] += 1
                if time.monotonic() - last_warn >= WARN_EVERY:
                    last_warn = time.monotonic()
                    log.error("meter %d: serial I/O error on %s: %s: %s. Will retry; if it persists check the "
                              "cable/adapter", meter, port, type(exc).__name__, exc)

            reading = decode(resp) if resp is not None and reply_ok(resp, addr) else None
            odd = implausible(reading) if reading else None
            if resp is None:
                pass
            elif odd:
                # a whole reply with a correct CRC but impossible values: rare, so every one is worth a line
                with stats["lock"]:
                    mine["bad"] += 1
                if time.monotonic() - last_odd >= WARN_EVERY:
                    last_odd = time.monotonic()
                    log.warning("meter %d on %s: dropped a corrupted reading (%s): %s", meter, port, odd,
                                resp.hex(" "))
            elif not reading:
                bad_streak += 1
                with stats["lock"]:
                    mine["bad"] += 1
                # a single missed reply only shows in the minute summary; from BAD_STREAK misses in a row
                # on it is a real problem: one line, then at most one every WARN_EVERY seconds
                if bad_streak >= BAD_STREAK and time.monotonic() - last_warn >= WARN_EVERY:
                    last_warn = time.monotonic()
                    warned = True
                    log.warning("meter %d on %s: %s (failed %d in a row)", meter, port,
                                explain_bad_reply(resp, addr), bad_streak)
            else:
                if warned:
                    log.info("meter %d is responding again after %d failed polls", meter, bad_streak)
                    warned = False
                bad_streak = 0
                # every reading goes to bronze; to silver only when it changed, or HEARTBEAT s after the last one
                silver = not same_as(reading, last_silver) or read_at - last_silver_at >= HEARTBEAT
                queue.extend(clock.rows(read_at, reading, silver))
                if silver:
                    last_silver, last_silver_at = reading, read_at
                repeat = not silver
                with stats["lock"]:
                    mine["ok"] += 1
                    mine["dup"] += repeat
                    mine["last"] = reading

            # fixed rate: each poll is due one interval after the previous one was due, not after it ended
            next_due += interval
            delay = next_due - time.monotonic()
            if delay < 0:  # fell behind (e.g. a slow reply): carry on from now instead of rushing to catch up
                next_due = time.monotonic()
                delay = 0
            stop.wait(delay)
    except Exception:
        log.error("meter %d: unexpected error, stopping so systemd can restart:\n%s", meter, traceback.format_exc())
        failed.append(meter)
        stop.set()
    finally:
        if clock.held:  # stopped before the clock was set: keep them, stamped with the clock as it is
            log.warning("meter %d: stopping before the system clock was set: saving the %d held readings with it "
                        "as it is", meter, len(clock.held))
            queue.extend(clock.release())
        if ser:
            try:
                ser.close()
            except Exception:
                pass


def main():
    setup_logging()
    meters, interval = parse_args(sys.argv)
    try:
        import serial  # noqa: F401 (each reader opens its own port; checked once here)
    except ImportError:
        sys.exit("ERROR: pyserial is not installed. Fix: sudo apt install python3-serial")

    global BRONZE_TABLE, SILVER_TABLE
    names = configparser.ConfigParser()
    try:
        names.read(INI)  # table names for the line below; db_connect() reports any problem with the file
    except configparser.Error:
        pass
    if "db" in names:
        BRONZE_TABLE = names["db"].get("bronze_table", BRONZE_TABLE)
        SILVER_TABLE = names["db"].get("silver_table", SILVER_TABLE)
    for meter, port, addr in meters:
        log.info("meter %d: polling PZEM at address 0x%02X on %s every %gs", meter, addr, port, interval)
    log.info("saving every reading to %s and the changed ones (%s, plus one every %d s) to %s every %d s, or to "
             "%s every %d s while the database is down", BRONZE_TABLE, "/".join(SAME_IF), HEARTBEAT, SILVER_TABLE,
             FLUSH_EVERY, SPOOL_DIR, SPOOL_EVERY)

    stop = threading.Event()          # set by SIGTERM (systemctl stop / restart, shutdown) or Ctrl-C
    readers_done = threading.Event()  # every reader has queued its last reading
    failed = []                       # meters whose reader stopped on an unexpected error

    def on_signal(signum, _frame):
        log.info("%s received: saving the buffered readings, then stopping", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    queue = collections.deque()  # every reader appends, the writer takes; a deque is safe across threads
    stats = {"lock": threading.Lock(),
             "meters": {m: {"ok": 0, "dup": 0, "bad": 0, "last": None} for m, _, _ in meters}}
    writer = threading.Thread(target=writer_loop, args=(Writer(queue, stats), stop, readers_done),
                              name="writer", daemon=True)
    writer.start()
    readers = [threading.Thread(target=read_meter, args=(m, port, addr, interval, queue, stats, stop, failed),
                                name=f"meter-{m}", daemon=True) for m, port, addr in meters]
    for r in readers:
        r.start()

    while not stop.wait(1):  # the main thread only waits, so it is free to take the stop signal
        pass
    for r in readers:
        r.join(5)
    readers_done.set()
    writer.join(25)  # the final save; systemd allows 30 s (TimeoutStopSec in pzem-read.service)
    if writer.is_alive():
        log.error("saving the buffered readings did not finish within 25 s")
    if failed:
        sys.exit(1)
    log.info("stopped")

if __name__ == "__main__":
    main()
