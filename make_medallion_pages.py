#!/usr/bin/env python3
"""Make the two medallion pages from the two current ones (the sources are only read):

    pzemNonDuplicate.php (its look, 4 values)        -> pzemWithGraph.php   SILVER  pzem_silver.readings
    pzemWithGraph.php    (its look, all 7 values)    -> pzem-full.php       BRONZE  pzem_bronze.readings

    python make_medallion_pages.py NONDUP_SRC WITHGRAPH_SRC OUT_DIR

Both read their login from /etc/pzem_medallion/web.ini (read-only login pzem_web, made by setup_db.py) and take the
database from its silver_table / bronze_table. Their ?admin services bar shows MariaDB and pzem-collector and the
Backup button, with no Stop / Shut down / Restart buttons (those of pzem-power act on pzem-read, which would stop
pzem-collector). Every replacement must match exactly as often as expected, so a changed source fails loudly.
"""
import os
import re
import sys

NONDUP_SRC, WITHGRAPH_SRC, OUT = sys.argv[1:4]


class Page:
    def __init__(self, path):
        self.s = open(path, encoding="utf-8", newline="").read()

    def rep(self, old, new, count=1):
        n = self.s.count(old)
        if n != count:
            sys.exit(f"expected {count}x, found {n}x: {old[:100]!r}")
        self.s = self.s.replace(old, new)

    def header(self, text):
        self.s, n = re.subn(r"\A<\?php\n/\*\*\n.*?\n \*/\n", lambda _: "<?php\n/**\n" + text + " */\n", self.s,
                            count=1, flags=re.S)
        assert n == 1

    def table(self, old, key):
        """Login from web.ini, database from its silver_table / bronze_table, SQL names the table only."""
        self.rep("$INI_FILE    = '/etc/pzem_db.ini';",
                 "$INI_FILE    = '/etc/pzem_medallion/web.ini'; // read-only login pzem_web (setup_db.py prod)\n"
                 f"$TABLE_KEY   = '{key}';                // web.ini [db] key holding this page's database.table")
        override = ("    if (!empty($d[$GLOBALS['TABLE_KEY']])) { // the database of this page's table\n"
                    "        $d['database'] = explode('.', $d[$GLOBALS['TABLE_KEY']])[0];\n"
                    "    }\n")
        self.rep("    $d = $cfg['db'];\n", "    $d = $cfg['db'];\n" + override)
        self.rep("    $d = parse_ini_file($ini, true)['db'];\n",
                 "    $d = parse_ini_file($ini, true)['db'];\n" + override)
        self.s, n = re.subn(rf"\b{old}\b", "readings", self.s)
        assert n >= 15, n
        self.rep("numbers as in pzem-read.service", "numbers as in pzem-collector.service")

    def services(self, poller, refuse_anchor_done=False):
        self.rep(f"exec('/usr/bin/systemctl is-active mariadb {poller} pzem-power 2>/dev/null', $out);",
                 "exec('/usr/bin/systemctl is-active mariadb pzem-collector pzem-power 2>/dev/null', $out);")

    def save(self, name):
        path = os.path.join(OUT, name)
        open(path, "w", encoding="utf-8", newline="").write(self.s)
        print("written", path, len(self.s), "bytes")


NO_BUTTONS = ("these buttons control pzem-read (pzem_read.py), which would stop pzem-collector; this page "
              "has none. Start / stop the meters over SSH: sudo systemctl start|stop pzem-collector")
PASSWD_NOTE = ("; Password of the Shut down / Restart / Start buttons on pzemWithGraph-old.php "
               "(also used by @@SILVER@@ and @@FULL@@).\\n")
JS_NOTES = """    let note = '';
    if (svc.busy) note = 'Services are changing state…';
    else if (stopped) note = 'MariaDB and pzem-collector are stopped.';
    else if (notReading) note = 'pzem-collector is not running, so no new readings. '
      + 'Start it over SSH: sudo systemctl start pzem-collector';
    else if (!allUp()) note = 'MariaDB is not running.';
"""
ENDPOINTS = """ *   GET {p}                     -> the UI (Live / History / Aggregation / Graph buttons)
 *   GET {p}?json=1&after=ID     -> every row newer than ID (oldest first, at most
 *                                                $MAX_POINTS) plus the newest row; Live view polls this
 *   GET {p}?history=1&page=N    -> 10 rows per page, newest first; &all=1: every meter's rows
 *                                                together (each row carries its meter number)
 *   GET {p}?agg=1&range=R       -> MIN / MAX / AVG of the {n} values,
 *                                                R = all | 1h | 24h | 7d
 *   GET {p}?graph=1&from=T&to=T&tz=S
 *                                             -> readings between two unix times in at most $GRAPH_POINTS
 *                                                time buckets (MIN / MAX / AVG each), aligned to the
 *                                                viewer's clock (S = seconds east of UTC); a window of
 *                                                $GRAPH_RAW_SPAN seconds or less gets every reading (step 0)
 *   Every data request above also takes &meter=M (a key of $METERS, default the first): one meter's readings.
 *   GET {p}?backup=daily&date=D -> D's readings of every meter as a .sql.gz download (data only,
 *                                                INSERT IGNORE, so loading it twice adds nothing twice)
 *   GET {p}?backup=full         -> the whole readings table with its structure, as a .sql.gz download
 *                                                (loading it replaces the table); add &check=1 to either for a
 *                                                JSON summary (readings per meter, file name) instead of the file
 *   GET  {p}?power=1            -> state of MariaDB and pzem-collector (Live view's services bar)
 *   POST {p}?power=1            -> action=passwd plus password and new_password: changes the
 *                                                buttons' password (shared with pzemWithGraph-old.php). The
 *                                                stop / start actions are refused here: pzem-power.service
 *                                                controls pzem-read, which would stop pzem-collector
 *
 * The services bar is shown only on the admin address, {p}?admin: the state of MariaDB and of
 * pzem-collector, and the Backup button. It has no Stop / Shut down / Restart buttons; pzem-collector is
 * started and stopped over SSH (sudo systemctl start|stop pzem-collector).
 * The buttons' password is stored as a hash in $POWER_INI; reset it over SSH with: sudo pzem-passwd
 *
 * DB login: /etc/pzem_medallion/web.ini (read-only login pzem_web, made by setup_db.py; [db] host/user/password
 * and silver_table / bronze_table), so nothing secret lives in the web root.
 * If the table is still empty the Live view shows demo values so the layout can be reviewed.
"""

# ================================================================ SILVER ========
p = Page(NONDUP_SRC)
p.header(""" * PZEM-004T readings page with history, aggregation and graphs: SILVER, the readings without repeats.
 * Made by make_medallion_pages.py from @@NONDUP@@ (now pzemNonDuplicate-old.php); the address stays
 * @@SILVER@@, as everyone knows it (the page it replaced is pzemWithGraph-old.php).
 * pzem_collector.py (pzem-collector.service) saves a reading here when its voltage, current or power changed, plus
 * one every 60 s while nothing changes, without frequency, power factor or alarm: this page shows voltage, current,
 * power and energy. Rows are about 1-1.5 s apart while the load moves, at most 60 s while it is steady; averages are
 * over the saved rows. Every reading with all columns: pzem-full.php (bronze, the last few days).
 *
 * Flow:  pzem_collector.py -> pzem_silver.readings (monthly partitions, kept) -> this page.
 *
""" + ENDPOINTS.format(p="pzemWithGraph.php", n=4))
p.table("pzem_readings_nodup", "silver_table")
p.rep('''            ? "Table readings does not exist in database, create it with schema_nonduplicate.sql"''',
      '''            ? "Table pzem_silver.readings does not exist, create it with setup_db.py"''')
p.rep('"pzem_nodup_daily_$date.sql.gz"', '"pzem_silver_daily_$date.sql.gz"')
p.rep('"pzem_nodup_full_{$now[0][\'stamp\']}.sql.gz"', '"pzem_silver_full_{$now[0][\'stamp\']}.sql.gz"')
p.services("pzem-read-nonduplicate")
p.rep("""        fail('Not on this page', 'these buttons control pzem-read (pzem_read.py). Use pzemWithGraph.php?admin, '
            . 'or over SSH: sudo systemctl stop|start pzem-read-nonduplicate', 400);""",
      f"""        fail('Not on this page', '{NO_BUTTONS}', 400);""")
p.rep("; Password of the Shut down / Restart / Start buttons on pzemWithGraph.php (also used by pzemNonDuplicate.php).\\n",
      PASSWD_NOTE)
p.rep("<title>PZEM Energy Monitor (no repeats)</title>\n", "<title>PZEM Energy Monitor</title>\n")
p.rep("""      <div class="sub">PZEM-004T v3 · readings without repeats (readings) ·
        <a href="pzemWithGraph.php">all readings</a></div>""",
      """      <div class="sub">PZEM-004T v3 · readings without repeats (silver) ·
        <a href="pzem-full.php">every reading, all values (last 3 days)</a></div>""")
p.rep("'No rows in readings yet, showing sample values'", "'No rows in silver yet, showing sample values'")
p.rep("'No new row for ' + age + ' s, is pzem-read-nonduplicate running?'",
      "'No new row for ' + age + ' s, is pzem-collector running?'")
p.rep("""    let note = '';
    if (svc.busy) note = 'Services are changing state…';
    else if (stopped) note = 'MariaDB and pzem-read-nonduplicate are stopped.';
    else if (notReading) note = 'pzem-read-nonduplicate is not running, so no new readings here. '
      + 'Start it over SSH: sudo systemctl start pzem-read-nonduplicate';
    else if (!allUp()) note = 'MariaDB is not running.';
""", JS_NOTES)
p.s = p.s.replace("pzemNonDuplicate.php", "pzemWithGraph.php")
p.s = p.s.replace("@@SILVER@@", "pzemWithGraph.php").replace("@@FULL@@", "pzem-full.php")
p.s = p.s.replace("@@NONDUP@@", "pzemNonDuplicate.php").replace("@@GRAPH@@", "pzemWithGraph.php")
assert p.s.count("pzemNonDuplicate") == 2  # only the header: "from pzemNonDuplicate.php (now ...-old.php)"
for gone in ("pzem_readings", "nonduplicate", "nodup", "pzem_db.ini"):
    assert gone not in p.s, gone
p.save("pzemWithGraph.php")

# ================================================================ BRONZE ========
p = Page(WITHGRAPH_SRC)
p.header(""" * PZEM-004T readings page with history, aggregation and graphs: BRONZE, every reading with all its values.
 * Made by make_medallion_pages.py from @@GRAPH@@ (now pzemWithGraph-old.php), same look and features.
 * pzem_collector.py (pzem-collector.service) saves every reading here, about 3 a second per meter, with frequency,
 * power factor and alarm. Only the last 3 days are on the Pi: pzem_archive.py uploads each finished day to Google
 * Drive (pzem/csvFile/bronze, pzem/parquet/bronze) and then drops it, so older ranges show nothing here.
 * The page most people use, without repeats: @@SILVER@@ (silver).
 *
 * Flow:  pzem_collector.py -> pzem_bronze.readings (daily partitions, 3 days) -> this page.
 *
""" + ENDPOINTS.format(p="pzem-full.php", n=7))
p.table("pzem_readings", "bronze_table")
p.rep('''            ? "Table readings does not exist in database, create it first"''',
      '''            ? "Table pzem_bronze.readings does not exist, create it with setup_db.py"''')
p.rep('"pzem_daily_$date.sql.gz"', '"pzem_bronze_daily_$date.sql.gz"')
p.rep('"pzem_full_{$now[0][\'stamp\']}.sql.gz"', '"pzem_bronze_full_{$now[0][\'stamp\']}.sql.gz"')
p.services("pzem-read")
p.rep("""        fail('Invalid request', 'unknown action', 400);
    }
""", f"""        fail('Invalid request', 'unknown action', 400);
    }}
    if ($action !== 'passwd') {{
        fail('Not on this page', '{NO_BUTTONS}', 400);
    }}
""")
p.rep("; Password of the Shut down / Restart / Start buttons on pzemWithGraph.php.\\n", PASSWD_NOTE)
p.rep("""      <div class="sub">PZEM-004T v3 · readings from MariaDB</div>""",
      """      <div class="sub">PZEM-004T v3 · every reading, all values (bronze) · last 3 days on the Pi, older days
        in Google Drive (pzem/csvFile/bronze, pzem/parquet/bronze) · <a href="@@SILVER@@">without repeats</a></div>""")
p.rep("<title>PZEM Energy Monitor</title>\n", "<title>PZEM Energy Monitor (every reading)</title>\n")
p.rep("""          <button type="button" class="btn" id="svcPause" disabled>Stop reading</button>
          <button type="button" class="btn" id="svcStop" disabled>Shut down</button>
          <button type="button" class="btn" id="svcStart" disabled>Restart</button>""",
      """          <button type="button" class="btn" id="svcPause" disabled hidden>Stop reading</button>
          <button type="button" class="btn" id="svcStop" disabled hidden>Shut down</button>
          <button type="button" class="btn" id="svcStart" disabled hidden>Restart</button>""")
p.rep("'No rows in readings yet, showing sample values'", "'No rows in bronze yet, showing sample values'")
p.rep("'No new row for ' + age + ' s, is pzem_read.py running?'",
      "'No new row for ' + age + ' s, is pzem-collector running?'")
p.rep("""    let note = '';
    if (!svc.installed) note = 'The service buttons are not installed on this Pi.';
    else if (!svc.password_set) note = 'Set a password for these buttons first, over SSH: sudo pzem-passwd';
    else if (svc.busy) note = (ACTIONS[svcAction] || {}).busy || 'Services are changing state…';
    else if (stopped) note = 'Services stopped. Safe to switch off the power.';
    else if (notReading) note = 'Meter reading stopped. MariaDB and the pages keep working; Start reads the meter again.';
    else if (!allUp()) note = 'A service is not running. Start starts it again.';
""", JS_NOTES)
p.s = p.s.replace("pzemWithGraph.php", "pzem-full.php")
p.s = p.s.replace("@@SILVER@@", "pzemWithGraph.php").replace("@@FULL@@", "pzem-full.php")
p.s = p.s.replace("@@NONDUP@@", "pzemNonDuplicate.php").replace("@@GRAPH@@", "pzemWithGraph.php")
for gone in ("pzem_readings", "pzem_db.ini", "pzem_read.py running"):
    assert gone not in p.s, gone
p.save("pzem-full.php")
