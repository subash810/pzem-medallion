<?php
/**
 * PZEM-004T readings page with history, aggregation and graphs: BRONZE, every reading with all its values.
 * Made by make_medallion_pages.py from pzemWithGraph.php (now pzemWithGraph-old.php), same look and features.
 * pzem_collector.py (pzem-collector.service) saves every reading here, about 3 a second per meter, with frequency,
 * power factor and alarm. Only the last 3 days are on the Pi: pzem_archive.py uploads each finished day to Google
 * Drive (pzem/csvFile/bronze, pzem/parquet/bronze) and then drops it, so older ranges show nothing here.
 * The page most people use, without repeats: pzemWithGraph.php (silver).
 *
 * Flow:  pzem_collector.py -> pzem_bronze.readings (daily partitions, 3 days) -> this page.
 *
 *   GET pzem-full.php                     -> the UI (Live / History / Aggregation / Graph buttons)
 *   GET pzem-full.php?json=1&after=ID     -> every row newer than ID (oldest first, at most
 *                                                $MAX_POINTS) plus the newest row; Live view polls this
 *   GET pzem-full.php?history=1&page=N    -> 10 rows per page, newest first; &all=1: every meter's rows
 *                                                together (each row carries its meter number)
 *   GET pzem-full.php?agg=1&range=R       -> MIN / MAX / AVG of the 7 values,
 *                                                R = all | 1h | 24h | 7d
 *   GET pzem-full.php?graph=1&from=T&to=T&tz=S
 *                                             -> readings between two unix times in at most $GRAPH_POINTS
 *                                                time buckets (MIN / MAX / AVG each), aligned to the
 *                                                viewer's clock (S = seconds east of UTC); a window of
 *                                                $GRAPH_RAW_SPAN seconds or less gets every reading (step 0)
 *   Every data request above also takes &meter=M (a key of $METERS, default the first): one meter's readings.
 *   GET pzem-full.php?backup=daily&date=D -> D's readings of every meter as a .sql.gz download (data only,
 *                                                INSERT IGNORE, so loading it twice adds nothing twice)
 *   GET pzem-full.php?backup=full         -> the whole readings table with its structure, as a .sql.gz download
 *                                                (loading it replaces the table); add &check=1 to either for a
 *                                                JSON summary (readings per meter, file name) instead of the file
 *   GET  pzem-full.php?power=1            -> state of MariaDB and pzem-collector (Live view's services bar)
 *   POST pzem-full.php?power=1            -> action=passwd plus password and new_password: changes the
 *                                                buttons' password (shared with pzemWithGraph-old.php). The
 *                                                stop / start actions are refused here: pzem-power.service
 *                                                controls pzem-read, which would stop pzem-collector
 *
 * The services bar is shown only on the admin address, pzem-full.php?admin: the state of MariaDB and of
 * pzem-collector, and the Backup button. It has no Stop / Shut down / Restart buttons; pzem-collector is
 * started and stopped over SSH (sudo systemctl start|stop pzem-collector).
 * The buttons' password is stored as a hash in $POWER_INI; reset it over SSH with: sudo pzem-passwd
 *
 * DB login: /etc/pzem_medallion/web.ini (read-only login pzem_web, made by setup_db.py; [db] host/user/password
 * and silver_table / bronze_table), so nothing secret lives in the web root.
 * If the table is still empty the Live view shows demo values so the layout can be reviewed.
 */
declare(strict_types=1);

/* ---------- error handling ---------- */
// Whatever goes wrong in PHP is written to Apache's error log and answered with one clear message:
// JSON for the page's data requests (the page shows it in its error box), a short HTML page otherwise.
// Errors are never printed into the output, so a warning cannot corrupt the JSON or the page.
$IS_API = isset($_GET['json']) || isset($_GET['history']) || isset($_GET['agg']) || isset($_GET['graph'])
       || isset($_GET['power']) || isset($_GET['backup']);
ini_set('display_errors', '0');

/** Answer with an error and stop; $kind is the bold label the page shows in front of $msg. */
function fail(string $kind, string $msg, int $status = 500): never
{
    global $IS_API;
    if (!headers_sent()) {
        http_response_code($status);
        header('Cache-Control: no-store');
        header('Content-Type: ' . ($IS_API ? 'application/json' : 'text/html; charset=utf-8'));
    }
    if ($IS_API) {
        echo json_encode(['ok' => false, 'error' => $msg, 'error_kind' => $kind], JSON_INVALID_UTF8_SUBSTITUTE);
    } else {
        echo '<!doctype html><meta charset="utf-8"><title>PZEM Energy Monitor</title>'
           . '<p style="font:15px system-ui,sans-serif;margin:24px"><strong>' . htmlspecialchars($kind) . ':</strong> '
           . htmlspecialchars($msg) . '</p>';
    }
    exit;
}

// warnings and notices become exceptions, so they end up in the handler below instead of being ignored
set_error_handler(function (int $no, string $msg, string $file, int $line): bool {
    if (!(error_reporting() & $no) || ($no & (E_DEPRECATED | E_USER_DEPRECATED))) {
        return false; // silenced with @, or only a deprecation: PHP logs it as usual
    }
    throw new ErrorException($msg, 0, $no, $file, $line);
});
set_exception_handler(function (Throwable $e): void {
    error_log('pzem-full.php: ' . $e); // full stack trace for the log
    fail('Server error', $e->getMessage() . ' (' . basename($e->getFile()) . ' line ' . $e->getLine() . ')');
});
// fatal errors (out of memory, time limit) never reach the exception handler
register_shutdown_function(function (): void {
    $e = error_get_last();
    if ($e && ($e['type'] & (E_ERROR | E_PARSE | E_CORE_ERROR | E_COMPILE_ERROR))) {
        fail('Server error', $e['message'] . ' (' . basename($e['file']) . ' line ' . $e['line'] . ')');
    }
});

$INI_FILE    = '/etc/pzem_medallion/web.ini'; // read-only login pzem_web (setup_db.py prod)
$TABLE_KEY   = 'bronze_table';                // web.ini [db] key holding this page's database.table
$STALE_AFTER = 180;    // seconds without a new row before the page shows "Stale" (poller saves once a minute)
$POLL_MS     = 600000; // how often the History and Graph views refresh themselves (10 min)
$LIVE_POLL_MS = 60000; // how often the Live view asks for new readings and the state of the services (1 min)
$MAX_POINTS  = 200;    // readings kept in the power trend line (1 min at 0.3 s); also the most rows one fetch returns
$PER_PAGE    = 10;     // rows per page in the History view
$GRAPH_POINTS   = 400; // most buckets one Graph request returns; the bucket size grows with the range
$GRAPH_MAX_DAYS = 400; // longest range the Graph view accepts
$GRAPH_GAP      = 300; // seconds without a reading that count as a logging gap (line breaks, energy kept apart)
$GRAPH_RAW_SPAN = 300; // windows this short (seconds) show every reading, not buckets (about 1,000 at 0.3 s)

$POWER_INI  = '/etc/pzem_power.ini'; // hash of the services bar's password; set or reset with: sudo pzem-passwd
$CTL_DIR    = '/run/pzem-ctl';       // request files for pzem-power.path (made at boot by /etc/tmpfiles.d/pzem-ctl.conf)
$MIN_PASS   = 4;                     // shortest password the page accepts as a new one (as pzem-passwd)
$MAX_TRIES  = 5;                     // wrong passwords in a row before the buttons refuse for $LOCK_SECS
$LOCK_SECS  = 60;
$ADMIN      = isset($_GET['admin']);  // ?admin in the address: show the services bar and its buttons

/**
 * Meters in readings.meter (numbers as in pzem-collector.service) => their name on the page, with and without ?admin.
 * Since 19-11-2026 each PZEM is on a different mains line. Until then meter 1 measured the mains going into a voltage
 * stabiliser and meter 2 its output (to an AC), so readings of meters 1 and 2 before that date mean that.
 * The Graph view's "All meters" draws the first three of them together, in this order.
 */
$METERS = [1 => 'Meter 1', 2 => 'Meter 2', 3 => 'Meter 3'];
$METER  = filter_var($_GET['meter'] ?? '', FILTER_VALIDATE_INT); // ?meter=2: that meter's readings
if (!is_int($METER) || !isset($METERS[$METER])) {
    $METER = array_key_first($METERS);
}

/** Bucket sizes the Graph view may use, in seconds; the smallest that keeps a range within $GRAPH_POINTS wins. */
const GRAPH_STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 604800];
/** Values the Graph view plots as MIN / MAX / AVG per bucket (energy_wh is a counter, see read_graph()). */
const GRAPH_FIELDS = ['voltage', 'current', 'power', 'frequency', 'pf'];

/** Allowed aggregation ranges: key => [label, SQL condition]. Whitelisted, never built from input. */
$AGG_RANGES = [
    'all' => ['All time',     '1 = 1'],
    '1h'  => ['Last hour',    'recorded_at >= NOW() - INTERVAL 1 HOUR'],
    '24h' => ['Last 24 hours', 'recorded_at >= NOW() - INTERVAL 24 HOUR'],
    '7d'  => ['Last 7 days',  'recorded_at >= NOW() - INTERVAL 7 DAY'],
];

/** Last database problem, as a plain sentence for the UI; '' when everything is fine. */
$DB_ERROR = '';

function db(string $ini): ?mysqli
{
    global $DB_ERROR;
    static $conn = null;
    if ($conn instanceof mysqli) {
        return $conn;
    }
    if (!is_readable($ini)) {
        $DB_ERROR = "Config file $ini is missing or not readable by the web server";
        return null;
    }
    $cfg = @parse_ini_file($ini, true);
    if (!is_array($cfg)) {
        $DB_ERROR = "Config file $ini is not valid INI syntax";
        return null;
    }
    if (!isset($cfg['db'])) {
        $DB_ERROR = "Config file $ini has no [db] section";
        return null;
    }
    $d = $cfg['db'];
    if (!empty($d[$GLOBALS['TABLE_KEY']])) { // the database of this page's table
        $d['database'] = explode('.', $d[$GLOBALS['TABLE_KEY']])[0];
    }
    foreach (['user', 'password', 'database'] as $k) {
        if (empty($d[$k])) {
            $DB_ERROR = "Config file $ini [db] section is missing '$k'";
            return null;
        }
    }
    mysqli_report(MYSQLI_REPORT_OFF);
    $m = @new mysqli($d['host'] ?? 'localhost', $d['user'], $d['password'], $d['database']);
    if ($m->connect_error) {
        $DB_ERROR = match ($m->connect_errno) {
            1045 => "MariaDB refused the login for user '{$d['user']}' (wrong password in $ini?)",
            1049 => "MariaDB database '{$d['database']}' does not exist",
            2002, 2003 => "MariaDB is not running or not reachable at " . ($d['host'] ?? 'localhost'),
            default => 'MariaDB connect failed: ' . $m->connect_error,
        };
        return null;
    }
    $m->set_charset('utf8mb4');
    return $conn = $m;
}

/** Run a SELECT and return all rows, or null after setting $DB_ERROR. */
function query_all(string $ini, string $sql): ?array
{
    global $DB_ERROR;
    $m = db($ini);
    if ($m === null) {
        return null;
    }
    $res = $m->query($sql);
    if (!$res) {
        $DB_ERROR = $m->errno === 1146
            ? "Table pzem_bronze.readings does not exist, create it with setup_db.py"
            : 'Query failed: ' . $m->error;
        return null;
    }
    return $res->fetch_all(MYSQLI_ASSOC);
}

/** One DB row cast to the shape the UI expects. */
function shape_row(array $row): array
{
    return [
        'id'          => (int) $row['id'],
        'meter'       => (int) $row['meter'],
        'voltage'     => (float) $row['voltage'],
        'current'     => (float) $row['current'],
        'power'       => (float) $row['power'],
        'energy_wh'   => (int) $row['energy_wh'],
        'frequency'   => (float) $row['frequency'],
        'pf'          => (float) $row['pf'],
        'alarm'       => (bool) $row['alarm'],
        'ts'          => (int) $row['ts'],
        'recorded_at' => $row['recorded_at'],
    ];
}

const ROW_COLUMNS = 'id, meter, voltage, current, power, energy_wh, frequency, pf, alarm, '
                  . 'UNIX_TIMESTAMP(recorded_at) AS ts, recorded_at';

/** Newest row of one meter, or null. */
function read_latest(string $ini, int $meter): ?array
{
    $rows = query_all($ini, sprintf('SELECT %s FROM readings WHERE meter = %d ORDER BY id DESC LIMIT 1',
                                    ROW_COLUMNS, $meter));
    return $rows ? shape_row($rows[0]) : null; // empty table is not an error
}

/** One meter's rows with id > $afterId, oldest first; if there are more than $limit, only the newest $limit. */
function read_since(string $ini, int $meter, int $afterId, int $limit): ?array
{
    $rows = query_all($ini, sprintf(
        'SELECT * FROM (SELECT %s FROM readings WHERE meter = %d AND id > %d ORDER BY id DESC LIMIT %d) t '
        . 'ORDER BY id',
        ROW_COLUMNS, $meter, $afterId, $limit
    ));
    return $rows === null ? null : array_map('shape_row', $rows);
}

/** One page of one meter's rows, or of every meter's rows ($meter null), newest first. */
function read_history(string $ini, ?int $meter, int $page, int $perPage): ?array
{
    $where = $meter === null ? '' : sprintf(' WHERE meter = %d', $meter);
    $count = query_all($ini, 'SELECT COUNT(*) AS n FROM readings' . $where);
    if ($count === null) {
        return null;
    }
    $total = (int) $count[0]['n'];
    $pages = max(1, (int) ceil($total / $perPage));
    $page  = min(max(1, $page), $pages);
    $rows  = query_all($ini, sprintf(
        'SELECT %s FROM readings%s ORDER BY id DESC LIMIT %d OFFSET %d',
        ROW_COLUMNS, $where, $perPage, ($page - 1) * $perPage
    ));
    if ($rows === null) {
        return null;
    }
    return [
        'rows'     => array_map('shape_row', $rows),
        'total'    => $total,
        'page'     => $page,
        'pages'    => $pages,
        'per_page' => $perPage,
    ];
}

/** MIN / MAX / AVG of one meter's 7 values over one whitelisted range. */
function read_aggregates(string $ini, int $meter, string $cond): ?array
{
    $fields = ['voltage', 'current', 'power', 'energy_wh', 'frequency', 'pf', 'alarm'];
    $sel = ['COUNT(*) AS n', 'UNIX_TIMESTAMP(MIN(recorded_at)) AS first_ts', 'UNIX_TIMESTAMP(MAX(recorded_at)) AS last_ts'];
    foreach ($fields as $f) {
        $sel[] = "MIN($f) AS min_$f";
        $sel[] = "MAX($f) AS max_$f";
        $sel[] = "AVG($f) AS avg_$f";
    }
    $rows = query_all($ini, 'SELECT ' . implode(', ', $sel) . " FROM readings WHERE meter = $meter AND ($cond)");
    if ($rows === null) {
        return null;
    }
    $r = $rows[0];
    $n = (int) $r['n'];
    $out = [
        'count'    => $n,
        'first_ts' => $n ? (int) $r['first_ts'] : null,
        'last_ts'  => $n ? (int) $r['last_ts'] : null,
        'min' => [], 'max' => [], 'avg' => [],
    ];
    foreach ($fields as $f) {
        foreach (['min', 'max', 'avg'] as $k) {
            $out[$k][$f] = $n ? (float) $r["{$k}_$f"] : null;
        }
    }
    return $out;
}

/**
 * Readings in [$from, $to) grouped into buckets of $step seconds. Buckets are aligned to the viewer's
 * clock ($tzOffset seconds east of UTC) so hour and day buckets start on the hour / at local midnight.
 * Each bucket: t (start, unix time), n (readings), [min, max, avg] per GRAPH_FIELDS, and energy:
 *   used_wh  how far the meter's counter moved between consecutive readings in the bucket
 *   gap_wh   the same, but across a gap of more than $gapSecs with no readings (Pi or poller down,
 *            the meter kept counting); kept apart so one bucket does not show hours of energy
 * A counter that went down (meter reset) counts from 0, so a reset never shows as a huge spike.
 */
function read_graph(string $ini, int $meter, int $from, int $to, int $step, int $tzOffset, int $gapSecs): ?array
{
    $used = 'IF(d < 0, energy_wh, d)';
    $sel = [
        sprintf('FLOOR((ts + %d) / %d) AS b', $tzOffset, $step),
        'COUNT(*) AS n',
        sprintf('SUM(IF(gap <= %d, %s, 0)) AS used_wh', $gapSecs, $used),
        sprintf('SUM(IF(gap > %d, %s, 0)) AS gap_wh', $gapSecs, $used),
    ];
    foreach (GRAPH_FIELDS as $f) {
        $sel[] = "MIN($f) AS min_$f";
        $sel[] = "MAX($f) AS max_$f";
        $sel[] = "AVG($f) AS avg_$f";
    }
    // d and gap compare each reading with the one before it (NULL for the first, which then counts as 0);
    // energy_wh is UNSIGNED, so it is cast first or a reset (negative d) would be an out-of-range error
    $rows = query_all($ini, sprintf(
        'SELECT %s FROM (SELECT %s, energy_wh, UNIX_TIMESTAMP(recorded_at) AS ts, '
        . 'CAST(energy_wh AS SIGNED) - LAG(CAST(energy_wh AS SIGNED)) OVER (ORDER BY id) AS d, '
        . 'UNIX_TIMESTAMP(recorded_at) - UNIX_TIMESTAMP(LAG(recorded_at) OVER (ORDER BY id)) AS gap '
        . 'FROM readings WHERE meter = %d AND recorded_at >= FROM_UNIXTIME(%d) '
        . 'AND recorded_at < FROM_UNIXTIME(%d)) r GROUP BY b ORDER BY b',
        implode(', ', $sel), implode(', ', GRAPH_FIELDS), $meter, $from, $to
    ));
    if ($rows === null) {
        return null;
    }
    $out = [];
    foreach ($rows as $r) {
        $b = [
            't'       => (int) $r['b'] * $step - $tzOffset,
            'n'       => (int) $r['n'],
            'used_wh' => (int) $r['used_wh'],
            'gap_wh'  => (int) $r['gap_wh'],
        ];
        foreach (GRAPH_FIELDS as $f) {
            $b[$f] = [(float) $r["min_$f"], (float) $r["max_$f"], (float) $r["avg_$f"]];
        }
        $out[] = $b;
    }
    return $out;
}

/**
 * Every reading in [$from, $to), in the shape of read_graph()'s buckets (n = 1, min = max = avg) so the
 * Graph view draws them the same way; t is when it was read, to the millisecond. Readings saved before
 * recorded_at kept milliseconds share a whole second: they are spread evenly across it in the order they
 * were read, and carry k / of (reading k of the `of` in that second) so the page can say so.
 */
function read_raw(string $ini, int $meter, int $from, int $to, int $gapSecs): ?array
{
    $rows = query_all($ini, sprintf(
        'SELECT %s, energy_wh, UNIX_TIMESTAMP(recorded_at) AS ts, '
        . 'CAST(energy_wh AS SIGNED) - LAG(CAST(energy_wh AS SIGNED)) OVER (ORDER BY id) AS d, '
        . 'UNIX_TIMESTAMP(recorded_at) - UNIX_TIMESTAMP(LAG(recorded_at) OVER (ORDER BY id)) AS gap '
        . 'FROM readings WHERE meter = %d AND recorded_at >= FROM_UNIXTIME(%d) '
        . 'AND recorded_at < FROM_UNIXTIME(%d) ORDER BY id',
        implode(', ', GRAPH_FIELDS), $meter, $from, $to
    ));
    if ($rows === null) {
        return null;
    }
    $out = [];
    $count = count($rows);
    for ($i = 0; $i < $count; $i = $j) {
        for ($j = $i + 1; $j < $count && $rows[$j]['ts'] == $rows[$i]['ts']; $j++); // same recorded_at
        $of = $j - $i;
        for ($k = $i; $k < $j; $k++) {
            $r = $rows[$k];
            // energy as in read_graph(): the counter's move since the previous reading (0 for the first,
            // from 0 after a reset), kept apart when it spans a logging gap
            $d = $r['d'] === null ? 0 : (int) $r['d'];
            $used = $d < 0 ? (int) $r['energy_wh'] : $d;
            $gap = $r['gap'] !== null && (float) $r['gap'] > $gapSecs;
            $b = ['t' => (float) $r['ts'] + ($k - $i) / $of, 'n' => 1,
                  'used_wh' => $gap ? 0 : $used, 'gap_wh' => $gap ? $used : 0];
            if ($of > 1) {
                $b['k'] = $k - $i + 1;
                $b['of'] = $of;
            }
            foreach (GRAPH_FIELDS as $f) {
                $v = (float) $r[$f];
                $b[$f] = [$v, $v, $v];
            }
            $out[] = $b;
        }
    }
    return $out;
}

/**
 * What one backup holds: daily = every meter's readings from local midnight of $date to the next (data only),
 * full = the whole readings table with its structure. Returns kind, file name, the WHERE for mariadb-dump
 * (daily), and per meter its readings, first and last; fails with a clear reason for a bad request.
 * Dates are the database's (the Pi's local time, as recorded_at is), whatever PHP's own time zone is.
 */
function backup_plan(string $ini, string $kind, string $date): array
{
    global $DB_ERROR;
    if ($kind !== 'daily' && $kind !== 'full') {
        fail('Invalid backup', 'pick a daily or a full backup', 400);
    }
    $now = query_all($ini, "SELECT CURDATE() AS today, DATE_FORMAT(NOW(), '%Y-%m-%d_%H%i') AS stamp");
    $meters = query_all($ini, 'SELECT DISTINCT meter FROM readings ORDER BY meter');
    if ($now === null || $meters === null) {
        fail('Database error', $DB_ERROR, 500);
    }
    $where = null;
    if ($kind === 'daily') {
        $day = DateTimeImmutable::createFromFormat('!Y-m-d', $date);
        if (!$day || $day->format('Y-m-d') !== $date) {
            fail('Invalid backup', 'pick a day, like 2026-11-04', 400);
        }
        if ($date > $now[0]['today']) {
            fail('Invalid backup', "$date has not started yet", 400);
        }
        // meter IN (...) lets MariaDB use the (meter, recorded_at) index instead of reading the whole table
        $where = sprintf("meter IN (%s) AND recorded_at >= '%s' AND recorded_at < '%s'",
            implode(',', array_map(fn ($r) => (int) $r['meter'], $meters) ?: [0]),
            $day->format('Y-m-d H:i:s'), $day->modify('+1 day')->format('Y-m-d H:i:s'));
    }
    $rows = query_all($ini, 'SELECT meter, COUNT(*) AS n, MIN(recorded_at) AS first, MAX(recorded_at) AS last '
        . 'FROM readings' . ($where ? " WHERE $where" : '') . ' GROUP BY meter ORDER BY meter');
    if ($rows === null) {
        fail('Database error', $DB_ERROR, 500);
    }
    return [
        'kind'   => $kind,
        'date'   => $kind === 'daily' ? $date : null,
        'file'   => $kind === 'daily' ? "pzem_bronze_daily_$date.sql.gz" : "pzem_bronze_full_{$now[0]['stamp']}.sql.gz",
        'where'  => $where,
        'rows'   => array_sum(array_map(fn ($r) => (int) $r['n'], $rows)),
        'meters' => array_map(fn ($r) => ['meter' => (int) $r['meter'], 'rows' => (int) $r['n'],
                                          'first' => $r['first'], 'last' => $r['last']], $rows),
    ];
}

/**
 * Send the backup in $plan as a .sql.gz download: mariadb-dump with the page's own login (from $ini, through
 * a private option file that is removed again), gzipped on the way, so even a large table never sits in memory.
 * A dump that fails before its first bytes answers with an error, so the browser shows a failed download
 * instead of saving a broken file; one that fails later ends with a "BACKUP INCOMPLETE" line.
 */
function stream_backup(string $ini, array $plan): never
{
    $d = parse_ini_file($ini, true)['db'];
    if (!empty($d[$GLOBALS['TABLE_KEY']])) { // the database of this page's table
        $d['database'] = explode('.', $d[$GLOBALS['TABLE_KEY']])[0];
    }
    $quote = fn (string $v): string => '"' . addcslashes($v, "\\\"") . '"';
    $opt = tempnam(sys_get_temp_dir(), 'pzem-bk');
    $err = tempnam(sys_get_temp_dir(), 'pzem-bk');
    // removed however this ends: exit (fail() included) skips finally blocks, but not shutdown functions
    register_shutdown_function(function () use ($opt, $err): void {
        foreach ([$opt, $err] as $f) {
            if (is_file($f)) {
                unlink($f);
            }
        }
    });
    chmod($opt, 0600);
    file_put_contents($opt, "[client]\nuser=" . $quote($d['user']) . "\npassword=" . $quote($d['password'])
        . "\nhost=" . $quote($d['host'] ?? 'localhost') . "\n");
    $cmd = ['mariadb-dump', '--defaults-extra-file=' . $opt, '--single-transaction', '--no-tablespaces'];
    if ($plan['kind'] === 'daily') {
        array_push($cmd, '--no-create-info', '--insert-ignore', '--where=' . $plan['where']);
    }
    array_push($cmd, $d['database'], 'readings');
    $proc = proc_open($cmd, [1 => ['pipe', 'w'], 2 => ['file', $err, 'w']], $pipes);
    if (!is_resource($proc)) {
        fail('Backup failed', 'mariadb-dump could not be started', 500);
    }
    $first = fread($pipes[1], 65536);
    unlink($opt); // mariadb-dump has read its login by now (or given up): the password goes at once
    if ($first === false || $first === '') {
        fclose($pipes[1]);
        proc_close($proc);
        fail('Backup failed', trim((string) file_get_contents($err)) ?: 'mariadb-dump wrote nothing', 500);
    }
    set_time_limit(0); // a big table takes a while; time spent waiting for mariadb-dump hardly counts anyway
    while (ob_get_level()) {
        ob_end_clean();
    }
    header('Content-Type: application/gzip');
    header('Content-Disposition: attachment; filename="' . $plan['file'] . '"');
    header('Cache-Control: no-store');
    header('X-Content-Type-Options: nosniff');
    $restore = $plan['kind'] === 'daily'
        ? "-- Daily backup of {$plan['date']}: the readings of every meter that day, data only (INSERT IGNORE),\n"
          . "-- so loading it adds the rows that are missing and leaves the rest as they are.\n"
        : "-- Full backup: the whole readings table with its structure. Loading it REPLACES the table:\n"
          . "-- every reading newer than this backup is lost.\n";
    $z = deflate_init(ZLIB_ENCODING_GZIP, ['level' => 6]);
    echo deflate_add($z, "-- PZEM readings, {$plan['rows']} rows, from pzem-full.php on " . gethostname() . "\n"
        . $restore . "-- Restore on the Pi:  gunzip -c {$plan['file']} | sudo mariadb {$d['database']}\n\n", ZLIB_NO_FLUSH);
    echo deflate_add($z, $first, ZLIB_NO_FLUSH);
    while (($chunk = fread($pipes[1], 65536)) !== false && $chunk !== '') {
        echo deflate_add($z, $chunk, ZLIB_SYNC_FLUSH);
        flush();
    }
    fclose($pipes[1]);
    if (proc_close($proc) !== 0) {
        echo deflate_add($z, "\n-- BACKUP INCOMPLETE: mariadb-dump stopped with an error: "
            . preg_replace('/\s+/', ' ', trim((string) file_get_contents($err))) . "\n", ZLIB_NO_FLUSH);
    }
    echo deflate_add($z, '', ZLIB_FINISH);
    exit;
}

/** json_encode flags: a value that cannot be encoded throws (and is reported) instead of giving an empty reply. */
const JSON_FLAGS = JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE;
/** The same for JSON written inside <script>: < > & are escaped so data can never close the tag. */
const SCRIPT_JSON_FLAGS = JSON_FLAGS | JSON_HEX_TAG | JSON_HEX_AMP;

function send_json(array $payload): never
{
    $body = json_encode($payload, JSON_FLAGS);
    header('Content-Type: application/json');
    header('Cache-Control: no-store');
    echo $body;
    exit;
}

/* ---------- services bar (Live view) ---------- */

/**
 * State of MariaDB and the poller as systemctl reports it (active, inactive, failed, activating, ...),
 * which needs no root. busy: a request is waiting or being carried out, or a service is changing state.
 */
function services_status(string $ctlDir, string $powerIni): array
{
    $out = [];
    if (function_exists('exec')) {
        exec('/usr/bin/systemctl is-active mariadb pzem-collector pzem-power 2>/dev/null', $out);
    }
    [$db, $poller, $helper] = array_pad($out, 3, 'unknown');
    $changing = ['activating', 'deactivating', 'reloading'];
    return [
        'mariadb'      => $db,
        'poller'       => $poller,
        'busy'         => in_array($helper, $changing, true) || in_array($db, $changing, true)
                          || in_array($poller, $changing, true) || (bool) glob("$ctlDir/*.req"),
        'installed'    => is_dir($ctlDir) && is_writable($ctlDir),
        'password_set' => power_hash($powerIni) !== null,
    ];
}

/** The buttons' password hash from $powerIni, or null when none is set. */
function power_hash(string $powerIni): ?string
{
    if (!is_readable($powerIni)) {
        return null;
    }
    $cfg = @parse_ini_file($powerIni, true, INI_SCANNER_RAW); // RAW: the $ signs in the hash stay as they are
    $hash = $cfg['power']['password_hash'] ?? '';
    return is_string($hash) && str_starts_with($hash, '$') ? $hash : null;
}

/**
 * Wrong-password counter shared by everyone who opens the page: {fails, until}. $change gets the
 * current value and returns the new one, under a lock. The file lives in Apache's private /tmp.
 */
function power_tries(?callable $change = null): array
{
    $fh = fopen(sys_get_temp_dir() . '/pzem_power_tries.json', 'c+');
    flock($fh, LOCK_EX);
    $tries = json_decode(stream_get_contents($fh) ?: '', true);
    $tries = is_array($tries) ? $tries + ['fails' => 0, 'until' => 0] : ['fails' => 0, 'until' => 0];
    if ($change) {
        $tries = $change($tries);
        ftruncate($fh, 0);
        rewind($fh);
        fwrite($fh, json_encode($tries));
        fflush($fh);
    }
    flock($fh, LOCK_UN);
    fclose($fh);
    return $tries;
}

/* ---------- api: new readings as JSON ---------- */
if (isset($_GET['json'])) {
    $after = max(0, (int) filter_var($_GET['after'] ?? 0, FILTER_VALIDATE_INT));
    $rows  = read_since($INI_FILE, $METER, $after, $MAX_POINTS);
    // no new rows: still send the newest one so the page can tell how old it is
    $d = $rows ? end($rows) : ($rows === null ? null : read_latest($INI_FILE, $METER));
    send_json([
        'ok'          => $d !== null,
        'meter'       => $METER,
        'data'        => $d,
        'rows'        => $rows ?? [],
        'db'          => $DB_ERROR === '',
        'error'       => $DB_ERROR,
        'server_time' => time(),
        'stale_after' => $STALE_AFTER,
    ]);
}

/* ---------- api: history page ---------- */
if (isset($_GET['history'])) {
    $page = filter_var($_GET['page'] ?? 1, FILTER_VALIDATE_INT) ?: 1;
    $all  = ($_GET['all'] ?? '') === '1'; // &all=1: every meter's rows together, each with its meter number
    $h = read_history($INI_FILE, $all ? null : $METER, $page, $PER_PAGE);
    send_json(['ok' => $h !== null, 'error' => $DB_ERROR, 'meter' => $METER, 'all' => $all] + ($h ?? []));
}

/* ---------- api: aggregates ---------- */
if (isset($_GET['agg'])) {
    $range = $_GET['range'] ?? 'all';
    if (!is_string($range) || !isset($AGG_RANGES[$range])) { // ?range[]=x arrives as an array
        $range = 'all';
    }
    $a = read_aggregates($INI_FILE, $METER, $AGG_RANGES[$range][1]);
    send_json(['ok' => $a !== null, 'error' => $DB_ERROR, 'meter' => $METER, 'range' => $range,
               'range_label' => $AGG_RANGES[$range][0]] + ($a ?? []));
}

/* ---------- api: graph buckets ---------- */
if (isset($_GET['graph'])) {
    $from = filter_var($_GET['from'] ?? '', FILTER_VALIDATE_INT);
    $to   = filter_var($_GET['to'] ?? '', FILTER_VALIDATE_INT);
    $tz   = filter_var($_GET['tz'] ?? 0, FILTER_VALIDATE_INT, ['options' => ['min_range' => -50400, 'max_range' => 50400]]);
    if ($from === false || $to === false || $from < 0 || $to <= $from) {
        fail('Invalid graph range', 'the start must be before the end', 400);
    }
    if ($to - $from > $GRAPH_MAX_DAYS * 86400) {
        fail('Invalid graph range', "pick at most $GRAPH_MAX_DAYS days", 400);
    }
    if ($to - $from <= $GRAPH_RAW_SPAN) {
        $step = 0; // every reading
        $buckets = read_raw($INI_FILE, $METER, $from, $to, $GRAPH_GAP);
    } else {
        $step = GRAPH_STEPS[count(GRAPH_STEPS) - 1];
        foreach (GRAPH_STEPS as $s) {
            if (($to - $from) / $s <= $GRAPH_POINTS) {
                $step = $s;
                break;
            }
        }
        $buckets = read_graph($INI_FILE, $METER, $from, $to, $step, $tz === false ? 0 : $tz, $GRAPH_GAP);
    }
    send_json(['ok' => $buckets !== null, 'error' => $DB_ERROR, 'meter' => $METER, 'from' => $from, 'to' => $to,
               'step' => $step, 'buckets' => $buckets ?? []]);
}

/* ---------- api: database backup, saved by the browser like any download ---------- */
if (isset($_GET['backup'])) {
    $text = fn (string $k): string => is_string($_GET[$k] ?? null) ? $_GET[$k] : ''; // ?date[]=x arrives as an array
    $plan = backup_plan($INI_FILE, $text('backup'), $text('date'));
    if (isset($_GET['check'])) {
        send_json(['ok' => true, 'error' => ''] + array_diff_key($plan, ['where' => 1]));
    }
    if ($plan['rows'] === 0) {
        fail('Nothing to back up', $plan['kind'] === 'daily' ? "no readings on {$plan['date']}" : 'the table is empty', 404);
    }
    stream_backup($INI_FILE, $plan);
}

/* ---------- api: services bar ---------- */
if (isset($_GET['power'])) {
    if ($_SERVER['REQUEST_METHOD'] !== 'POST') {
        send_json(['ok' => true, 'services' => services_status($CTL_DIR, $POWER_INI)]);
    }
    $action = $_POST['action'] ?? '';
    if (!is_string($action) || !in_array($action, ['stop-reading', 'stop', 'start', 'restart', 'passwd'], true)) {
        fail('Invalid request', 'unknown action', 400);
    }
    if ($action !== 'passwd') {
        fail('Not on this page', 'these buttons control pzem-read (pzem_read.py), which would stop pzem-collector; this page has none. Start / stop the meters over SSH: sudo systemctl start|stop pzem-collector', 400);
    }
    $hash = power_hash($POWER_INI);
    if ($hash === null) {
        fail('No password set', 'set one first over SSH: sudo pzem-passwd', 403);
    }
    $wait = power_tries()['until'] - time();
    if ($wait > 0) {
        fail('Locked', "too many wrong passwords, try again in $wait s", 429);
    }
    $pass = $_POST['password'] ?? '';
    if (!is_string($pass) || !password_verify($pass, $hash)) {
        $t = power_tries(function (array $t) use ($MAX_TRIES, $LOCK_SECS): array {
            $t['fails']++;
            if ($t['fails'] >= $MAX_TRIES) {
                $t = ['fails' => 0, 'until' => time() + $LOCK_SECS];
            }
            return $t;
        });
        fail('Wrong password', $t['until'] > time()
            ? "too many wrong passwords, the buttons are locked for $LOCK_SECS s"
            : 'try again (' . ($MAX_TRIES - $t['fails']) . ' tries left before a short lock)', 403);
    }
    power_tries(fn (): array => ['fails' => 0, 'until' => 0]);

    if ($action === 'passwd') {
        $new = $_POST['new_password'] ?? '';
        if (!is_string($new) || strlen($new) < $MIN_PASS) {
            fail('Password not changed', "the new password needs at least $MIN_PASS characters", 400);
        }
        if (!is_writable($POWER_INI)) {
            fail('Password not changed', "$POWER_INI is not writable by the web server; use sudo pzem-passwd", 500);
        }
        file_put_contents($POWER_INI,
            "; Password of the Shut down / Restart / Start buttons on pzemWithGraph-old.php (also used by pzemWithGraph.php and pzem-full.php).\n"
            . "; Only a hash is stored, never the password. Set or reset it over SSH:  sudo pzem-passwd\n"
            . "[power]\npassword_hash = " . password_hash($new, PASSWORD_DEFAULT) . "\n", LOCK_EX);
        send_json(['ok' => true]);
    }

    $s = services_status($CTL_DIR, $POWER_INI);
    if (!$s['installed']) {
        fail('Not installed', "$CTL_DIR is missing, so the service buttons are not installed on this Pi", 500);
    }
    if ($s['busy']) {
        fail('Busy', 'the services are already being stopped or started, wait a moment', 409);
    }
    if ($action === 'stop' && $s['mariadb'] !== 'active' && $s['poller'] !== 'active') {
        fail('Already stopped', 'MariaDB and the poller are not running', 409);
    }
    if ($action === 'stop-reading' && $s['poller'] !== 'active') {
        fail('Already stopped', 'the poller is not running, the meter is not being read', 409);
    }
    touch("$CTL_DIR/$action.req"); // pzem-power.path notices it and starts pzem-power.service
    send_json(['ok' => true, 'services' => services_status($CTL_DIR, $POWER_INI)]);
}

/* ---------- page ---------- */
$rows   = read_since($INI_FILE, $METER, 0, $MAX_POINTS) ?? []; // the last minute of readings fills the trend at once
$latest = $rows ? end($rows) : null;
$db_ok  = $DB_ERROR === '';
// sample values only while the whole table is empty (a fresh install) or unreadable; a meter that has no reading
// yet while the others have (e.g. a PZEM just added) shows "No data" instead of numbers that look real
$demo   = $latest === null && (!$db_ok || query_all($INI_FILE, 'SELECT 1 FROM readings LIMIT 1') === []);
if ($demo) {
    // Same shape as one line of pzem_read.py output: 230.4 V  0.482 A  104.3 W  12345 Wh  50.0 Hz  PF 0.94
    $latest = [
        'voltage' => 230.4, 'current' => 0.482, 'power' => 104.3,
        'energy_wh' => 12345, 'frequency' => 50.0, 'pf' => 0.94,
        'alarm' => false, 'ts' => time(),
    ];
}
$initial = json_encode([
    'ok' => !$demo, 'demo' => $demo, 'db' => $db_ok, 'error' => $DB_ERROR, 'data' => $latest, 'rows' => $rows,
    'meter' => $METER,
    'server_time' => time(), 'stale_after' => $STALE_AFTER,
    'services' => services_status($CTL_DIR, $POWER_INI),
], SCRIPT_JSON_FLAGS);
$ranges_js = json_encode(array_map(fn ($r) => $r[0], $AGG_RANGES), SCRIPT_JSON_FLAGS);
$meters_js = json_encode((object) $METERS, SCRIPT_JSON_FLAGS);
$compare_js = json_encode(count($METERS) > 1 ? array_slice(array_keys($METERS), 0, 3) : null, SCRIPT_JSON_FLAGS);
?>
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>PZEM Energy Monitor (every reading)</title>
<style>
  :root {
    color-scheme: light;
    --page: #f9f9f7;
    --surface: #fcfcfb;
    --ink: #0b0b0b;
    --ink-2: #52514e;
    --muted: #898781;
    --hairline: #e1e0d9;
    --ring: rgba(11,11,11,0.10);
    --accent: #2a78d6;
    --accent-soft: #cde2fb;
    --on-accent: #ffffff;
    --good: #0ca30c;
    --good-text: #006300;
    --warning: #fab219;
    --warning-text: #7a5200;
    --critical: #d03b3b;
    --critical-text: #a02020;
    /* one colour per measurement in the Graph view, in a fixed order checked for colour-blind separation */
    --c-power: #2a78d6; --c-voltage: #eb6834; --c-current: #1baf7a;
    --c-energy_wh: #eda100; --c-frequency: #e87ba4; --c-pf: #008300;
    /* "All meters": each meter keeps its colour whatever the measurement */
    --c-m1: #e8590c; --c-m2: #1c7ed6; --c-m3: #ae3ec9;
  }
  @media (prefers-color-scheme: dark) {
    :root:not([data-theme="light"]) {
      color-scheme: dark;
      --page: #0d0d0d;
      --surface: #1a1a19;
      --ink: #f0efec;
      --ink-2: #c3c2b7;
      --muted: #898781;
      --hairline: #2c2c2a;
      --ring: rgba(255,255,255,0.10);
      --accent: #3987e5;
      --accent-soft: #184f95;
      --good-text: #0ca30c;
      --warning-text: #fab219;
      --critical-text: #e66767;
      --c-power: #3987e5; --c-voltage: #d95926; --c-current: #199e70;
      --c-energy_wh: #c98500; --c-frequency: #d55181; --c-pf: #008300;
      --c-m1: #f76707; --c-m2: #4dabf7; --c-m3: #da77f2;
    }
  }
  :root[data-theme="dark"] {
    color-scheme: dark;
    --page: #0d0d0d; --surface: #1a1a19; --ink: #f0efec; --ink-2: #c3c2b7;
    --hairline: #2c2c2a; --ring: rgba(255,255,255,0.10);
    --accent: #3987e5; --accent-soft: #184f95;
    --good-text: #0ca30c; --warning-text: #fab219; --critical-text: #e66767;
    --c-power: #3987e5; --c-voltage: #d95926; --c-current: #199e70;
    --c-energy_wh: #c98500; --c-frequency: #d55181; --c-pf: #008300;
    --c-m1: #f76707; --c-m2: #4dabf7; --c-m3: #da77f2;
  }

  * { box-sizing: border-box; }
  html, body { margin: 0; }
  body {
    background: var(--page);
    color: var(--ink);
    font-family: system-ui, -apple-system, "Segoe UI", sans-serif;
    font-size: 15px;
    line-height: 1.4;
    -webkit-font-smoothing: antialiased;
  }
  .wrap { max-width: 1040px; margin: 0 auto; padding: 24px 16px 40px; }

  header { display: flex; flex-wrap: wrap; align-items: center; gap: 12px 16px; margin-bottom: 16px; }
  h1 { font-size: 20px; font-weight: 600; margin: 0; letter-spacing: -0.01em; }
  h2 { font-size: 16px; font-weight: 600; margin: 0; }
  .sub { color: var(--ink-2); font-size: 13px; }
  .spacer { flex: 1; }

  .badge {
    display: inline-flex; align-items: center; gap: 6px;
    padding: 4px 10px; border-radius: 999px; font-size: 13px; font-weight: 600;
    border: 1px solid var(--ring); background: var(--surface);
  }
  .badge .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; }
  .badge.live { color: var(--good-text); }
  .badge.live .dot { animation: pulse 1.6s ease-in-out infinite; }
  .badge.stale { color: var(--warning-text); }
  .badge.alarm { color: var(--critical-text); }
  .badge.demo { color: var(--ink-2); }
  .badge.error { color: var(--critical-text); }

  .error-box {
    display: none;
    margin-bottom: 16px; padding: 12px 16px; border-radius: 10px;
    background: color-mix(in srgb, var(--critical) 12%, var(--surface));
    border: 1px solid color-mix(in srgb, var(--critical) 40%, transparent);
    color: var(--critical-text); font-size: 14px;
  }
  .error-box.show { display: block; }
  .error-box strong { font-weight: 600; }
  @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.35; } }

  /* ---- view switcher (Live / History / Aggregation) and range selector ---- */
  .seg {
    display: inline-flex; flex-wrap: wrap; gap: 4px; padding: 4px;
    background: var(--surface); border: 1px solid var(--ring); border-radius: 10px;
  }
  .seg button {
    border: 0; background: transparent; color: var(--ink-2);
    font: inherit; font-size: 14px; font-weight: 500;
    padding: 6px 14px; border-radius: 7px; cursor: pointer;
  }
  .seg button:hover { color: var(--ink); background: color-mix(in srgb, var(--accent) 8%, transparent); }
  .seg button[aria-selected="true"] { background: var(--accent); color: var(--on-accent); }
  .seg button:focus-visible, .btn:focus-visible, .pg:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  .seg.small button { font-size: 13px; padding: 5px 12px; }
  nav.views { margin-bottom: 16px; display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; }
  nav.views #meterSel { margin-left: auto; }
  nav.views #meterSel[hidden] { display: none; }

  .view[hidden] { display: none; }

  .btn {
    display: inline-flex; align-items: center; gap: 6px; height: 32px; padding: 0 12px;
    border: 1px solid var(--ring); border-radius: 8px; background: var(--surface); color: var(--ink);
    font: inherit; font-size: 13px; font-weight: 500; cursor: pointer;
  }
  .btn:hover { border-color: var(--accent); }
  .btn:disabled { opacity: 0.6; cursor: default; }

  .card {
    background: var(--surface);
    border: 1px solid var(--ring);
    border-radius: 14px;
    padding: 18px 20px;
  }

  .hero { display: grid; grid-template-columns: 1fr; gap: 16px; margin-bottom: 16px; }
  @media (min-width: 720px) { .hero { grid-template-columns: minmax(0, 1fr) minmax(0, 1.4fr); } }
  .hero .label { color: var(--ink-2); font-size: 13px; font-weight: 500; }
  .hero .value { font-size: 56px; font-weight: 600; line-height: 1.05; letter-spacing: -0.02em; margin-top: 6px; }
  .hero .unit { font-size: 22px; font-weight: 500; color: var(--ink-2); margin-left: 6px; }
  .hero .hint { color: var(--muted); font-size: 13px; margin-top: 10px; }

  .trend { display: flex; flex-direction: column; }
  .trend .label { display: flex; justify-content: space-between; align-items: baseline; }
  .trend .label span:last-child { color: var(--muted); font-size: 12px; }
  .trend svg { width: 100%; height: 96px; margin-top: 8px; display: block; overflow: visible; }
  .trend .range { display: flex; justify-content: space-between; color: var(--muted); font-size: 12px; margin-top: 6px; }

  .grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
  @media (min-width: 600px) { .grid { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
  @media (min-width: 900px) { .grid { grid-template-columns: repeat(5, minmax(0, 1fr)); } }
  .tile .label { color: var(--ink-2); font-size: 13px; font-weight: 500; }
  .tile .value { font-size: 28px; font-weight: 600; line-height: 1.1; margin-top: 6px; letter-spacing: -0.01em; }
  .tile .unit { font-size: 14px; font-weight: 500; color: var(--ink-2); margin-left: 4px; }
  .tile .hint { color: var(--muted); font-size: 12px; margin-top: 6px; min-height: 1.2em; }

  .meter { height: 6px; border-radius: 3px; background: var(--accent-soft); margin-top: 10px; overflow: hidden; }
  .meter > i { display: block; height: 100%; width: 0; background: var(--accent); border-radius: 3px; transition: width .4s ease; }

  /* ---- history table ---- */
  .toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; margin-bottom: 12px; }
  .table-wrap { overflow-x: auto; margin: 0 -20px; padding: 0 20px; }
  table { width: 100%; border-collapse: collapse; font-size: 14px; font-variant-numeric: tabular-nums; }
  th {
    text-align: left; font-size: 12px; font-weight: 600; color: var(--ink-2);
    padding: 8px 10px; border-bottom: 1px solid var(--hairline); white-space: nowrap;
  }
  td { padding: 9px 10px; border-bottom: 1px solid var(--hairline); white-space: nowrap; }
  th.num, td.num { text-align: right; }
  tbody tr:hover { background: color-mix(in srgb, var(--accent) 6%, transparent); }
  td.muted { color: var(--muted); }
  td.alarm-yes { color: var(--critical-text); font-weight: 600; }
  .empty { color: var(--muted); text-align: center; padding: 28px 10px; }

  .pager { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; margin-top: 14px; }
  .pager .pages { display: flex; flex-wrap: wrap; gap: 6px; }
  .pg {
    min-width: 34px; height: 32px; padding: 0 10px;
    border: 1px solid var(--ring); border-radius: 8px; background: var(--surface); color: var(--ink);
    font: inherit; font-size: 13px; font-variant-numeric: tabular-nums; cursor: pointer;
  }
  .pg:hover:not(:disabled) { border-color: var(--accent); }
  .pg[aria-current="page"] { background: var(--accent); color: var(--on-accent); border-color: transparent; }
  .pg:disabled { opacity: 0.4; cursor: default; }
  .pg.gap { border: 0; background: transparent; cursor: default; min-width: 20px; padding: 0; }

  /* ---- aggregation ---- */
  .agg-summary { color: var(--ink-2); font-size: 13px; margin: 12px 0 4px; }
  .agg-group { margin-top: 20px; }
  .agg-head { display: flex; align-items: baseline; gap: 10px; margin-bottom: 10px; }
  .agg-head .sub { font-size: 12px; }
  .agg-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
  @media (min-width: 600px) { .agg-grid { grid-template-columns: repeat(4, minmax(0, 1fr)); } }
  @media (min-width: 1000px) { .agg-grid { grid-template-columns: repeat(7, minmax(0, 1fr)); } }
  .agg-grid .card { padding: 14px 14px; }
  .agg-grid .tile .value { font-size: 22px; }
  .agg-grid .tile .unit { font-size: 13px; }

  /* ---- graph ---- */
  .custom-range { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
  .custom-range[hidden] { display: none; }
  .custom-range label { display: inline-flex; align-items: center; gap: 6px; color: var(--ink-2); font-size: 13px; }
  .custom-range input {
    height: 32px; padding: 0 8px; border: 1px solid var(--ring); border-radius: 8px;
    background: var(--surface); color: var(--ink); font: inherit; font-size: 13px;
  }
  .custom-range input:focus-visible { outline: 2px solid var(--accent); outline-offset: 1px; }
  .custom-msg { color: var(--critical-text); font-size: 13px; }
  /* ‹ range › stay on one line; on a phone the range text wraps between the buttons instead */
  .range-bar { display: flex; align-items: center; gap: 8px 10px; margin-bottom: 16px; }
  .range-bar .pg { flex: none; }
  .range-bar .when { min-width: 0; font-weight: 600; font-size: 14px; }
  .range-bar .sub { white-space: nowrap; }
  .graph-stats { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; margin-bottom: 16px; }
  @media (min-width: 720px) { .graph-stats { grid-template-columns: repeat(4, minmax(0, 1fr)); } }
  @media (min-width: 720px) { .graph-stats.six { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
  .graph-head { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; margin-bottom: 6px; }
  .graph-tools { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 8px; margin-bottom: 4px; }
  .graph-tools .zoom-hint { font-size: 12px; }
  .graph-tools .pg { font-size: 16px; line-height: 1; }
  .btn.toggle[aria-pressed="true"] { background: var(--accent); border-color: var(--accent); color: var(--on-accent); }
  .btn[hidden] { display: none; }
  .graph-key { display: flex; flex-wrap: wrap; gap: 4px 16px; min-height: 18px; color: var(--ink-2); font-size: 12px; }
  .graph-key span { display: inline-flex; align-items: center; gap: 6px; }
  /* --series is the colour of the measurement on screen (set on #view-graph, and per panel in "All") */
  .graph-key .k-line { width: 14px; height: 2px; border-radius: 1px; background: var(--series, var(--accent)); }
  .graph-key .k-band { width: 14px; height: 10px; border-radius: 2px; background: color-mix(in srgb, var(--series, var(--accent)) 16%, transparent); }
  /* sideways drags select a range to zoom into; vertical swipes still scroll the page on a phone */
  .chart { position: relative; border-radius: 6px; touch-action: pan-y pinch-zoom; user-select: none; -webkit-user-select: none; }
  .chart:focus-visible { outline: 2px solid var(--accent); outline-offset: 4px; }
  .chart svg { display: block; width: 100%; overflow: visible; transition: opacity .15s; cursor: crosshair; }
  .chart .sel { fill: var(--accent); fill-opacity: 0.14; }
  .chart.loading svg { opacity: 0.5; }
  .chart .gridline { stroke: var(--hairline); stroke-width: 1; shape-rendering: crispEdges; }
  .chart .axis-text { fill: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; }
  .chart .axis-text.strong { fill: var(--ink-2); font-weight: 600; }
  .chart .band { fill: var(--series, var(--accent)); fill-opacity: 0.16; }
  .chart .line { fill: none; stroke: var(--series, var(--accent)); stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
  .chart .bar { fill: var(--series, var(--accent)); }
  .chart .bar.hover { fill: color-mix(in srgb, var(--series, var(--accent)) 65%, var(--surface)); }
  .chart .dot { fill: var(--series, var(--accent)); stroke: var(--surface); stroke-width: 2; }
  .chart .pt { fill: var(--surface); stroke: var(--series, var(--accent)); stroke-width: 1.5; }
  /* "All meters": line, bar, dot, key and tooltip swatch of each meter */
  .m1 { --series: var(--c-m1); }
  .m2 { --series: var(--c-m2); }
  .m3 { --series: var(--c-m3); }
  nav.views #meterSel.idle { opacity: 0.45; }
  .chart .cross { stroke: var(--ink-2); stroke-width: 1; shape-rendering: crispEdges; }
  .chart .panel-title { fill: var(--ink-2); font-size: 12px; font-weight: 600; }
  .chart .swatch { stroke: var(--series); stroke-width: 2; stroke-linecap: round; }
  .chart .swatch.block { stroke: none; fill: var(--series); }
  .chart-empty {
    position: absolute; inset: 0 0 28px 56px; display: flex; align-items: center; justify-content: center;
    color: var(--muted); font-size: 14px; text-align: center; pointer-events: none;
  }
  .chart-empty[hidden] { display: none; }
  .tip {
    position: absolute; top: 8px; z-index: 2; pointer-events: none; white-space: nowrap;
    padding: 8px 10px; border-radius: 8px; border: 1px solid var(--ring); background: var(--surface);
    box-shadow: 0 4px 14px rgba(0,0,0,0.12); font-size: 12px;
  }
  .tip .t { color: var(--muted); margin-bottom: 4px; }
  .tip .v { display: flex; align-items: center; gap: 6px; color: var(--ink); font-size: 15px; font-weight: 600; }
  .tip .v i { width: 12px; height: 2px; border-radius: 1px; background: var(--series, var(--accent)); }
  .tip .r { color: var(--ink-2); margin-top: 2px; }
  /* "All": one row per measurement, swatch | name | value */
  .tip .rows { display: grid; grid-template-columns: 12px auto auto; align-items: center; gap: 3px 8px; color: var(--ink-2); }
  .tip .rows i { height: 2px; border-radius: 1px; background: var(--series); }
  .tip .rows i.block { height: 8px; border-radius: 2px; }
  .tip .rows b { color: var(--ink); font-weight: 600; text-align: right; font-variant-numeric: tabular-nums; }
  .tip .rows.wide { grid-template-columns: 12px auto auto auto; }
  .tip .rows em { font-style: normal; color: var(--muted); font-variant-numeric: tabular-nums; }
  details.graph-table { margin-top: 12px; }
  details.graph-table summary { cursor: pointer; color: var(--ink-2); font-size: 13px; }
  details.graph-table table { margin-top: 8px; }

  /* ---- services bar (Live view): MariaDB and the poller, Shut down / Restart / Start ---- */
  .svc-bar { margin-bottom: 16px; padding: 12px 16px; }
  .svc-row { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 16px; }
  .svc-label { font-size: 14px; font-weight: 600; }
  .svc-item { display: inline-flex; align-items: center; gap: 6px; color: var(--ink-2); font-size: 13px; }
  .svc-item b { color: var(--ink); font-weight: 600; }
  .svc-dot { width: 8px; height: 8px; border-radius: 50%; background: var(--muted); }
  .svc-dot.up { background: var(--good); }
  .svc-dot.busy { background: var(--warning); }
  .svc-dot.failed { background: var(--critical); }
  .svc-buttons { display: flex; gap: 8px; margin-left: auto; }
  .svc-note { margin-top: 8px; color: var(--ink-2); font-size: 13px; }
  .svc-note[hidden] { display: none; }
  .svc-bar.stopped {
    background: color-mix(in srgb, var(--warning) 12%, var(--surface));
    border-color: color-mix(in srgb, var(--warning) 55%, transparent);
  }
  .svc-bar.stopped .svc-note { color: var(--warning-text); font-size: 14px; font-weight: 600; }
  #view-live.svc-stopped .hero, #view-live.svc-stopped .grid { opacity: 0.45; }
  .btn.primary { background: var(--accent); border-color: var(--accent); color: var(--on-accent); }
  .btn.danger { background: var(--critical); border-color: var(--critical); color: #fff; }
  .btn.link { height: auto; padding: 0; border: 0; background: transparent; color: var(--accent); }
  .btn.link:hover { text-decoration: underline; }
  .btn.link[hidden] { display: none; }

  dialog.dlg {
    width: min(420px, calc(100vw - 32px)); padding: 20px; color: var(--ink); background: var(--surface);
    border: 1px solid var(--ring); border-radius: 14px; box-shadow: 0 12px 40px rgba(0,0,0,0.25);
  }
  dialog.dlg::backdrop { background: rgba(0,0,0,0.45); }
  .dlg h2 { margin-bottom: 8px; }
  .dlg p { margin: 0 0 14px; color: var(--ink-2); font-size: 14px; }
  .dlg .field { display: flex; flex-direction: column; gap: 4px; margin-bottom: 10px; color: var(--ink-2); font-size: 13px; }
  .dlg .field[hidden] { display: none; }
  .dlg input {
    height: 38px; padding: 0 10px; border: 1px solid var(--ring); border-radius: 8px;
    background: var(--page); color: var(--ink); font: inherit; font-size: 15px;
  }
  .dlg input:focus-visible { outline: 2px solid var(--accent); outline-offset: 1px; }
  .dlg-msg { min-height: 1.3em; margin: 2px 0 10px; color: var(--critical-text); font-size: 13px; }
  .dlg-msg.info { color: var(--ink-2); }
  .dlg-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
  .dlg .choice { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; min-height: 38px; margin-bottom: 8px; font-size: 14px; }
  .dlg input[type="radio"] { height: auto; margin: 0; accent-color: var(--accent); }
  .dlg input[type="date"]:disabled { opacity: 0.5; }

  footer { margin-top: 20px; color: var(--muted); font-size: 12px; display: flex; flex-wrap: wrap; gap: 6px 16px; }
  footer code { font-family: ui-monospace, Consolas, monospace; font-size: 12px; color: var(--ink-2); }

  .updating .value { transition: opacity .15s; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>PZEM Energy Monitor</h1>
      <div class="sub">PZEM-004T v3 · every reading, all values (bronze) · last 3 days on the Pi, older days
        in Google Drive (pzem/csvFile/bronze, pzem/parquet/bronze) · <a href="pzemWithGraph.php">without repeats</a></div>
    </div>
    <div class="spacer"></div>
    <span class="badge live" id="status"><span class="dot"></span><span id="statusText">Live</span></span>
    <span class="sub" id="updated">Updated just now</span>
  </header>

  <nav class="views">
    <div class="seg" role="tablist" aria-label="View">
      <button type="button" role="tab" data-view="live" aria-selected="true">Live</button>
      <button type="button" role="tab" data-view="history" aria-selected="false">History</button>
      <button type="button" role="tab" data-view="aggregation" aria-selected="false">Aggregation</button>
      <button type="button" role="tab" data-view="graph" aria-selected="false">Graph</button>
    </div>
    <div class="seg" role="tablist" aria-label="Meter" id="meterSel" hidden></div>
  </nav>

  <div class="error-box" id="errorBox" role="alert"><strong id="errorKind">Database error:</strong> <span id="errorText"></span></div>

  <!-- ============================== LIVE ============================== -->
  <div class="view" id="view-live">
<?php if ($ADMIN): ?>
    <section class="card svc-bar" id="svcBar" aria-label="Services">
      <div class="svc-row">
        <span class="svc-label">Services</span>
        <span class="svc-item"><i class="svc-dot" id="svcDbDot"></i>MariaDB <b id="svcDb">–</b></span>
        <span class="svc-item"><i class="svc-dot" id="svcPollerDot"></i>Poller <b id="svcPoller">–</b></span>
        <div class="svc-buttons">
          <button type="button" class="btn" id="bkOpen" title="Download a backup of the readings">Backup…</button>
          <button type="button" class="btn" id="svcPause" disabled hidden>Stop reading</button>
          <button type="button" class="btn" id="svcStop" disabled hidden>Shut down</button>
          <button type="button" class="btn" id="svcStart" disabled hidden>Restart</button>
        </div>
      </div>
      <div class="svc-note" id="svcNote" role="status" hidden></div>
    </section>
<?php endif; ?>

    <section class="hero">
      <div class="card">
        <div class="label">Active power</div>
        <div class="value"><span id="power">0.0</span><span class="unit">W</span></div>
        <div class="hint" id="powerHint">Apparent 0.0 VA</div>
      </div>
      <div class="card trend">
        <div class="label"><span>Power, recent readings (<span id="trendCount">0</span>)</span><span>W</span></div>
        <svg id="spark" viewBox="0 0 300 96" preserveAspectRatio="none" aria-hidden="true">
          <line x1="0" y1="95" x2="300" y2="95" stroke="var(--hairline)" stroke-width="1" vector-effect="non-scaling-stroke"/>
          <polyline id="sparkLine" fill="none" stroke="var(--accent)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" vector-effect="non-scaling-stroke" points=""/>
          <circle id="sparkDot" r="4" fill="var(--accent)" stroke="var(--surface)" stroke-width="2" vector-effect="non-scaling-stroke" cx="-10" cy="-10"/>
        </svg>
        <div class="range"><span id="sparkMin">min –</span><span id="sparkMax">max –</span></div>
      </div>
    </section>

    <section class="grid">
      <div class="card tile">
        <div class="label">Voltage</div>
        <div class="value"><span id="voltage">0.0</span><span class="unit">V</span></div>
        <div class="hint" id="voltageHint"></div>
      </div>
      <div class="card tile">
        <div class="label">Current</div>
        <div class="value"><span id="current">0.000</span><span class="unit">A</span></div>
        <div class="hint" id="currentHint"></div>
      </div>
      <div class="card tile">
        <div class="label">Energy</div>
        <div class="value"><span id="energy">0</span><span class="unit" id="energyUnit">Wh</span></div>
        <div class="hint" id="energyHint"></div>
      </div>
      <div class="card tile">
        <div class="label">Frequency</div>
        <div class="value"><span id="frequency">0.0</span><span class="unit">Hz</span></div>
        <div class="hint" id="frequencyHint"></div>
      </div>
      <div class="card tile">
        <div class="label">Power factor</div>
        <div class="value"><span id="pf">0.00</span></div>
        <div class="meter"><i id="pfBar"></i></div>
      </div>
    </section>

    <footer>
      <span>Reading recorded <span id="receivedAt">–</span> <span id="rowId"></span></span>
      <span>Refresh every <?= $LIVE_POLL_MS >= 60000 ? round($LIVE_POLL_MS / 60000) . ' min' : (int) ($LIVE_POLL_MS / 1000) . ' s' ?></span>
      <span id="sourceNote"></span>
    </footer>

<?php if ($ADMIN): ?>
    <dialog class="dlg" id="pwrDialog" aria-labelledby="pwrTitle">
      <form id="pwrForm" novalidate>
        <h2 id="pwrTitle">Shut down services?</h2>
        <p id="pwrText"></p>
        <label class="field"><span id="pwrPassLabel">Password</span>
          <input type="password" id="pwrPass" autocomplete="current-password"></label>
        <label class="field" data-passwd hidden>New password (at least <?= (int) $MIN_PASS ?> characters)
          <input type="password" id="pwrNew" autocomplete="new-password"></label>
        <label class="field" data-passwd hidden>New password again
          <input type="password" id="pwrNew2" autocomplete="new-password"></label>
        <div class="dlg-msg" id="pwrMsg" role="alert"></div>
        <div class="dlg-actions">
          <button type="button" class="btn link" id="pwrChange">Change password</button>
          <div class="spacer"></div>
          <button type="button" class="btn" id="pwrCancel">Cancel</button>
          <button type="submit" class="btn primary" id="pwrOk">Shut down</button>
        </div>
      </form>
    </dialog>

    <dialog class="dlg" id="bkDialog" aria-labelledby="bkTitle">
      <form id="bkForm" novalidate>
        <h2 id="bkTitle">Back up the readings</h2>
        <p>The Pi makes the file and your browser saves it like any download, in its usual Downloads folder.</p>
        <label class="choice"><input type="radio" name="bkKind" value="daily" checked> One day
          <input type="date" id="bkDate" aria-label="Day to back up"></label>
        <label class="choice"><input type="radio" name="bkKind" value="full"> Everything (full backup)</label>
        <div class="dlg-msg info" id="bkMsg" role="status"></div>
        <div class="dlg-actions">
          <div class="spacer"></div>
          <button type="button" class="btn" id="bkCancel">Cancel</button>
          <button type="submit" class="btn primary" id="bkOk" disabled>Download</button>
        </div>
      </form>
    </dialog>
<?php endif; ?>
  </div>

  <!-- ============================= HISTORY ============================ -->
  <div class="view" id="view-history" hidden>
    <section class="card">
      <div class="toolbar">
        <h2>Reading history</h2>
        <span class="sub" id="histInfo">–</span>
        <div class="spacer"></div>
        <button type="button" class="btn toggle" id="histAll" aria-pressed="false" hidden
                title="Show the readings of every meter together, newest first">All meters</button>
        <button type="button" class="btn" id="histRefresh">Refresh</button>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th class="num">#</th>
              <th class="num">Meter</th>
              <th>Recorded at</th>
              <th class="num">Voltage (V)</th>
              <th class="num">Current (A)</th>
              <th class="num">Power (W)</th>
              <th class="num">Energy (Wh)</th>
              <th class="num">Frequency (Hz)</th>
              <th class="num">PF</th>
              <th>Alarm</th>
            </tr>
          </thead>
          <tbody id="histBody">
            <tr><td colspan="10" class="empty">Loading…</td></tr>
          </tbody>
        </table>
      </div>
      <div class="pager">
        <span class="sub" id="histPageInfo"></span>
        <div class="pages" id="histPages"></div>
      </div>
    </section>
  </div>

  <!-- =========================== AGGREGATION ========================== -->
  <div class="view" id="view-aggregation" hidden>
    <div class="toolbar">
      <div class="seg small" role="tablist" aria-label="Period" id="aggRanges"></div>
      <div class="spacer"></div>
      <button type="button" class="btn" id="aggRefresh">Refresh</button>
    </div>
    <div class="agg-summary" id="aggSummary">–</div>
    <div id="aggGroups"></div>
  </div>

  <!-- ============================== GRAPH ============================= -->
  <div class="view" id="view-graph" hidden>
    <div class="toolbar">
      <div class="seg small" role="tablist" aria-label="Period" id="graphRanges">
        <button type="button" role="tab" data-range="day" aria-selected="true">Day</button>
        <button type="button" role="tab" data-range="week" aria-selected="false">Week</button>
        <button type="button" role="tab" data-range="month" aria-selected="false">Month</button>
        <button type="button" role="tab" data-range="custom" aria-selected="false">Custom</button>
      </div>
      <div class="custom-range" id="graphCustom" hidden>
        <label>From <input type="datetime-local" id="graphFrom"></label>
        <label>To <input type="datetime-local" id="graphTo"></label>
        <button type="button" class="btn" id="graphApply">Show</button>
        <span class="custom-msg" id="graphCustomMsg" role="alert"></span>
      </div>
      <div class="spacer"></div>
      <button type="button" class="btn" id="graphRefresh">Refresh</button>
    </div>
    <div class="range-bar">
      <button type="button" class="pg" id="graphPrev" aria-label="Earlier period">‹</button>
      <span class="when" id="graphWhen">–</span>
      <button type="button" class="pg" id="graphNext" aria-label="Later period">›</button>
      <span class="sub" id="graphStep"></span>
    </div>
    <section class="graph-stats" id="graphStats"></section>
    <section class="card">
      <div class="graph-head">
        <h2 id="graphTitle">Power</h2>
        <div class="spacer"></div>
        <div class="seg small" role="tablist" aria-label="Value" id="graphMetrics"></div>
      </div>
      <div class="graph-tools">
        <button type="button" class="btn toggle" id="graphLowHigh" aria-pressed="false"
                title="Also show the lowest and highest reading of each point">Low / high</button>
        <button type="button" class="btn toggle" id="graphCompare" aria-pressed="false" hidden
                title="Show every meter together">All meters</button>
        <button type="button" class="btn toggle" id="graphOneByOne" aria-pressed="false" hidden
                title="Draw each meter in its own graph, one below the other">One by one</button>
        <div class="graph-key" id="graphKey"></div>
        <div class="spacer"></div>
        <span class="sub zoom-hint">Drag across the graph to zoom in, Shift + scroll to move</span>
        <button type="button" class="pg" id="graphZoomOut" aria-label="Zoom out" title="Zoom out (− key, or Ctrl + scroll)">−</button>
        <button type="button" class="pg" id="graphZoomIn" aria-label="Zoom in" title="Zoom in (+ key, or Ctrl + scroll)">+</button>
        <button type="button" class="btn" id="graphZoomReset" hidden>Reset zoom</button>
      </div>
      <div class="chart" id="graphChart" tabindex="0" role="img">
        <svg id="graphSvg" aria-hidden="true"></svg>
        <div class="tip" id="graphTip" hidden></div>
        <div class="chart-empty" id="graphEmpty" hidden></div>
      </div>
      <details class="graph-table">
        <summary>Show as table</summary>
        <div class="table-wrap">
          <table>
            <thead><tr id="graphTableHead"></tr></thead>
            <tbody id="graphTableBody"></tbody>
          </table>
        </div>
      </details>
    </section>
  </div>
</div>

<script>
(function () {
  const INITIAL = <?= $initial ?>;
  const POLL_MS = <?= (int) $POLL_MS ?>;
  const LIVE_POLL_MS = <?= (int) $LIVE_POLL_MS ?>;
  const MIN_PASS = <?= (int) $MIN_PASS ?>;
  const ADMIN = <?= $ADMIN ? 'true' : 'false' ?>; // services bar and its buttons on the page (?admin)
  const RANGES  = <?= $ranges_js ?>;
  const MAX_POINTS = <?= (int) $MAX_POINTS ?>;
  const GRAPH_MAX_DAYS = <?= (int) $GRAPH_MAX_DAYS ?>;
  const GRAPH_GAP = <?= (int) $GRAPH_GAP ?>;
  const METERS = <?= $meters_js ?>; // meter number => name, as in $METERS
  const COMPARE = <?= $compare_js ?>; // meter numbers "All meters" draws (2 or 3, in order), or null with one meter
  let meter = INITIAL.meter;         // the meter every view shows; ?meter= in the address

  const $ = (id) => document.getElementById(id);
  const fmt = (n, d) => Number(n).toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d });
  const when = (ts) => new Date(ts * 1000).toLocaleString();

  const history = [];   // recent power values for the sparkline
  let lastId = 0;       // id of the newest row in the sparkline; sent as ?after= so only new rows come back
  let lastTs = null;    // ts of the newest reading on screen
  let serverOffset = 0; // server_time - Date.now()/1000

  /** Show a problem in the box under the tabs ('' hides it); kind is the bold label in front of it. */
  function showError(msg, kind = 'Database error') {
    const box = $('errorBox');
    if (msg) {
      $('errorKind').textContent = kind + ':';
      $('errorText').textContent = msg;
      box.classList.add('show');
    } else {
      box.classList.remove('show');
    }
  }

  // last line of defence: a bug in this script shows up in the error box instead of the page silently stopping
  window.addEventListener('error', (e) => {
    if (/ResizeObserver loop/.test(e.message)) return; // a browser notice about layout timing, not a failure
    showError(e.message + (e.lineno ? ' (line ' + e.lineno + ')' : ''), 'Page error');
  });
  window.addEventListener('unhandledrejection', (e) => showError(String((e.reason && e.reason.message) || e.reason), 'Page error'));

  // an address typed with a doubled slash (http://pi//pzem-full.php) still loads the page;
  // tidy it so reloads and bookmarks are clean (cosmetic only, so a refusal is ignored)
  if (location.pathname.startsWith('//')) {
    try {
      window.history.replaceState(null, '', location.origin + location.pathname.replace(/^\/+/, '/') + location.search + location.hash);
    } catch (err) { /* keep the address as typed */ }
  }

  const FETCH_TIMEOUT_MS = 30000; // a Pi that is restarting or short of power can leave a request hanging

  /**
   * Fetch one of this page's JSON endpoints. Returns the decoded reply, which may itself be
   * { ok: false, error, error_kind } for the caller to show, or null after showing why nothing usable came back.
   * init: extra fetch options, e.g. { method: 'POST', body } for the services bar.
   */
  async function getJSON(query, init = {}) {
    // relative to the page itself. Never built from location.pathname: with a doubled slash that is
    // "//pzem-full.php", which the browser reads as a host name and the request goes nowhere.
    const url = '?' + query + (query.startsWith('power=') || /(^|&)meter=/.test(query) ? '' : '&meter=' + meter);
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), FETCH_TIMEOUT_MS);
    let r, text;
    try {
      r = await fetch(url, { cache: 'no-store', signal: ctl.signal, ...init });
      text = await r.text();
    } catch (err) {
      showError(err.name === 'AbortError'
        ? 'no answer from the Pi within ' + FETCH_TIMEOUT_MS / 1000 + ' s. It may be busy or restarting.'
        : 'cannot reach the Pi (' + err.message + '). Is it powered on and on the network?', 'Connection error');
      return null;
    } finally {
      clearTimeout(timer);
    }
    let data = null;
    try { data = JSON.parse(text); } catch (err) { /* not JSON, reported below */ }
    if (data === null || typeof data !== 'object') {
      const gist = text.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 200);
      showError('HTTP ' + r.status + ', reply is not JSON' + (gist ? ': ' + gist : ' (empty)') + '. See the Apache error log.', 'Server error');
      return null;
    }
    if (!r.ok && data.ok !== false) {
      showError('HTTP ' + r.status + ' from the server. See the Apache error log.', 'Server error');
      return null;
    }
    return data;
  }

  /** Energy counter as [value text, unit], switching to kWh at 1000 Wh like the live tile. */
  function energyParts(e) {
    return e >= 1000 ? [fmt(e / 1000, e >= 100000 ? 1 : 2), 'kWh'] : [fmt(e, e % 1 ? 1 : 0), 'Wh'];
  }

  /* ============================ LIVE ============================ */
  function render(payload) {
    const d = payload.data;
    if (!d || payload.meter !== meter) return; // no reading, or a late reply for the meter shown before
    serverOffset = payload.server_time - Date.now() / 1000;

    const v = +d.voltage, i = +d.current, p = +d.power, e = +d.energy_wh, f = +d.frequency, pf = +d.pf;

    $('power').textContent = fmt(p, 1);
    $('powerHint').textContent = 'Apparent ' + fmt(v * i, 1) + ' VA';

    $('voltage').textContent = fmt(v, 1);
    $('voltageHint').textContent = (v < 200 || v > 250) ? 'Outside 200–250 V' : 'Nominal';

    $('current').textContent = fmt(i, 3);
    $('currentHint').textContent = fmt(i * 1000, 0) + ' mA';

    const [ev, eu] = energyParts(e);
    $('energy').textContent = ev;
    $('energyUnit').textContent = eu;
    $('energyHint').textContent = e >= 1000 ? fmt(e, 0) + ' Wh total' : 'Total since reset';

    $('frequency').textContent = fmt(f, 1);
    $('frequencyHint').textContent = Math.abs(f - 50) <= 0.5 ? '50 Hz grid' : Math.abs(f - 60) <= 0.5 ? '60 Hz grid' : 'Off nominal';

    $('pf').textContent = fmt(pf, 2);
    $('pfBar').style.width = Math.max(0, Math.min(1, pf)) * 100 + '%';

    // sparkline: one point per row not drawn yet (one fetch brings every row since the last)
    const fresh = (payload.rows || []).filter((r) => r.id > lastId);
    for (const r of fresh) history.push(+r.power);
    if (fresh.length) lastId = fresh[fresh.length - 1].id;
    else if (payload.demo && !history.length) history.push(p);
    history.splice(0, Math.max(0, history.length - MAX_POINTS));
    drawSpark();
    lastTs = d.ts;

    // status + timestamps
    const age = Math.max(0, Math.round(payload.server_time - d.ts));
    const status = $('status'), text = $('statusText');
    status.className = 'badge';
    showError(payload.error);
    if (payload.error) {
      status.classList.add('error'); text.textContent = 'DB error';
      $('sourceNote').textContent = payload.demo ? 'Showing sample values' : 'Showing last reading received before the error';
    } else if (payload.demo) {
      status.classList.add('demo'); text.textContent = 'Demo data';
      $('sourceNote').textContent = 'No rows in bronze yet, showing sample values';
    } else if (d.alarm) {
      status.classList.add('alarm'); text.textContent = 'Alarm';
      $('sourceNote').textContent = 'Power threshold alarm reported by the meter';
    } else if (age > payload.stale_after) {
      status.classList.add('stale'); text.textContent = 'Stale';
      $('sourceNote').textContent = 'No new row for ' + age + ' s, is pzem-collector running?';
    } else {
      status.classList.add('live'); text.textContent = 'Live';
      $('sourceNote').textContent = '';
    }
    $('receivedAt').textContent = when(d.ts);
    $('rowId').textContent = d.id ? '(row #' + d.id + ')' : '';
    tickAge();
  }

  function tickAge() {
    if (lastTs === null) return;
    const age = Math.max(0, Math.round(Date.now() / 1000 + serverOffset - lastTs));
    $('updated').textContent = age < 2 ? 'Updated just now' : 'Updated ' + age + ' s ago';
  }

  function drawSpark() {
    const W = 300, H = 96, pad = 6;
    const n = history.length;
    $('trendCount').textContent = n;
    if (n === 0) return;
    const min = Math.min(...history), max = Math.max(...history);
    const span = (max - min) || 1;
    const x = (k) => n === 1 ? W / 2 : (k / (n - 1)) * W;
    const y = (val) => H - pad - ((val - min) / span) * (H - 2 * pad);
    const pts = history.map((val, k) => x(k).toFixed(1) + ',' + y(val).toFixed(1));
    $('sparkLine').setAttribute('points', pts.join(' '));
    const dot = $('sparkDot');
    dot.setAttribute('cx', x(n - 1)); dot.setAttribute('cy', y(history[n - 1]));
    $('sparkMin').textContent = 'min ' + fmt(min, 1);
    $('sparkMax').textContent = 'max ' + fmt(max, 1);
  }

  async function poll() {
    const payload = await getJSON('json=1&after=' + lastId);
    if (!payload) return; // getJSON already showed why; keep the last values on screen
    if (payload.meter !== undefined && payload.meter !== meter) return; // asked before the meter was switched
    if (payload.ok) {
      payload.demo = false;
      render(payload);
    } else {
      // no row yet, or a DB error: show the reason without clearing the numbers on screen
      showError(payload.error || '', payload.error_kind);
      if (payload.error) {
        $('status').className = 'badge error';
        $('statusText').textContent = payload.error_kind ? 'Error' : 'DB error';
      } else if (lastTs === null) { // this meter has no readings at all yet
        showNoData();
      }
    }
  }

  /* =========================== SERVICES ========================= */
  // The bar at the top of the Live view: whether MariaDB and the poller run (systemctl on the Pi), and the
  // Stop reading / Shut down / Restart-or-Start buttons. A button asks for the password; the page then drops a
  // request that pzem-power.service carries out as root, and this script checks every 2 s until the services settle.
  const SVC_WORDS = { active: 'running', inactive: 'stopped', failed: 'failed', activating: 'starting',
                      deactivating: 'stopping', reloading: 'reloading' };
  const ACTIONS = {
    'stop-reading': {
      title: 'Stop reading the meter?', ok: 'Stop reading', busy: 'Stopping the poller, saving the last readings…',
      text: 'Stops pzem_read.py, so no more readings are taken. It saves its last readings first. '
          + 'MariaDB and the pages keep working. Start resumes reading.',
    },
    stop: {
      title: 'Shut down services?', ok: 'Shut down', busy: 'Stopping services, saving the last readings…',
      text: 'Stops the poller (it saves its last readings first), then MariaDB. This page keeps working. '
          + 'When it is done, it is safe to switch off the power.',
    },
    restart: {
      title: 'Restart services?', ok: 'Restart', busy: 'Restarting services…',
      text: 'Restarts MariaDB and the poller. Readings pause for a few seconds.',
    },
    start: {
      title: 'Start services?', ok: 'Start', busy: 'Starting services…',
      text: 'Starts whichever of MariaDB and the poller is stopped, so the meter is read again. '
          + 'Readings kept on the SD card while the database was down are loaded first.',
    },
    passwd: {
      title: 'Change password', ok: 'Change password',
      text: 'The password of the service buttons. Forgot it? Reset it over SSH with: sudo pzem-passwd',
    },
  };
  let svc = INITIAL.services || null; // last state from the Pi: { mariadb, poller, busy, installed, password_set }
  let svcAction = '';                 // the request being carried out, for the text while busy
  let svcWatch = 0;                   // timer that checks every 2 s until a request is done
  let dlgAction = '';                 // what the open popup will do

  /** Both services down and nothing changing: what "Shut down" leaves behind. */
  const svcStopped = () => !!svc && !svc.busy && svc.mariadb !== 'active' && svc.poller !== 'active';
  /** Only the poller down (e.g. after "Stop reading"): MariaDB and the pages still work, no new readings. */
  const readingStopped = () => !!svc && !svc.busy && svc.mariadb === 'active' && svc.poller !== 'active';
  /** Both running: the last button restarts them; otherwise it starts whichever is down. */
  const allUp = () => !!svc && svc.mariadb === 'active' && svc.poller === 'active';

  function applyServices() {
    if (!svc) return;
    const stopped = svcStopped(), notReading = readingStopped();
    $('view-live').classList.toggle('svc-stopped', stopped || notReading);
    if (stopped) {
      // the database is off on purpose: say so instead of showing it as an error
      $('status').className = 'badge stale';
      $('statusText').textContent = 'Stopped';
      $('sourceNote').textContent = 'Services stopped, no new readings';
      if (!$('view-live').hidden) showError('');
    } else if (notReading) {
      $('status').className = 'badge stale';
      $('statusText').textContent = 'Not reading';
      $('sourceNote').textContent = 'Meter reading stopped, no new readings';
    }
    if (!ADMIN) return; // the bar and its buttons are only on the admin page
    for (const [key, id] of [['mariadb', 'svcDb'], ['poller', 'svcPoller']]) {
      const s = svc[key];
      $(id).textContent = SVC_WORDS[s] || s;
      $(id + 'Dot').className = 'svc-dot' + (s === 'active' ? ' up' : s === 'failed' ? ' failed' : /ing$/.test(s) ? ' busy' : '');
    }
    const ready = svc.installed && svc.password_set;
    $('svcPause').disabled = !ready || svc.busy || svc.poller !== 'active';
    $('svcStop').disabled = !ready || svc.busy || stopped;
    $('svcStart').disabled = !ready || svc.busy;
    $('svcStart').textContent = allUp() ? 'Restart' : 'Start';
    let note = '';
    if (svc.busy) note = 'Services are changing state…';
    else if (stopped) note = 'MariaDB and pzem-collector are stopped.';
    else if (notReading) note = 'pzem-collector is not running, so no new readings. '
      + 'Start it over SSH: sudo systemctl start pzem-collector';
    else if (!allUp()) note = 'MariaDB is not running.';
    $('svcNote').textContent = note;
    $('svcNote').hidden = !note;
    $('svcBar').classList.toggle('stopped', stopped);
  }

  async function refreshServices() {
    const res = await getJSON('power=1');
    if (res && res.ok && res.services) {
      svc = res.services;
      applyServices();
    }
  }

  /** The Live view's own timer: the state of the services and, while they run, the newest readings. */
  let lastLive = Date.now();
  async function liveTick() {
    lastLive = Date.now();
    await refreshServices();
    if (!svcStopped()) {
      await poll();
      applyServices(); // after the readings, so "Not reading" is not replaced by "Live" or "Stale"
    }
  }

  /** After a request: check every 2 s until nothing is changing any more (2 min at most), then read again. */
  function watchServices(since = Date.now()) {
    clearTimeout(svcWatch);
    svcWatch = setTimeout(async () => {
      await refreshServices();
      if (svc && svc.busy && Date.now() - since < 120000) { watchServices(since); return; }
      svcAction = '';
      applyServices();
      if (!svcStopped()) {
        await poll();
        applyServices();
      }
    }, 2000);
  }

  function dlgMessage(text, info = false) {
    $('pwrMsg').textContent = text;
    $('pwrMsg').classList.toggle('info', info);
  }

  function openDialog(action) {
    dlgAction = action;
    const a = ACTIONS[action];
    $('pwrTitle').textContent = a.title;
    $('pwrText').textContent = a.text;
    $('pwrOk').textContent = a.ok;
    $('pwrOk').className = 'btn ' + (action === 'stop' ? 'danger' : 'primary');
    $('pwrOk').disabled = false;
    $('pwrPassLabel').textContent = action === 'passwd' ? 'Current password' : 'Password';
    for (const f of document.querySelectorAll('#pwrForm [data-passwd]')) f.hidden = action !== 'passwd';
    $('pwrChange').hidden = action === 'passwd';
    for (const id of ['pwrPass', 'pwrNew', 'pwrNew2']) $(id).value = '';
    dlgMessage('');
    if (!$('pwrDialog').open) $('pwrDialog').showModal();
    $('pwrPass').focus();
  }

  async function submitDialog(e) {
    e.preventDefault();
    const action = dlgAction, body = new FormData();
    if (!$('pwrPass').value) { dlgMessage('Type the password.'); $('pwrPass').focus(); return; }
    body.set('action', action);
    body.set('password', $('pwrPass').value);
    if (action === 'passwd') {
      const n1 = $('pwrNew').value;
      if (n1.length < MIN_PASS) { dlgMessage('The new password needs at least ' + MIN_PASS + ' characters.'); $('pwrNew').focus(); return; }
      if (n1 !== $('pwrNew2').value) { dlgMessage('The two new passwords are different.'); $('pwrNew2').focus(); return; }
      body.set('new_password', n1);
    }
    $('pwrOk').disabled = true;
    dlgMessage('Checking…', true);
    const res = await getJSON('power=1', { method: 'POST', body });
    $('pwrOk').disabled = false;
    if (!res) { dlgMessage('No answer from the Pi. Is it on the network?'); return; }
    if (!res.ok) {
      dlgMessage((res.error_kind ? res.error_kind + ': ' : '') + (res.error || 'refused'));
      $('pwrPass').select();
      return;
    }
    $('pwrDialog').close();
    if (action === 'passwd') {
      $('svcNote').textContent = 'Password changed.';
      $('svcNote').hidden = false;
      return;
    }
    svcAction = action;
    svc = Object.assign({}, res.services || svc, { busy: true });
    applyServices();
    watchServices();
  }

  /* =========================== BACKUP =========================== */
  // ?admin only. The Pi makes the file (mariadb-dump, gzipped) and the browser saves it like any download.
  let bkSeq = 0;     // check counter, so a slow older answer never enables the button for another choice
  let bkPlan = null; // the last check's answer for the choice on screen; null while none (or nothing to save)
  const BK_BYTES_PER_ROW = 8.5; // compressed size of one reading in a dump, measured on 04-11-2026

  function bkMessage(text, info = false) {
    $('bkMsg').textContent = text;
    $('bkMsg').classList.toggle('info', info);
  }

  /** The request for the choice on screen: ?backup=daily&date=D or ?backup=full. */
  function bkQuery() {
    const kind = document.querySelector('input[name="bkKind"]:checked').value;
    return 'backup=' + kind + (kind === 'daily' ? '&date=' + encodeURIComponent($('bkDate').value) : '');
  }

  /** Ask the Pi what the chosen backup would hold, and only then offer the download. */
  async function bkCheck() {
    const seq = ++bkSeq, daily = bkQuery().startsWith('backup=daily');
    bkPlan = null;
    $('bkOk').disabled = true;
    $('bkDate').disabled = !daily;
    if (daily && !$('bkDate').value) { bkMessage('Pick a day.'); return; }
    bkMessage('Counting the readings…', true);
    const res = await getJSON(bkQuery() + '&check=1');
    if (seq !== bkSeq) return; // the choice changed meanwhile
    if (!res) { bkMessage('No answer from the Pi. Is it on the network?'); return; }
    if (!res.ok) { bkMessage((res.error_kind ? res.error_kind + ': ' : '') + (res.error || 'refused')); return; }
    if (!res.rows) { bkMessage(daily ? 'No readings on that day.' : 'The table is empty.'); return; }
    const per = res.meters.map((m) => (METERS[m.meter] || 'meter ' + m.meter) + ' ' + fmt(m.rows, 0)).join(', ');
    const mb = (res.rows * BK_BYTES_PER_ROW) / 1048576;
    bkMessage(fmt(res.rows, 0) + ' readings (' + per + '), about ' + (mb < 0.1 ? '0.1' : fmt(mb, 1)) + ' MB: '
      + res.file, true);
    bkPlan = res;
    $('bkOk').disabled = false;
  }

  function openBackup() {
    const y = new Date(Date.now() + serverOffset * 1000 - 86400000); // yesterday: the last complete day
    const local = (d) => new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
    $('bkDate').value = local(y);
    $('bkDate').max = local(new Date(Date.now() + serverOffset * 1000));
    if (!$('bkDialog').open) $('bkDialog').showModal();
    bkCheck();
  }

  /** Hand the file to the browser: a plain link, so it streams to disk however large it is. */
  function startBackup(e) {
    e.preventDefault();
    if (!bkPlan) return;
    const a = document.createElement('a');
    a.href = '?' + bkQuery();
    a.download = bkPlan.file;
    document.body.appendChild(a);
    a.click();
    a.remove();
    $('bkDialog').close();
    $('svcNote').textContent = 'Backup downloading: ' + bkPlan.file + ' (' + fmt(bkPlan.rows, 0)
      + ' readings) to your Downloads folder.';
    $('svcNote').hidden = false;
  }

  /* =========================== HISTORY ========================== */
  let histPage = 1;
  let histSeq = 0; // request counter, so a slow older reply never replaces a newer page
  // "All meters": every meter's readings in one table, whatever the meter switch shows; remembered like the Graph's
  const MANY_METERS = Object.keys(METERS).length > 1;
  let histAll = false;
  try { histAll = MANY_METERS && localStorage.getItem('pzem.history.all') === '1'; } catch (err) { /* not remembered */ }

  function cell(text, cls) {
    const td = document.createElement('td');
    td.textContent = text;
    if (cls) td.className = cls;
    return td;
  }

  function pageButton(label, page, opts = {}) {
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'pg' + (opts.gap ? ' gap' : '');
    b.textContent = label;
    if (opts.aria) b.setAttribute('aria-label', opts.aria);
    if (opts.current) b.setAttribute('aria-current', 'page');
    if (opts.disabled || opts.gap) b.disabled = true;
    else b.addEventListener('click', () => loadHistory(page));
    return b;
  }

  async function loadHistory(page) {
    const seq = ++histSeq;
    const res = await getJSON('history=1&page=' + encodeURIComponent(page) + (histAll ? '&all=1' : ''));
    if (seq !== histSeq) return; // a newer request is on its way
    if (!res) return;
    if (!res.ok) { showError(res.error || 'Could not load history', res.error_kind); return; }
    showError('');
    histPage = res.page;

    const body = $('histBody');
    body.replaceChildren();
    if (!res.rows.length) {
      const tr = document.createElement('tr');
      const td = cell('No readings stored yet', 'empty');
      td.colSpan = 10;
      tr.appendChild(td);
      body.appendChild(tr);
    }
    for (const r of res.rows) {
      const tr = document.createElement('tr');
      const meterCell = cell(r.meter, 'num'); // the row's own meter column in the database
      if (METERS[r.meter]) meterCell.title = METERS[r.meter];
      tr.append(
        cell(r.id, 'num muted'),
        meterCell,
        cell(when(r.ts)),
        cell(fmt(r.voltage, 1), 'num'),
        cell(fmt(r.current, 3), 'num'),
        cell(fmt(r.power, 1), 'num'),
        cell(fmt(r.energy_wh, 0), 'num'),
        cell(fmt(r.frequency, 1), 'num'),
        cell(fmt(r.pf, 2), 'num'),
        r.alarm ? cell('Yes', 'alarm-yes') : cell('No', 'muted'),
      );
      body.appendChild(tr);
    }

    const from = res.total ? (res.page - 1) * res.per_page + 1 : 0;
    const to = Math.min(res.page * res.per_page, res.total);
    $('histInfo').textContent = (res.total ? fmt(res.total, 0) + ' readings' : 'No readings')
      + (res.all ? ' of all meters' : ' of ' + (METERS[res.meter] || 'meter ' + res.meter))
      + (res.total ? ', newest first' : '');
    $('histPageInfo').textContent = res.total
      ? 'Showing ' + fmt(from, 0) + '–' + fmt(to, 0) + ' of ' + fmt(res.total, 0) + ' · page ' + res.page + ' of ' + res.pages
      : '';

    // pager: First, Prev, a window of page numbers with gaps, Next, Last
    const pages = $('histPages');
    pages.replaceChildren();
    const p = res.page, n = res.pages;
    pages.append(
      pageButton('«', 1, { disabled: p === 1, aria: 'First page' }),
      pageButton('‹', p - 1, { disabled: p === 1, aria: 'Previous page' }),
    );
    const lo = Math.max(1, p - 2), hi = Math.min(n, p + 2);
    if (lo > 1) pages.append(pageButton('1', 1));
    if (lo > 2) pages.append(pageButton('…', 0, { gap: true }));
    for (let k = lo; k <= hi; k++) pages.append(pageButton(String(k), k, { current: k === p }));
    if (hi < n - 1) pages.append(pageButton('…', 0, { gap: true }));
    if (hi < n) pages.append(pageButton(String(n), n));
    pages.append(
      pageButton('›', p + 1, { disabled: p === n, aria: 'Next page' }),
      pageButton('»', n, { disabled: p === n, aria: 'Last page' }),
    );
  }

  /* ========================= AGGREGATION ======================== */
  const METRICS = [
    { key: 'voltage',   label: 'Voltage',      unit: 'V',  d: 1 },
    { key: 'current',   label: 'Current',      unit: 'A',  d: 3 },
    { key: 'power',     label: 'Power',        unit: 'W',  d: 1 },
    { key: 'energy_wh', label: 'Energy',       unit: 'Wh', d: 0 },
    { key: 'frequency', label: 'Frequency',    unit: 'Hz', d: 1 },
    { key: 'pf',        label: 'Power factor', unit: '',   d: 2 },
    { key: 'alarm',     label: 'Alarm',        unit: '',   d: 0 },
  ];
  const GROUPS = [
    { key: 'min', title: 'Minimum', note: 'lowest value recorded in the period' },
    { key: 'max', title: 'Maximum', note: 'highest value recorded in the period' },
    { key: 'avg', title: 'Average', note: 'mean of all readings in the period' },
  ];
  let aggRange = 'all';
  let aggSeq = 0; // request counter, so a slow older reply never replaces the range picked last

  function aggTile(metric, group, value, res) {
    let text, unit = metric.unit, hint = '';
    if (value === null) {
      text = '–';
    } else if (metric.key === 'energy_wh') {
      [text, unit] = energyParts(value);
      if (group === 'min') hint = 'Counter at start';
      if (group === 'max') hint = 'Counter at end';
      if (group === 'avg') {
        const used = res.max.energy_wh - res.min.energy_wh;
        hint = 'Used in period ' + energyParts(used).join(' ');
      }
    } else if (metric.key === 'alarm') {
      if (group === 'avg') { text = fmt(value * 100, 1); unit = '%'; hint = 'of readings in alarm'; }
      else { text = value ? 'Yes' : 'No'; hint = group === 'max' ? (value ? 'Alarm seen' : 'Never in alarm') : ''; }
    } else if (metric.key === 'current') {
      text = fmt(value, 3); hint = fmt(value * 1000, 0) + ' mA';
    } else {
      // averages get one extra decimal so small changes stay visible
      text = fmt(value, metric.d + (group === 'avg' ? 1 : 0));
    }

    const card = document.createElement('div');
    card.className = 'card tile';
    const label = document.createElement('div'); label.className = 'label'; label.textContent = metric.label;
    const val = document.createElement('div'); val.className = 'value';
    const num = document.createElement('span'); num.textContent = text;
    val.appendChild(num);
    if (unit && value !== null) { const u = document.createElement('span'); u.className = 'unit'; u.textContent = unit; val.appendChild(u); }
    const h = document.createElement('div'); h.className = 'hint'; h.textContent = hint;
    card.append(label, val, h);
    if (metric.key === 'pf' && value !== null) {
      const m = document.createElement('div'); m.className = 'meter';
      const bar = document.createElement('i'); bar.style.width = Math.max(0, Math.min(1, value)) * 100 + '%';
      m.appendChild(bar); card.appendChild(m);
    }
    return card;
  }

  function buildRangeButtons() {
    const box = $('aggRanges');
    for (const [key, label] of Object.entries(RANGES)) {
      const b = document.createElement('button');
      b.type = 'button'; b.setAttribute('role', 'tab'); b.dataset.range = key; b.textContent = label;
      b.setAttribute('aria-selected', String(key === aggRange));
      b.addEventListener('click', () => { aggRange = key; loadAgg(); });
      box.appendChild(b);
    }
  }

  async function loadAgg() {
    for (const b of $('aggRanges').children) b.setAttribute('aria-selected', String(b.dataset.range === aggRange));
    const seq = ++aggSeq;
    const res = await getJSON('agg=1&range=' + encodeURIComponent(aggRange));
    if (seq !== aggSeq) return; // a newer request is on its way
    if (!res) return;
    if (!res.ok) { showError(res.error || 'Could not load aggregates', res.error_kind); return; }
    showError('');

    $('aggSummary').textContent = res.count
      ? fmt(res.count, 0) + ' readings, ' + res.range_label.toLowerCase() + ', from ' + when(res.first_ts) + ' to ' + when(res.last_ts)
      : 'No readings in ' + res.range_label.toLowerCase() + '.';

    const groups = $('aggGroups');
    groups.replaceChildren();
    if (!res.count) return;
    for (const g of GROUPS) {
      const sec = document.createElement('section');
      sec.className = 'agg-group';
      const head = document.createElement('div'); head.className = 'agg-head';
      const h2 = document.createElement('h2'); h2.textContent = g.title;
      const note = document.createElement('span'); note.className = 'sub'; note.textContent = g.note;
      head.append(h2, note);
      const grid = document.createElement('div'); grid.className = 'agg-grid';
      for (const m of METRICS) grid.appendChild(aggTile(m, g.key, res[g.key][m.key], res));
      sec.append(head, grid);
      groups.appendChild(sec);
    }
  }

  /* ============================ GRAPH =========================== */
  const GRAPH_METRICS = [
    { key: 'power',     label: 'Power',        unit: 'W',  d: 1, zero: true },
    { key: 'voltage',   label: 'Voltage',      unit: 'V',  d: 1 },
    { key: 'current',   label: 'Current',      unit: 'A',  d: 3, zero: true },
    { key: 'energy_wh', label: 'Energy',       unit: 'Wh', d: 0, zero: true, bars: true },
    { key: 'frequency', label: 'Frequency',    unit: 'Hz', d: 1 },
    { key: 'pf',        label: 'Power factor', unit: '',   d: 2 },
  ];
  // "All meters": the meters drawn, in the order of COMPARE. p = the meter's raw bucket in a merged point, v = its
  // value in a series point, el = its bar there, cls = its colour; name in the key and tooltip, short after a
  // measurement ("Power meter 1")
  const SIDES = (COMPARE || []).map((n, i) => ({
    p: 'm' + (i + 1), v: i ? 'avg' + (i + 1) : 'avg', el: i ? 'el' + (i + 1) : 'el', cls: 'm' + (i + 1),
    name: METERS[n], short: METERS[n].toLowerCase(), key: METERS[n],
  }));
  const BAR_ELS = ['el', 'el2', 'el3'];
  const PAIR_SECS = 0.15;   // single readings of the meters this close in time are one point (polled together)
  const GRAPH_SPANS = { day: 86400, week: 7 * 86400, month: 30 * 86400 };
  const SVG_NS = 'http://www.w3.org/2000/svg';
  const HM = { hour: '2-digit', minute: '2-digit' };
  const HMS = { ...HM, second: '2-digit' };
  const HMS_MS = { ...HMS, fractionalSecondDigits: 3 };
  const DAY_MONTH = { day: 'numeric', month: 'short' };
  let gRange = 'day', gMetric = 'power';
  let gFrom = 0, gTo = 0; // window on screen, unix seconds
  let gFollow = true;     // window ends now and moves forward with the auto refresh
  let gData = null;       // last ?graph=1 response; metric switches and resizes redraw from it
  let gSeq = 0;           // request counter, so a slow older response never replaces a newer one
  let gHover = null;      // points and scales of the drawn chart, for the tooltip
  let gTip = -1;          // index of the point in the tooltip, -1 when hidden
  const GRAPH_MIN_SPAN = 10;  // closest zoom: 10 seconds (about 30 readings, each one its own point)
  let gZoomBase = null;   // window before the first zoom step, for "Reset zoom"; null when not zoomed
  let gZoomTimer = 0;     // zooming redraws at once and fetches the finer data shortly after the last step
  let gDrag = null;       // {x0, x1} in px while a range to zoom into is being dragged out
  // "Low / high": also show each point's lowest and highest reading (band, tooltip, table). Off by default:
  // just the line, its axis fitted to it. Remembered per browser.
  let gLowHigh = false;
  try { gLowHigh = localStorage.getItem('pzem.graph.lowHigh') === '1'; } catch (err) { /* e.g. a private window */ }
  // "All meters": every meter together (needs COMPARE). Remembered per browser.
  let gCompare = false;
  try { gCompare = !!COMPARE && localStorage.getItem('pzem.graph.compare') === '1'; } catch (err) { /* not remembered */ }
  // "One by one" (only with "All meters"): each meter in its own panel instead of all lines in one. Not remembered:
  // off after a reload and whenever "All meters" is switched on or off.
  let gOneByOne = false;

  const nowTs = () => Math.floor(Date.now() / 1000 + serverOffset);
  const fmtDT = (ts, opts) => new Date(ts * 1000).toLocaleString(undefined, opts);
  const decimals = (n) => { const s = String(n); return s.includes('.') ? s.length - s.indexOf('.') - 1 : 0; };

  function stepText(s) {
    if (s === 0) return 'reading'; // short windows: every reading is its own point
    if (s < 60) return s + ' s';
    if (s < 3600) return s / 60 + ' min';
    if (s < 86400) return s / 3600 + ' h';
    if (s === 604800) return '1 week';
    return s / 86400 + (s === 86400 ? ' day' : ' days');
  }

  /** Weekday, date and time (to the second when `secs`); the year only when it is not this year. */
  function longWhen(ts, secs = false) {
    const o = { weekday: 'short', ...DAY_MONTH, ...(secs ? HMS : HM) };
    if (new Date(ts * 1000).getFullYear() !== new Date().getFullYear()) o.year = 'numeric';
    return fmtDT(ts, o);
  }
  const bucketLabel = (t, step) => fmtDT(t, step < 60 ? { ...DAY_MONTH, ...HMS } : step < 86400 ? { ...DAY_MONTH, ...HM } : DAY_MONTH);
  function bucketRange(t, step) {
    if (step === 0) return fmtDT(t, { weekday: 'short', ...DAY_MONTH, ...HMS_MS });
    if (step < 60) return fmtDT(t, { weekday: 'short', ...DAY_MONTH, ...HMS }) + ' – ' + fmtDT(t + step, HMS);
    if (step < 86400) return fmtDT(t, { weekday: 'short', ...DAY_MONTH, ...HM }) + ' – ' + fmtDT(t + step, HM);
    return fmtDT(t, { weekday: 'short', ...DAY_MONTH }) + (step > 86400 ? ' – ' + fmtDT(t + step - 1, DAY_MONTH) : '');
  }
  /**
   * When a point was read: its bucket's span, or a single reading's time to the millisecond. Readings saved
   * before milliseconds were kept share a whole second (k / of from the server): "reading 2 of 3" instead.
   */
  function pointWhen(p, step) {
    if (step || !p.of) return bucketRange(p.t, step);
    return fmtDT(Math.floor(p.t), { weekday: 'short', ...DAY_MONTH, ...HMS }) + ', reading ' + p.k + ' of ' + p.of;
  }

  /** unix time <-> value of an <input type="datetime-local"> (local time, to the minute) */
  function toInput(ts) {
    const d = new Date(ts * 1000);
    d.setMinutes(d.getMinutes() - d.getTimezoneOffset());
    return d.toISOString().slice(0, 16);
  }
  const fromInput = (v) => (v ? Math.floor(new Date(v).getTime() / 1000) : NaN);

  function svgEl(tag, attrs, parent) {
    const e = document.createElementNS(SVG_NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    parent.appendChild(e);
    return e;
  }

  /** Round axis values covering lo..hi, at most `count` steps apart, and the step between them. */
  function niceTicks(lo, hi, count) {
    if (hi - lo < 1e-9) {
      const pad = Math.abs(hi) * 0.05 || 1;
      if (lo !== 0) lo -= pad;
      hi += pad;
    }
    const mag = 10 ** Math.floor(Math.log10((hi - lo) / count));
    const fits = (s) => Math.ceil(hi / s - 1e-9) - Math.floor(lo / s + 1e-9) <= count;
    const step = [1, 2, 2.5, 5].map((k) => k * mag).find(fits) || 10 * mag;
    const ticks = [];
    for (let k = Math.floor(lo / step + 1e-9); k <= Math.ceil(hi / step - 1e-9); k++) ticks.push(+(k * step).toFixed(10));
    return { ticks, step: +step.toFixed(10) };
  }

  /** Time axis marks between from and to, at most maxTicks, on round local times (hours, midnights, Mondays, 1st of month). */
  function timeTicks(from, to, maxTicks) {
    const span = to - from, out = [];
    const off = -new Date(from * 1000).getTimezoneOffset() * 60;
    const s = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200].find((v) => span / v <= maxTicks);
    if (s) {
      for (let t = Math.ceil((from + off) / s) * s - off; t <= to; t += s) {
        const midnight = (t + off) % 86400 === 0;
        out.push({ t, label: fmtDT(t, midnight ? DAY_MONTH : s < 60 ? HMS : HM), strong: midnight });
      }
      return out;
    }
    const d = new Date(from * 1000);
    d.setHours(0, 0, 0, 0);
    const days = [1, 2, 7, 14].find((v) => span / (v * 86400) <= maxTicks);
    if (days) {
      if (d.getTime() < from * 1000) d.setDate(d.getDate() + 1);
      if (days >= 7) while (d.getDay() !== 1) d.setDate(d.getDate() + 1); // weeks start on Monday
      for (; d.getTime() <= to * 1000; d.setDate(d.getDate() + days)) {
        out.push({ t: d.getTime() / 1000, label: d.toLocaleDateString(undefined, DAY_MONTH) });
      }
      return out;
    }
    const months = [1, 2, 3, 6].find((v) => span / (v * 30 * 86400) <= maxTicks) || 12;
    d.setDate(1);
    if (d.getTime() < from * 1000) d.setMonth(d.getMonth() + 1);
    while (d.getMonth() % months) d.setMonth(d.getMonth() + 1);
    for (; d.getTime() <= to * 1000; d.setMonth(d.getMonth() + months)) {
      const jan = d.getMonth() === 0;
      out.push({ t: d.getTime() / 1000, label: d.toLocaleDateString(undefined, jan ? { month: 'short', year: 'numeric' } : { month: 'short' }), strong: jan });
    }
    return out;
  }

  /** Column from the baseline up to y, rounded (radius r) at the top only. */
  function barPath(x, y, w, h, r) {
    r = Math.min(r, w / 2, h);
    return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
  }

  /**
   * One point per bucket for metric m: {t, n, min, max, avg}; for energy, avg is the Wh used in the bucket.
   * k / of: a single reading that shares its whole second with others (see pointWhen()).
   */
  function graphSeries(m) {
    if (gData.compare) return gData.buckets.map((p) => comparePoint(m, p));
    return gData.buckets.map((b) => {
      if (m.bars) return { t: b.t, n: b.n, min: null, max: null, avg: b.used_wh, k: b.k, of: b.of };
      const [min, max, avg] = b[m.key];
      return { t: b.t, n: b.n, min, max, avg, k: b.k, of: b.of };
    });
  }

  /** The measurement picked, or power while the data for it is still on its way. */
  const shownMetric = () => GRAPH_METRICS.find((g) => g.key === gMetric) || GRAPH_METRICS[0];

  /**
   * "All meters": the meters' replies (in SIDES order) as one list of points {t, n, k, of, m1, m2, m3}: each meter's
   * bucket or reading, null where that meter has nothing. Buckets of all start at the same times; single readings
   * (step 0) are one point when read within PAIR_SECS of each other, as the poller reads them together.
   */
  function mergeCompare(replies) {
    const step = replies[0].step, lists = replies.map((r) => r.buckets), at = lists.map(() => 0), out = [];
    for (;;) {
      const heads = lists.map((list, s) => list[at[s]]);
      const left = heads.filter(Boolean);
      if (!left.length) break;
      // the earliest bucket or reading left, with each other meter's that belongs to the same time
      const t0 = Math.min(...left.map((h) => h.t));
      const hits = heads.map((h) => (h && (step ? h.t === t0 : h.t - t0 <= PAIR_SECS) ? h : null));
      hits.forEach((h, s) => { if (h) at[s]++; });
      const o = hits.find(Boolean);
      const point = { t: o.t, n: Math.max(...hits.map((h) => (h ? h.n : 0))), k: o.k, of: o.of };
      SIDES.forEach((s, i) => { point[s.p] = hits[i]; });
      out.push(point);
    }
    return { from: replies[0].from, to: replies[0].to, step, compare: true, buckets: out };
  }

  /** One merged point for metric m: avg = the first meter's value, avg2 = the second's, avg3 = the third's. */
  function comparePoint(m, p) {
    const o = { t: p.t, n: p.n, k: p.k, of: p.of, min: null, max: null, avg: null, avg2: null, avg3: null };
    for (const s of SIDES) {
      const r = p[s.p];
      o[s.v] = !r ? null : m.bars ? r.used_wh : r[m.key][2];
    }
    return o;
  }

  function statTile(label, value, unit, hint) {
    const card = document.createElement('div');
    card.className = 'card tile';
    const l = document.createElement('div'); l.className = 'label'; l.textContent = label;
    const v = document.createElement('div'); v.className = 'value';
    const n = document.createElement('span'); n.textContent = value;
    v.appendChild(n);
    if (unit) { const u = document.createElement('span'); u.className = 'unit'; u.textContent = unit; v.appendChild(u); }
    const h = document.createElement('div'); h.className = 'hint'; h.textContent = hint;
    card.append(l, v, h);
    return card;
  }

  /** Lowest {v, t}, highest {v, t} and reading-weighted average {v} of metric m over pts (bars: per bucket). */
  function seriesStats(m, pts) {
    let lo = null, hi = null, sum = 0, weight = 0;
    for (const p of pts) {
      const a = m.bars ? p.avg : p.min, b = m.bars ? p.avg : p.max, w = m.bars ? 1 : p.n;
      if (!lo || a < lo.v) lo = { v: a, t: p.t };
      if (!hi || b > hi.v) hi = { v: b, t: p.t };
      sum += p.avg * w;
      weight += w;
    }
    return { lo, hi, avg: weight ? { v: sum / weight } : null, weight };
  }

  /** Energy used in the whole window: the bars plus what the meter counted while nothing was logged. */
  function energyTile(hasData) {
    const gapWh = gData.buckets.reduce((s, b) => s + b.gap_wh, 0);
    const [eText, eUnit] = hasData ? energyParts(gData.buckets.reduce((s, b) => s + b.used_wh, gapWh)) : ['–', ''];
    return statTile('Energy used', eText, eUnit,
      !hasData ? '' : gapWh ? 'incl. ' + energyParts(gapWh).join(' ') + ' while not logging' : 'in this period');
  }

  function graphStats(m, pts, step) {
    const { lo, hi, avg, weight } = seriesStats(m, pts);
    const num = (e, extra = 0) => (e ? fmt(e.v, m.d + extra) : '–');
    const near = (e) => (e ? (step > 60 ? 'around ' : 'at ') + bucketLabel(e.t, step) : '');
    const unit = pts.length ? m.unit : '';
    const per = m.bars ? ' per ' + stepText(step) : '';
    $('graphStats').classList.remove('six');
    $('graphStats').replaceChildren(
      statTile('Average' + per, num(avg, m.bars ? 1 : 0), unit,
        pts.length ? (m.bars ? fmt(pts.length, 0) + ' intervals' : fmt(weight, 0) + ' readings') : ''),
      statTile('Lowest' + per, num(lo), unit, near(lo)),
      statTile('Highest' + per, num(hi), unit, near(hi)),
      energyTile(pts.length > 0),
    );
  }

  /** "All": the energy used, and every other measurement's average with its lowest and highest. */
  function graphStatsAll() {
    const has = gData.buckets.length > 0;
    $('graphStats').classList.add('six');
    $('graphStats').replaceChildren(...GRAPH_METRICS.map((m) => {
      if (m.bars) return energyTile(has);
      const { lo, hi, avg } = seriesStats(m, graphSeries(m));
      return statTile('Average ' + m.label.toLowerCase(), avg ? fmt(avg.v, m.d) : '–', has ? m.unit : '',
        lo ? 'lowest ' + fmt(lo.v, m.d) + ', highest ' + fmt(hi.v, m.d) : '');
    }));
  }

  /**
   * "All meters" tiles: each meter's voltage (average, lowest, highest), then each meter's energy: everything it
   * counted in the window, gaps in the log included.
   */
  function graphStatsCompare() {
    const P = gData.buckets;
    const volts = (s) => {
      let lo = null, hi = null, sum = 0, n = 0;
      for (const p of P) {
        const r = p[s.p];
        if (!r) continue;
        lo = lo === null ? r.voltage[0] : Math.min(lo, r.voltage[0]);
        hi = hi === null ? r.voltage[1] : Math.max(hi, r.voltage[1]);
        sum += r.voltage[2] * r.n;
        n += r.n;
      }
      return statTile(s.name + ' voltage',
        n ? fmt(sum / n, 1) : '–', n ? 'V' : '', n ? 'lowest ' + fmt(lo, 1) + ', highest ' + fmt(hi, 1) : 'no readings in this period');
    };
    const energy = (s) => {
      const seen = P.filter((p) => p[s.p]);
      const [eText, eUnit] = seen.length ? energyParts(seen.reduce((sum, p) => sum + p[s.p].used_wh + p[s.p].gap_wh, 0)) : ['–', ''];
      return statTile(s.name + ' energy', eText, eUnit, seen.length ? 'used in this period' : 'no readings in this period');
    };
    // with three meters: three tiles a row, voltages first, then energy
    $('graphStats').classList.toggle('six', SIDES.length > 2);
    $('graphStats').replaceChildren(...SIDES.map(volts), ...SIDES.map(energy));
  }

  /** "All meters" table: each measurement of every meter. */
  function graphTableCompare(all, m, step) {
    const ms = all ? GRAPH_METRICS : [m];
    const cols = ['Time'];
    for (const x of ms) {
      const u = x.unit ? ' (' + x.unit + ')' : '', name = x.bars ? 'Energy used' : x.label;
      cols.push(...SIDES.map((s) => name + ' ' + s.short + u));
    }
    const series = ms.map((x) => graphSeries(x));
    const val = (v, d) => cell(v === null ? '–' : fmt(v, d), 'num');
    fillTable(cols, gData.buckets.map((p, i) => {
      const tr = document.createElement('tr');
      tr.append(cell(pointWhen(p, step)));
      ms.forEach((x, k) => tr.append(...SIDES.map((s) => val(series[k][i][s.v], x.d))));
      return tr;
    }));
  }

  /** The "Show as table" view: column names (all but the first right-aligned), then one row per bucket. */
  function fillTable(cols, rows) {
    $('graphTableHead').replaceChildren(...cols.map((c, i) => {
      const th = document.createElement('th');
      th.textContent = c;
      if (i) th.className = 'num';
      return th;
    }));
    const body = $('graphTableBody');
    body.replaceChildren(...rows);
    if (!rows.length) {
      const tr = document.createElement('tr');
      const td = cell('No readings in this period', 'empty');
      td.colSpan = cols.length;
      tr.appendChild(td);
      body.appendChild(tr);
    }
  }

  function graphTable(m, pts, step) {
    const u = m.unit ? ' (' + m.unit + ')' : '';
    const range = !m.bars && gLowHigh;
    fillTable(m.bars ? ['Time', 'Used (Wh)', 'Readings'] : ['Time', 'Average' + u, ...(range ? ['Lowest' + u, 'Highest' + u] : []), 'Readings'],
      pts.map((p) => {
        const tr = document.createElement('tr');
        tr.append(cell(pointWhen(p, step)), cell(fmt(p.avg, m.d), 'num')); // energy: m.d is 0
        if (range) tr.append(cell(fmt(p.min, m.d), 'num'), cell(fmt(p.max, m.d), 'num'));
        tr.append(cell(fmt(p.n, 0), 'num muted'));
        return tr;
      }));
  }

  /** "All": every measurement's average per bucket side by side (energy: Wh used in the bucket). */
  function graphTableAll(step) {
    const series = GRAPH_METRICS.map((m) => graphSeries(m));
    fillTable(['Time', ...GRAPH_METRICS.map((m) => (m.bars ? 'Energy used (Wh)' : m.label + (m.unit ? ' (' + m.unit + ')' : ''))), 'Readings'],
      gData.buckets.map((b, i) => {
        const tr = document.createElement('tr');
        tr.append(cell(pointWhen(b, step)), ...GRAPH_METRICS.map((m, k) => cell(fmt(series[k][i].avg, m.d), 'num')),
          cell(fmt(b.n, 0), 'num muted'));
        return tr;
      }));
  }

  function keyItem(cls, text) {
    const s = document.createElement('span');
    const i = document.createElement('i');
    i.className = cls;
    s.append(i, text);
    return s;
  }

  /** Everything below the range bar, from gData: title, tiles, key, chart, table. */
  /** Panel title, e.g. "Voltage (V)", "Energy used per 30 min (Wh)". */
  const metricTitle = (m, step) => (m.bars ? 'Energy used per ' + stepText(step) + ' (Wh)' : m.label + (m.unit ? ' (' + m.unit + ')' : ''));

  function renderGraph() {
    const all = gMetric === 'all';
    const cmp = !!gData.compare;
    const m = all ? null : shownMetric();
    const step = gData.step;
    const title = (all ? 'All readings' : metricTitle(m, step))
      + (cmp ? ', all meters' + (gOneByOne ? ', one by one' : '') : '');
    $('graphTitle').textContent = title;
    $('graphStep').textContent = step ? '1 point = ' + stepText(step) : '1 point = 1 reading';
    // each measurement keeps its own colour in every view; in "All" every panel title carries its colour,
    // so the key (line = average, band = range) stays neutral
    $('view-graph').style.setProperty('--series', all ? 'var(--ink-2)' : 'var(--c-' + m.key + ')');
    $('graphKey').replaceChildren(...(cmp
      ? SIDES.map((s) => keyItem('k-line ' + s.cls, s.key))
      : m && m.bars ? [] : [keyItem('k-line', step ? 'Average per ' + stepText(step) : 'Each reading'),
        ...(gLowHigh ? [keyItem('k-band', 'Lowest to highest')] : [])]));
    $('graphEmpty').textContent = 'No readings between ' + longWhen(gData.from) + ' and ' + longWhen(gData.to);
    $('graphEmpty').hidden = gData.buckets.length > 0;
    $('graphChart').setAttribute('aria-label', title + ', ' + longWhen(gData.from) + ' to ' + longWhen(gData.to)
      + '. Left and right arrow keys read each point, + and − zoom, 0 resets the zoom; "Show as table" lists them all.');
    if (cmp) {
      graphStatsCompare();
      graphTableCompare(all, m, step);
    } else if (all) {
      graphStatsAll();
      graphTableAll(step);
    } else {
      const pts = graphSeries(m);
      graphStats(m, pts, step);
      graphTable(m, pts, step);
    }
    drawGraph();
  }

  /**
   * The SVG chart only; also redrawn when the card changes width. It always shows the window gFrom..gTo:
   * right after a zoom step that runs ahead of gData, which is then drawn stretched / clipped until the
   * finer data for the new window arrives.
   */
  function drawGraph() {
    const W = $('graphChart').clientWidth, svg = $('graphSvg');
    if (!gData || W < 100) return;
    $('graphTip').hidden = true;
    gTip = -1;
    const all = gMetric === 'all';
    const cmp = !!gData.compare; // all meters: one line (or bar) for each, in their own colours
    const metrics = all ? GRAPH_METRICS : [shownMetric()];
    const from = gFrom, to = gTo, step = gData.step;
    // the panels: one per measurement (side null: with all meters every meter's line is in it). "One by one": one
    // per meter and measurement instead (side = that meter), grouped by measurement (power of every meter, then
    // voltage of every meter, ...)
    const rows = cmp && gOneByOne
      ? metrics.flatMap((m) => SIDES.map((s) => ({ m, side: s })))
      : metrics.map((m) => ({ m, side: null }));
    const stacked = rows.length > 1; // several panels: each with a title row
    // the panels share the time axis: the single view is one tall panel; "All" stacks short ones and "One by one"
    // medium ones, each with its own value scale (volts, amps and watts can never share one axis; a meter that
    // draws little still fills its own panel)
    const L = 56, R = 8, T = 10, B = 28, pw = W - L - R;
    const HEAD = stacked ? 20 : 0, GAP = stacked ? 12 : 0; // panel title row, space between panels
    const ph = all ? (W < 600 ? 56 : 64) : stacked ? (W < 600 ? 100 : 130) : (W < 600 ? 240 : 320) - T - B;
    const H = T + rows.length * (HEAD + ph + GAP) - GAP + B, bottom = H - B;
    const x = (t) => L + ((t - from) / (to - from)) * pw;
    // centre of the part of a bucket inside the window (so an edge bucket's point stays on screen)
    const mid = (p) => {
      const a = Math.max(p.t, from), b = Math.min(p.t + step, to);
      return a < b ? (x(a) + x(b)) / 2 : x(p.t + step / 2);
    };

    svg.replaceChildren();
    svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
    svg.setAttribute('height', H);
    const defs = svgEl('defs', {}, svg);

    const panels = rows.map(({ m, side }, k) => {
      const top = T + HEAD + k * (HEAD + ph + GAP); // top of this panel's plot
      const pts = graphSeries(m);
      const vis = pts.filter((p) => p.t + step > from && p.t < to); // buckets at least partly on screen
      // its colour: in "One by one" its meter's, in "All" its measurement's
      const g = svgEl('g', side ? { class: side.cls } : all ? { style: `--series: var(--c-${m.key})` } : {}, svg);

      // value axis: magnitudes (power, current, energy) start at 0, the rest hug the data on screen
      // (the line alone, or the line with its lowest-to-highest band when "Low / high" is on)
      const vals = vis.flatMap((p) => (side ? [p[side.v]] : cmp ? SIDES.map((s) => p[s.v])
        : m.bars || !gLowHigh ? [p.avg] : [p.min, p.max]))
        .filter((v) => v !== null && v !== undefined);
      let lo = vals.length ? Math.min(...vals) : 0;
      const hi = vals.length ? Math.max(...vals) : 1;
      if (m.zero) lo = Math.min(0, lo);
      const { ticks, step: yStep } = niceTicks(lo, hi, ph < 100 ? 2 : ph < 200 ? 4 : 5);
      const y0 = ticks[0], y1 = ticks[ticks.length - 1];
      const y = (v) => top + ph - ((v - y0) / (y1 - y0)) * ph;
      const compact = Math.max(...ticks.map(Math.abs)) >= 10000; // 10K / 20K; below that 1,250 reads better than 1.25K
      for (const v of ticks) {
        svgEl('line', { class: 'gridline', x1: L, x2: L + pw, y1: y(v), y2: y(v) }, g);
        const label = svgEl('text', { class: 'axis-text', x: L - 8, y: y(v) + 4, 'text-anchor': 'end' }, g);
        label.textContent = v === 0 ? '0' : compact ? fmt(v / 1000, decimals(+(yStep / 1000).toFixed(10))) + 'K' : fmt(v, decimals(yStep));
      }
      if (stacked) { // the title names the panel; the swatch beside it ties the colour to it
        if (m.bars) svgEl('rect', { class: 'swatch block', x: L, y: top - 16, width: 10, height: 10, rx: 2 }, g);
        else svgEl('line', { class: 'swatch', x1: L, x2: L + 12, y1: top - 11, y2: top - 11 }, g);
        svgEl('text', { class: 'panel-title', x: L + 18, y: top - 7 }, g).textContent = !side ? metricTitle(m, step)
          : all ? metricTitle(m, step) + ' · ' + side.name : side.key;
      }

      // data marks are clipped to the plot, so buckets just outside a zoomed window never paint over the axes
      const clip = svgEl('clipPath', { id: 'graphClip' + k }, defs);
      svgEl('rect', stacked ? { x: L, y: top - 3, width: pw, height: ph + 6 } : { x: L, y: 0, width: pw, height: T + ph + 4 }, clip);
      const marks = svgEl('g', { 'clip-path': `url(#graphClip${k})` }, g);
      if (m.bars) {
        const slot = (pw * step) / (to - from);
        const bw = Math.min(24, Math.max(1, slot - (slot >= 4 ? 2 : 0)));
        // all meters: their bars side by side in each slot, in SIDES order (before on the left); one by one: its own
        const sets = side ? [[side.v, side.el, 'bar ' + side.cls, 0]]
          : cmp ? SIDES.map((s, i) => [s.v, s.el, 'bar ' + s.cls, i - (SIDES.length - 1) / 2]) : [['avg', 'el', 'bar', 0]];
        const w = cmp && !side ? bw / SIDES.length : bw;
        for (const p of vis) {
          for (const [key, el, cls, off] of sets) {
            if (p[key] === null) continue;
            const yt = y(Math.max(0, p[key]));
            p[el] = svgEl('path', { class: cls, d: barPath(mid(p) + off * w - w / 2, yt, w, y(0) - yt, w >= 8 ? 4 : 0) }, marks);
          }
        }
      } else {
        // one line per meter with all meters (avg, avg2, avg3 in SIDES order; one by one: only the panel's own
        // meter), else the average with its band. Runs of points: a logging gap (more than GRAPH_GAP s, or a
        // whole bucket, without readings) leaves a break, never a straight line across it
        const lines = side ? [[side.v, ' ' + side.cls]] : cmp ? SIDES.map((s) => [s.v, ' ' + s.cls]) : [['avg', '']];
        for (const [key, who] of lines) {
          const own = pts.filter((p) => p[key] !== null && p[key] !== undefined);
          let run = [];
          const flush = () => {
            if (!run.length) return;
            const at = (p, v) => mid(p).toFixed(1) + ',' + y(v).toFixed(1);
            if (gLowHigh && !cmp) {
              const band = run.map((p) => at(p, p.max)).concat(run.map((p) => at(p, p.min)).reverse());
              svgEl('path', { class: 'band', d: 'M' + band.join('L') + 'Z' }, marks);
            }
            if (run.length === 1) svgEl('circle', { class: 'dot' + who, r: 4, cx: mid(run[0]), cy: y(run[0][key]) }, marks);
            else svgEl('path', { class: 'line' + who, d: 'M' + run.map((p) => at(p, p[key])).join('L') }, marks);
            // every reading on its own (step 0): a small mark on each, while they are at least 4 px apart
            if (!step && run.length > 1 && vis.length * 4 <= pw) {
              for (const p of run) if (p.t > from && p.t < to) svgEl('circle', { class: 'pt' + who, r: 2.5, cx: mid(p), cy: y(p[key]) }, marks);
            }
            run = [];
          };
          own.forEach((p, i) => { // all points, not only vis, so a line runs on past the window edge
            if (i && p.t - own[i - 1].t > Math.max(step, GRAPH_GAP)) flush();
            run.push(p);
          });
          flush();
        }
      }
      return { m, side, pts: vis, y, g };
    });

    for (const tk of timeTicks(from, to, Math.max(2, Math.floor(pw / 90)))) {
      const tx = x(tk.t);
      if (tx < L + 12 || tx > W - 30) continue; // keep edge labels inside the card
      svgEl('line', { class: 'gridline', x1: tx, x2: tx, y1: bottom, y2: bottom + 4 }, svg);
      const label = svgEl('text', { class: 'axis-text' + (tk.strong ? ' strong' : ''), x: tx, y: H - 8, 'text-anchor': 'middle' }, svg);
      label.textContent = tk.label;
    }

    // drag selection and crosshair run through every panel; one hover dot per line, in its panel's colour
    const first = T + HEAD;
    const sel = svgEl('rect', { class: 'sel', x: 0, y: first, width: 0, height: bottom - first, visibility: 'hidden' }, svg);
    const cross = svgEl('line', { class: 'cross', x1: 0, x2: 0, y1: first, y2: bottom, visibility: 'hidden' }, svg);
    for (const pn of panels) {
      if (pn.m.bars) continue;
      // all meters: a dot on each meter's line; one by one: on the panel's own meter's line
      const sides = pn.side ? [pn.side] : cmp ? SIDES : null;
      pn.dots = (sides || [{ v: 'avg', cls: '' }]).map((s) => ({ v: s.v,
        el: svgEl('circle', { class: s.cls ? 'dot ' + s.cls : 'dot', r: 4, cx: 0, cy: 0, visibility: 'hidden' }, svg) }));
      if (!sides && all) pn.dots[0].el.setAttribute('style', `--series: var(--c-${pn.m.key})`);
    }
    // px <-> time for the pointer; pts are only the buckets on screen (the same buckets in every panel)
    const tAt = (px) => from + ((Math.max(L, Math.min(L + pw, px)) - L) / pw) * (to - from);
    gHover = { all, cmp, panels, pts: panels[0].pts, step, mid, tAt, sel, cross, W, L, pw };
  }

  function showTip(i) {
    const h = gHover;
    if (!h || !h.pts.length) return;
    gTip = Math.max(0, Math.min(h.pts.length - 1, i));
    const p = h.pts[gTip], cx = h.mid(p); // time and reading count are the same in every panel
    for (const pn of h.panels) {
      const q = pn.pts[gTip];
      for (const o of pn.pts) for (const el of BAR_ELS) if (o[el]) o[el].classList.toggle('hover', o === q);
      // a dot on each line at this time; none on a line without a value here (that meter not read)
      for (const dot of pn.dots || []) {
        const v = q[dot.v], has = v !== null && v !== undefined;
        if (has) { dot.el.setAttribute('cx', cx); dot.el.setAttribute('cy', pn.y(v)); }
        dot.el.setAttribute('visibility', has ? 'visible' : 'hidden');
      }
    }
    if (h.panels.some((pn) => pn.dots)) { // bars highlight themselves; lines get the crosshair
      h.cross.setAttribute('x1', cx);
      h.cross.setAttribute('x2', cx);
      h.cross.setAttribute('visibility', 'visible');
    }
    const row = (cls, text) => { const d = document.createElement('div'); d.className = cls; d.textContent = text; return d; };
    const tip = $('graphTip');
    // "Low / high" off: the time and the value only; on: also each point's lowest and highest and its reading count
    const withUnit = (m, v) => fmt(v, m.d) + (m.unit ? ' ' + m.unit : '');
    if (h.cmp) {
      // swatch | name | value: each measurement of every meter
      const rows = document.createElement('div');
      rows.className = 'rows';
      for (const pn of h.panels) {
        const m = pn.m, q = pn.pts[gTip];
        const add = (who, name, v) => {
          const sw = document.createElement('i');
          sw.className = (m.bars ? 'block ' : '') + who;
          const nm = document.createElement('span');
          nm.textContent = name;
          const val = document.createElement('b');
          val.textContent = v === null || v === undefined ? '–' : withUnit(m, v);
          rows.append(sw, nm, val);
        };
        const what = h.all ? (m.bars ? 'Energy' : m.label) + ' ' : '';
        // one by one: each meter's panel adds its own row, so every value is still listed once
        for (const s of pn.side ? [pn.side] : SIDES) add(s.cls, what + (h.all ? s.short : s.name), q[s.v]);
      }
      tip.replaceChildren(row('t', pointWhen(p, h.step) + (h.step > 60 ? ', averages' : '')), rows);
    } else if (h.all) {
      // swatch | name | value (| lowest – highest), one row per panel, in panel order
      const rows = document.createElement('div');
      rows.className = gLowHigh ? 'rows wide' : 'rows';
      for (const pn of h.panels) {
        const m = pn.m, q = pn.pts[gTip];
        const sw = document.createElement('i');
        if (m.bars) sw.className = 'block';
        sw.style.setProperty('--series', `var(--c-${m.key})`);
        const name = document.createElement('span');
        name.textContent = m.bars ? 'Energy used' : m.label;
        const val = document.createElement('b');
        val.textContent = withUnit(m, q.avg);
        rows.append(sw, name, val);
        if (gLowHigh) {
          const range = document.createElement('em');
          range.textContent = m.bars ? '' : fmt(q.min, m.d) + ' – ' + fmt(q.max, m.d);
          rows.append(range);
        }
      }
      tip.replaceChildren(row('t', pointWhen(p, h.step) + (gLowHigh && h.step > 60 ? ', averages' : '')), rows);
    } else {
      const m = h.panels[0].m;
      const value = row('v', m.bars ? fmt(p.avg, 0) + ' Wh used' : withUnit(m, p.avg) + (gLowHigh ? ' average' : ''));
      value.prepend(document.createElement('i'));
      tip.replaceChildren(row('t', pointWhen(p, h.step)), value);
      if (!m.bars && gLowHigh) tip.append(row('r', 'Lowest ' + fmt(p.min, m.d) + ' · highest ' + fmt(p.max, m.d)));
    }
    if (gLowHigh && !h.cmp) tip.append(row('r', fmt(p.n, 0) + (p.n === 1 ? ' reading' : ' readings')));
    tip.hidden = false;
    const w = tip.offsetWidth;
    tip.style.left = (cx + 14 + w <= h.W ? cx + 14 : Math.max(0, cx - 14 - w)) + 'px';
  }

  function hideTip() {
    gTip = -1;
    $('graphTip').hidden = true;
    if (!gHover) return;
    gHover.cross.setAttribute('visibility', 'hidden');
    for (const pn of gHover.panels) {
      for (const dot of pn.dots || []) dot.el.setAttribute('visibility', 'hidden');
      for (const q of pn.pts) for (const el of BAR_ELS) if (q[el]) q[el].classList.remove('hover');
    }
  }

  const plotPx = (e) => e.clientX - $('graphSvg').getBoundingClientRect().left;

  /** Tooltip for the bucket nearest the pointer, so the reader aims at a time, not at a 2px line. */
  function tipAtPointer(e) {
    const h = gHover;
    if (!h || !h.pts.length) return;
    const px = plotPx(e);
    let best = 0;
    h.pts.forEach((p, i) => { if (Math.abs(h.mid(p) - px) < Math.abs(h.mid(h.pts[best]) - px)) best = i; });
    showTip(best);
  }

  function showRange() {
    // while zoomed the window is no longer "Day" / "Week" / ..., so no period button is lit
    for (const b of $('graphRanges').children) b.setAttribute('aria-selected', String(b.dataset.range === gRange && !gZoomBase));
    $('graphCustom').hidden = gRange !== 'custom';
    const secs = gTo - gFrom < 3600; // zoomed in: whole minutes would hide where the window starts and ends
    $('graphWhen').textContent = longWhen(gFrom, secs) + ' – ' + longWhen(gTo, secs);
    $('graphNext').disabled = gFollow;
    $('graphZoomIn').disabled = gTo - gFrom <= GRAPH_MIN_SPAN;
    $('graphZoomOut').disabled = gTo - gFrom >= GRAPH_MAX_DAYS * 86400;
    $('graphZoomReset').hidden = !gZoomBase;
  }

  async function loadGraph() {
    if (gFollow || !gTo) {
      const span = gTo ? gTo - gFrom : GRAPH_SPANS.day;
      gTo = nowTs();
      gFrom = gTo - span;
    }
    showRange();
    const seq = ++gSeq;
    $('graphChart').classList.add('loading');
    const tz = -new Date(gTo * 1000).getTimezoneOffset() * 60;
    const q = 'graph=1&from=' + gFrom + '&to=' + gTo + '&tz=' + tz;
    const cmp = gCompare && COMPARE; // every meter, whichever one the meter switch shows
    const meters = cmp ? COMPARE : [null];
    const replies = await Promise.all(meters.map((n) => getJSON(n === null ? q : q + '&meter=' + n)));
    if (seq !== gSeq) return; // a newer request is on its way
    $('graphChart').classList.remove('loading');
    if (replies.some((r) => !r)) return; // already shown by getJSON
    const bad = replies.find((r) => !r.ok);
    if (bad) { showError(bad.error || 'Could not load graph data', bad.error_kind); return; }
    showError('');
    gData = cmp ? mergeCompare(replies) : replies[0];
    renderGraph();
  }

  function setGraphRange(key) {
    gRange = key;
    if (key === 'custom') {
      // start from the window on screen; nothing is fetched until Show
      $('graphFrom').value = toInput(gFrom);
      $('graphTo').value = toInput(gTo);
      $('graphCustomMsg').textContent = '';
      showRange();
      $('graphFrom').focus();
      return;
    }
    gTo = nowTs();
    gFrom = gTo - GRAPH_SPANS[key];
    gFollow = true;
    gZoomBase = null;
    loadGraph();
  }

  function applyCustom() {
    const from = fromInput($('graphFrom').value), to = fromInput($('graphTo').value);
    const msg = $('graphCustomMsg');
    if (!Number.isFinite(from) || !Number.isFinite(to)) msg.textContent = 'Fill in both dates';
    else if (to <= from) msg.textContent = 'The start must be before the end';
    else if (to - from > GRAPH_MAX_DAYS * 86400) msg.textContent = 'Pick at most ' + GRAPH_MAX_DAYS + ' days';
    else {
      msg.textContent = '';
      gFrom = from;
      gTo = to;
      gFollow = false;
      gZoomBase = null;
      loadGraph();
    }
  }

  /**
   * Zoom to [from, to]: at least GRAPH_MIN_SPAN, at most GRAPH_MAX_DAYS, never past now. The chart redraws
   * at once from the data it has; the finer (or wider) data for the new window is fetched right after.
   */
  function zoomTo(from, to) {
    const now = nowTs();
    // a window that follows now keeps following when the zoom keeps its right edge (dragging up to the edge,
    // Ctrl + scroll at the edge), so Refresh and the auto refresh keep bringing in new readings
    const keepEnd = gFollow && to >= gTo - (gTo - gFrom) / 50;
    const span = Math.min(Math.max(to - from, GRAPH_MIN_SPAN), GRAPH_MAX_DAYS * 86400);
    const centre = (from + to) / 2;
    from = centre - span / 2;
    to = centre + span / 2;
    if (keepEnd || to > now) { to = now; from = now - span; }
    if (!gZoomBase) gZoomBase = { from: gFrom, to: gTo, follow: gFollow };
    gFrom = Math.round(from);
    gTo = Math.round(to);
    gFollow = gTo >= now;
    if (gRange === 'custom') { $('graphFrom').value = toInput(gFrom); $('graphTo').value = toInput(gTo); }
    showRange();
    drawGraph();
    clearTimeout(gZoomTimer);
    gZoomTimer = setTimeout(loadGraph, 200);
  }

  /** factor < 1 zooms in, > 1 out; the time at `anchor` stays where it is on screen. */
  function zoomBy(factor, anchor = (gFrom + gTo) / 2) {
    zoomTo(anchor - (anchor - gFrom) * factor, anchor + (gTo - anchor) * factor);
  }

  function resetZoom() {
    if (!gZoomBase) return;
    ({ from: gFrom, to: gTo, follow: gFollow } = gZoomBase);
    gZoomBase = null;
    if (gRange === 'custom') { $('graphFrom').value = toInput(gFrom); $('graphTo').value = toInput(gTo); }
    clearTimeout(gZoomTimer);
    loadGraph(); // a window that followed now moves to the current time again
  }

  /** ‹ / ›: move the window back or forward by its own length; reaching now makes it follow now again. */
  function shiftGraph(dir) {
    const span = gTo - gFrom, now = nowTs();
    gFrom += dir * span;
    gTo += dir * span;
    gFollow = gTo >= now;
    if (gFollow) { gTo = now; gFrom = now - span; }
    if (gRange === 'custom') { $('graphFrom').value = toInput(gFrom); $('graphTo').value = toInput(gTo); }
    loadGraph();
  }

  /**
   * Shift + scroll: slide the window by `secs` (negative = earlier), never past now; reaching now follows it again.
   * Like zooming, it redraws at once from the data it has and fetches the new stretch shortly after the last step.
   */
  function panBy(secs) {
    const span = gTo - gFrom, now = nowTs();
    const to = Math.min(now, Math.round(gTo + secs));
    if (to === gTo) return; // already at now
    gTo = to;
    gFrom = to - span;
    gFollow = gTo >= now;
    if (gRange === 'custom') { $('graphFrom').value = toInput(gFrom); $('graphTo').value = toInput(gTo); }
    showRange();
    drawGraph();
    clearTimeout(gZoomTimer);
    gZoomTimer = setTimeout(loadGraph, 200);
  }

  function buildMetricButtons() {
    const box = $('graphMetrics');
    box.replaceChildren();
    for (const m of [...GRAPH_METRICS, { key: 'all', label: 'All' }]) {
      const b = document.createElement('button');
      b.type = 'button'; b.setAttribute('role', 'tab'); b.dataset.metric = m.key; b.textContent = m.label;
      b.setAttribute('aria-selected', String(m.key === gMetric));
      b.addEventListener('click', () => {
        gMetric = m.key;
        for (const x of box.children) x.setAttribute('aria-selected', String(x.dataset.metric === gMetric));
        if (gData) renderGraph();
      });
      box.appendChild(b);
    }
  }

  /* ============================ METER =========================== */
  /** Live view before the first reading of a newly picked meter: dashes, never the other meter's values. */
  function clearLive() {
    for (const id of ['power', 'voltage', 'current', 'energy', 'frequency', 'pf']) $(id).textContent = '–';
    for (const id of ['powerHint', 'voltageHint', 'currentHint', 'energyHint', 'frequencyHint', 'receivedAt', 'rowId',
      'sparkMin', 'sparkMax', 'updated']) $(id).textContent = '';
    $('pfBar').style.width = '0';
    $('sparkLine').setAttribute('points', '');
    $('sparkDot').setAttribute('cx', -10);
    $('trendCount').textContent = '0';
    $('sourceNote').textContent = 'Loading ' + METERS[meter].toLowerCase() + '…';
    history.length = 0;
    lastId = 0;
    lastTs = null;
  }

  /** A meter without a single saved reading (e.g. a PZEM just added): dashes and "No data", never sample values. */
  function showNoData() {
    clearLive();
    $('status').className = 'badge stale';
    $('statusText').textContent = 'No data';
    $('sourceNote').textContent = 'No readings from ' + METERS[meter] + ' yet, is it wired and answering?';
  }

  /** Show meter m in every view: keeps the view and its period, reloads the readings. */
  function setMeter(m) {
    if (m === meter) return;
    meter = m;
    for (const b of $('meterSel').children) b.setAttribute('aria-selected', String(+b.dataset.meter === meter));
    // in the address too (next to ?admin), so a reload or a bookmark opens the same meter; cosmetic only
    try {
      const u = new URL(location.href);
      u.searchParams.set('meter', meter);
      window.history.replaceState(null, '', u);
    } catch (err) { /* the address keeps the old meter */ }
    histSeq++; aggSeq++; gSeq++; // a reply still on its way is for the other meter
    if (!histAll) histPage = 1;  // All meters stays on its page: its rows don't depend on the switch
    clearLive();
    poll();
    setView(VIEWS.find((v) => !$('view-' + v).hidden) || 'live', false);
  }

  function buildMeterButtons() {
    const box = $('meterSel');
    const nums = Object.keys(METERS).map(Number);
    box.hidden = nums.length < 2; // one meter: nothing to pick
    for (const m of nums) {
      const b = document.createElement('button');
      b.type = 'button'; b.setAttribute('role', 'tab'); b.dataset.meter = m; b.textContent = METERS[m];
      b.setAttribute('aria-selected', String(m === meter));
      b.addEventListener('click', () => setMeter(m));
      box.appendChild(b);
    }
  }

  /**
   * Graph "All meters" on or off: its button, no Low / high (no bands then); History "All meters": its button.
   * The meter switch is dimmed while the view on screen shows every meter anyway.
   */
  function syncCompareUi() {
    $('graphCompare').hidden = !COMPARE;
    $('graphCompare').setAttribute('aria-pressed', String(gCompare));
    $('graphOneByOne').hidden = !gCompare; // only with All meters
    $('graphOneByOne').setAttribute('aria-pressed', String(gOneByOne));
    $('graphLowHigh').hidden = gCompare;
    $('histAll').hidden = !MANY_METERS;
    $('histAll').setAttribute('aria-pressed', String(histAll));
    const idle = (gCompare && !$('view-graph').hidden) || (histAll && !$('view-history').hidden); // every meter shown
    $('meterSel').classList.toggle('idle', idle);
    $('meterSel').title = idle ? 'All meters shows every meter; the switch is for the other views' : '';
  }

  /* ============================ VIEWS =========================== */
  const VIEWS = ['live', 'history', 'aggregation', 'graph'];

  function setView(v, push = true) {
    if (!VIEWS.includes(v)) v = 'live';
    for (const name of VIEWS) $('view-' + name).hidden = name !== v;
    for (const b of document.querySelectorAll('nav.views [data-view]')) b.setAttribute('aria-selected', String(b.dataset.view === v));
    if (push) history_replace(v);
    if (v === 'history') loadHistory(histPage);
    if (v === 'aggregation') loadAgg();
    if (v === 'graph') loadGraph();
    syncCompareUi();
  }
  // keep the chosen view in the URL (#history, #aggregation) so a reload stays on it. Only cosmetic, so a
  // refusal never stops the view from switching; origin + path stays same-origin even with a doubled slash.
  // The query (?admin) is kept, so the admin page stays the admin page.
  function history_replace(v) {
    try {
      window.history.replaceState(null, '', v === 'live' ? location.origin + location.pathname + location.search : '#' + v);
    } catch (err) { /* address bar keeps the old view */ }
  }

  /**
   * A Refresh button: reloads its view and the latest reading (so the badge at the top agrees with the rows),
   * and reads "Refreshing…" until both are back, for at least a moment so a click shows even when nothing changed.
   */
  async function refreshWith(btn, load) {
    if (btn.disabled) return;
    btn.disabled = true;
    btn.textContent = 'Refreshing…';
    try {
      await Promise.all([load(), poll(), new Promise((done) => setTimeout(done, 400))]);
    } finally {
      btn.disabled = false;
      btn.textContent = 'Refresh';
    }
  }

  for (const b of document.querySelectorAll('nav.views [data-view]')) b.addEventListener('click', () => setView(b.dataset.view));
  if (ADMIN) {
    $('svcPause').addEventListener('click', () => openDialog('stop-reading'));
    $('svcStop').addEventListener('click', () => openDialog('stop'));
    $('svcStart').addEventListener('click', () => openDialog(allUp() ? 'restart' : 'start'));
    $('pwrChange').addEventListener('click', () => openDialog('passwd'));
    $('pwrCancel').addEventListener('click', () => $('pwrDialog').close());
    $('bkOpen').addEventListener('click', openBackup);
    $('bkCancel').addEventListener('click', () => $('bkDialog').close());
    $('bkForm').addEventListener('submit', startBackup);
    for (const r of document.querySelectorAll('input[name="bkKind"]')) r.addEventListener('change', bkCheck);
    $('bkDate').addEventListener('change', bkCheck);
    $('pwrForm').addEventListener('submit', submitDialog);
  }
  $('histRefresh').addEventListener('click', () => refreshWith($('histRefresh'), () => loadHistory(histPage)));
  $('histAll').addEventListener('click', () => {
    histAll = !histAll;
    try { localStorage.setItem('pzem.history.all', histAll ? '1' : '0'); } catch (err) { /* just not remembered */ }
    histSeq++; // a page still on its way is for the other choice
    syncCompareUi();
    loadHistory(1);
  });
  $('aggRefresh').addEventListener('click', () => refreshWith($('aggRefresh'), loadAgg));
  for (const b of $('graphRanges').children) b.addEventListener('click', () => setGraphRange(b.dataset.range));
  $('graphApply').addEventListener('click', applyCustom);
  for (const id of ['graphFrom', 'graphTo']) $(id).addEventListener('keydown', (e) => { if (e.key === 'Enter') applyCustom(); });
  $('graphPrev').addEventListener('click', () => shiftGraph(-1));
  $('graphNext').addEventListener('click', () => shiftGraph(1));
  $('graphRefresh').addEventListener('click', () => refreshWith($('graphRefresh'), loadGraph));
  $('graphZoomIn').addEventListener('click', () => zoomBy(0.5));
  $('graphZoomOut').addEventListener('click', () => zoomBy(2));
  $('graphZoomReset').addEventListener('click', resetZoom);
  $('graphCompare').addEventListener('click', () => {
    gCompare = !gCompare;
    gOneByOne = false; // One by one starts off each time All meters is switched on, and goes off with it
    try { localStorage.setItem('pzem.graph.compare', gCompare ? '1' : '0'); } catch (err) { /* just not remembered */ }
    syncCompareUi();
    loadGraph();
  });
  $('graphOneByOne').addEventListener('click', () => {
    gOneByOne = !gOneByOne;
    syncCompareUi();
    if (gData) renderGraph(); // the data already holds every meter: only drawn differently, nothing to fetch
  });
  $('graphLowHigh').setAttribute('aria-pressed', String(gLowHigh));
  $('graphLowHigh').addEventListener('click', () => {
    gLowHigh = !gLowHigh;
    $('graphLowHigh').setAttribute('aria-pressed', String(gLowHigh));
    try { localStorage.setItem('pzem.graph.lowHigh', gLowHigh ? '1' : '0'); } catch (err) { /* just not remembered */ }
    if (gData) renderGraph();
  });
  const chart = $('graphChart');
  // press and drag sideways across the plot to zoom into that stretch; a press without dragging shows the tooltip
  chart.addEventListener('pointerdown', (e) => {
    if (!gHover || e.button !== 0) return;
    const px = plotPx(e);
    if (px < gHover.L || px > gHover.L + gHover.pw) return;
    gDrag = { x0: px, x1: px };
    chart.setPointerCapture(e.pointerId);
  });
  chart.addEventListener('pointermove', (e) => {
    if (!gDrag) { tipAtPointer(e); return; }
    const h = gHover;
    gDrag.x1 = Math.max(h.L, Math.min(h.L + h.pw, plotPx(e)));
    if (Math.abs(gDrag.x1 - gDrag.x0) < 4) return;
    hideTip();
    h.sel.setAttribute('x', Math.min(gDrag.x0, gDrag.x1));
    h.sel.setAttribute('width', Math.abs(gDrag.x1 - gDrag.x0));
    h.sel.setAttribute('visibility', 'visible');
  });
  chart.addEventListener('pointerup', (e) => {
    if (!gDrag) return;
    const a = Math.min(gDrag.x0, gDrag.x1), b = Math.max(gDrag.x0, gDrag.x1);
    gDrag = null;
    gHover.sel.setAttribute('visibility', 'hidden');
    if (b - a >= 6) zoomTo(gHover.tAt(a), gHover.tAt(b));
    else tipAtPointer(e);
  });
  chart.addEventListener('pointercancel', () => { // e.g. the phone took the swipe for scrolling
    gDrag = null;
    if (gHover) gHover.sel.setAttribute('visibility', 'hidden');
  });
  chart.addEventListener('pointerleave', () => { if (!gDrag) hideTip(); });
  // Ctrl + scroll wheel (a trackpad pinch arrives the same way) zooms around the pointer; Shift + scroll (or a
  // sideways trackpad swipe) moves along the time axis, down / right = later; plain scrolling still scrolls the page
  chart.addEventListener('wheel', (e) => {
    if (!gHover) return;
    const unit = e.deltaMode === 1 ? 33 : 1; // Firefox counts wheel steps in lines
    if (e.ctrlKey) {
      e.preventDefault();
      zoomBy(Math.min(4, Math.max(0.25, Math.exp(e.deltaY * unit / 200))), gHover.tAt(plotPx(e)));
      return;
    }
    // some browsers hand Shift + wheel over as deltaX, others keep deltaY
    const dx = e.shiftKey ? (e.deltaX || e.deltaY) : (Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : 0);
    if (!dx) return;
    e.preventDefault();
    panBy(dx * unit / gHover.pw * (gTo - gFrom)); // the plot moves as far as the wheel scrolled, like a drag
  }, { passive: false });
  chart.addEventListener('blur', hideTip);
  chart.addEventListener('focus', () => { if (chart.matches(':focus-visible') && gHover) showTip(gHover.pts.length - 1); });
  chart.addEventListener('keydown', (e) => {
    const zooms = { '+': () => zoomBy(0.5), '=': () => zoomBy(0.5), '-': () => zoomBy(2), '0': resetZoom };
    if (e.key in zooms) { e.preventDefault(); zooms[e.key](); return; }
    const moves = { ArrowLeft: -1, ArrowRight: 1, Home: -Infinity, End: Infinity };
    if (!(e.key in moves) || !gHover || !gHover.pts.length) return;
    e.preventDefault();
    showTip(gTip < 0 ? gHover.pts.length - 1 : gTip + moves[e.key]);
  });
  let chartWidth = 0, chartFrame = 0;
  new ResizeObserver(([entry]) => {
    const w = Math.round(entry.contentRect.width);
    if (w === chartWidth) return;
    chartWidth = w;
    // draw in the next frame: drawing sets the chart's height, and doing that inside this callback makes
    // the browser report a "ResizeObserver loop" error
    cancelAnimationFrame(chartFrame);
    chartFrame = requestAnimationFrame(drawGraph);
  }).observe(chart);
  window.addEventListener('hashchange', () => setView(location.hash.slice(1), false));

  buildRangeButtons();
  buildMetricButtons();
  buildMeterButtons();
  // a bad first reading must not stop the tabs and timers below from being set up
  try { if (INITIAL.data) render(INITIAL); else showNoData(); } catch (err) { showError(err.message, 'Page error'); }
  applyServices(); // after render, so services stopped on purpose show as "Stopped", not as a database error
  if (svc && svc.busy) watchServices();
  setView(location.hash.slice(1) || 'live', false);
  // every POLL_MS (10 min), without any click: the History rows on screen, and a graph window that reaches
  // the last POLL_MS (one that follows now moves forward; a fixed past window has nothing new)
  let lastAuto = Date.now();
  function autoRefresh() {
    lastAuto = Date.now();
    if (!$('view-history').hidden) loadHistory(histPage);
    if (!$('view-graph').hidden && (gFollow || gTo > nowTs() - POLL_MS / 1000)) loadGraph();
  }
  setInterval(autoRefresh, POLL_MS);
  // the latest reading and the services bar have their own, faster timer (LIVE_POLL_MS, 1 min)
  setInterval(liveTick, LIVE_POLL_MS);
  // a background tab, a sleeping laptop or a phone can hold the timers back; catch up as soon as the page shows
  const catchUp = () => {
    if (document.hidden) return;
    if (Date.now() - lastAuto >= POLL_MS) autoRefresh();
    if (Date.now() - lastLive >= LIVE_POLL_MS) liveTick();
  };
  document.addEventListener('visibilitychange', catchUp);
  window.addEventListener('pageshow', catchUp);
  setInterval(tickAge, 1000);
})();
</script>
</body>
</html>
