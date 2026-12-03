# PZEM medallion energy monitor

Three PZEM-004T v3 meters on a Raspberry Pi 5, read every 0.3 s, stored in two layers and archived to
Google Drive. Successor of the single-table setup in
[pzem-energy-monitor](https://github.com/subash810/pzem-energy-monitor) (`pzem_read.py`, `pzem_readings`).

```
PZEM 1 /dev/ttyAMA0 ┐                        ┌─> BRONZE  pzem_bronze.readings   every reading, all columns
PZEM 2 /dev/ttyAMA2 ├─> pzem_collector.py ──┤          daily partitions, 3 days on the SD card
PZEM 3 /dev/ttyAMA3 ┘   (one transaction    └─> SILVER  pzem_silver.readings   changed readings + 60 s heartbeat
                         a minute)                     monthly partitions, kept

nightly 00:20  pzem_archive.py ──> Google Drive (rclone)  .csv.gz + .parquet + .json per bronze day / silver month
                                   then drops bronze days older than 3 days
web            pzemWithGraph.php (silver)   pzem-full.php (bronze, last 3 days)
```

## Layers

| | Bronze | Silver |
|---|---|---|
| Table | `pzem_bronze.readings` | `pzem_silver.readings` |
| Rows | every valid reading (~864,000 a day) | reading whose V, I or P changed from the meter's last silver reading, or 60 s after it (~24 %) |
| Columns | recorded_at, meter, voltage, current, power, energy_wh, frequency, pf, alarm | recorded_at, meter, voltage, current, power, energy_wh |
| Partitions | one per day (`pYYYYMMDD`) | one per month (`pYYYYMM`) |
| On the Pi | 3 days (~160 MB a day) | kept (~0.5 GB a month) |
| Archive | each finished day | each finished month (from the 2nd of the next month) |

Readings with impossible values (a reply that passed the CRC check, e.g. 6080 V or PF 39.7) go to neither table.
If MariaDB is down, readings are spooled to `/var/lib/pzem/spool_medallion` and loaded into both tables later.

## Google Drive layout (made by rclone)

```
pzem/csvFile/bronze/YYYY/MM/pzem_bronze_YYYY-MM-DD.csv.gz  (+ .json)
pzem/csvFile/silver/YYYY/pzem_silver_YYYY-MM.csv.gz        (+ .json)
pzem/parquet/bronze/YYYY/MM/pzem_bronze_YYYY-MM-DD.parquet (+ .json)
pzem/parquet/silver/YYYY/pzem_silver_YYYY-MM.parquet       (+ .json)
```

A day is dropped from the SD card only after both files were uploaded, the cloud MD5 matched, the files' row
count matched, it was logged in `pzem_silver.archive_log`, and a fresh count still equals what was uploaded
(rows that arrive late make the day be uploaded again first). Times are local Pi time (Asia/Kolkata), no offset.

## Files

| File | What |
|---|---|
| `pzem_collector.py`, `pzem-collector.service` | reads the meters, writes bronze + silver; replaces `pzem-read` (`Conflicts=`) |
| `pzem_archive.py`, `pzem-archive.service`, `pzem-archive.timer` | nightly archive and partition upkeep; `--status` shows partitions and the log |
| `schema_medallion.sql`, `setup_db.py` | databases, tables, least-privilege logins, `/etc/pzem_medallion/*.ini` |
| `web/pzemWithGraph.php`, `web/pzem-full.php` | silver and bronze pages (Live, History, Aggregation, Graph, Backup) |
| `make_medallion_pages.py` | makes the two pages from the old pages of pzem-energy-monitor |
| `load_silver_history.py` | loads converted history into silver in time order (ids follow time) |
| `history/` | PC scripts: convert a `pzem_readings` backup to silver and verify it |
| `test_collector.py`, `test_archive.py`, `test_drive.py`, `teardown_test.py` | tests against throw-away test databases |

### Logins (made by `setup_db.py`, passwords random, only in `/etc/pzem_medallion/`)

| Login | May | Used by |
|---|---|---|
| `pzem_collector` | INSERT into both readings tables | the collector |
| `pzem_archive` | read both, manage their partitions, write `archive_log` | the archiver |
| `pzem_web` | SELECT both readings tables and `archive_log` | the pages |

## Install on the Pi (folder `/home/pi5/medallion`)

```sh
python3 -m venv --system-site-packages venv && venv/bin/pip install pyarrow   # archiver needs pyarrow
# rclone: unzip the linux-arm64 build from downloads.rclone.org (check SHA256SUMS) to ./rclone
./rclone config            # remote "gdrive", type drive, scope drive.file
sudo python3 setup_db.py prod
sudo install -m 644 pzem-collector.service pzem-archive.service pzem-archive.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start pzem-archive                    # makes the first partitions
sudo systemctl enable --now pzem-collector pzem-archive.timer
sudo install -m 644 web/pzemWithGraph.php web/pzem-full.php /var/www/html/
```

Needs python3-pymysql, python3-serial, MariaDB 11, Apache with PHP (mysqli).

## Tests

```sh
sudo python3 setup_db.py test        # pzem_test_* databases, pzem_t_* logins, configs in ./test
python3 test_collector.py            # fake meters: repeats, heartbeat, corrupted replies, database down
venv/bin/python test_archive.py      # archive to a local fake drive: partitions, drops, late rows, failed upload
venv/bin/python test_drive.py        # the same to gdrive:pzem_test, files downloaded back and compared
sudo python3 teardown_test.py        # removes the test databases, logins and ./test
```

## History

`history/` turns a `pzem_readings` dump into silver on a PC, with the same rule as the collector:

```sh
python history/scan_backup.py backup_copy.sql.gz                       # first reading per meter
python history/make_silver.py backup_copy.sql.gz --from-id 1266742     # from meter 3's first reading
python history/verify_silver.py backup_copy.sql.gz silver_history_*.csv.gz silver_history_*.sql.gz --from-id 1266742
sudo python3 load_silver_history.py silver_history_*.sql.gz            # on the Pi
```

Silver history starts 12 Nov 2026 15:38 (meter 3's first reading). Not in silver: 3 Dec 10:46-15:05 and
16:05-16:17, and the days the Pi recorded nothing (15-17 and 20-22 Nov).
