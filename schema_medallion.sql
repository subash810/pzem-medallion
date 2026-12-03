-- PZEM medallion layout: two databases, written by pzem_collector.py, archived by pzem_archive.py.
-- Do not run this file by hand: setup_db.py fills in the names (@BRONZE_DB@, @SILVER_DB@) and runs it, for the
-- real databases (pzem_bronze, pzem_silver) or the test ones (pzem_test_bronze, pzem_test_silver).
-- myapp and its tables (pzem_readings, pzem_readings_nodup) are not touched.

-- BRONZE: every reading, all columns, exactly as the meter gave it. One partition per day (pYYYYMMDD); about 3 days
-- stay on the SD card, older days are exported to Google Drive (.csv.gz + .parquet), checked, then dropped.
-- pfuture catches anything newer than the last day partition, so an insert never fails for want of a partition;
-- pzem_archive.py splits the next days off it ahead of time.
-- No index besides the primary key: fewer SD-card writes; exports read a whole partition in id order.
CREATE DATABASE IF NOT EXISTS `@BRONZE_DB@` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci;
CREATE TABLE IF NOT EXISTS `@BRONZE_DB@`.`readings` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `recorded_at` datetime(3) NOT NULL COMMENT 'local time the meter answered (Pi clock), to the millisecond',
  `meter` tinyint unsigned NOT NULL COMMENT 'meter number, as in pzem-collector.service (1-3)',
  `voltage` decimal(6,1) NOT NULL COMMENT 'V',
  `current` decimal(8,3) NOT NULL COMMENT 'A',
  `power` decimal(9,1) NOT NULL COMMENT 'W',
  `energy_wh` int unsigned NOT NULL COMMENT 'Wh total since the meter was reset',
  `frequency` decimal(4,1) NOT NULL COMMENT 'Hz',
  `pf` decimal(3,2) NOT NULL COMMENT 'power factor',
  `alarm` tinyint(1) NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`, `recorded_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci
  COMMENT='PZEM bronze: every reading, kept a few days, then archived to Google Drive'
  PARTITION BY RANGE COLUMNS (`recorded_at`) (
    PARTITION `pfuture` VALUES LESS THAN (MAXVALUE)
  );

-- SILVER: the readings whose voltage, current or power changed, plus one every 60 s while nothing changes
-- (heartbeat), without frequency / power factor / alarm. Kept on the SD card; one partition per month (pYYYYMM),
-- each finished month is also exported to Google Drive. The web page reads this table.
CREATE DATABASE IF NOT EXISTS `@SILVER_DB@` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci;
CREATE TABLE IF NOT EXISTS `@SILVER_DB@`.`readings` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `recorded_at` datetime(3) NOT NULL COMMENT 'local time the meter answered (Pi clock), to the millisecond',
  `meter` tinyint unsigned NOT NULL COMMENT 'meter number, as in pzem-collector.service (1-3)',
  `voltage` decimal(6,1) NOT NULL COMMENT 'V',
  `current` decimal(8,3) NOT NULL COMMENT 'A',
  `power` decimal(9,1) NOT NULL COMMENT 'W',
  `energy_wh` int unsigned NOT NULL COMMENT 'Wh total since the meter was reset',
  PRIMARY KEY (`id`, `recorded_at`),
  KEY `idx_meter_time` (`meter`, `recorded_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci
  COMMENT='PZEM silver: readings that changed (V/I/P) plus a 60 s heartbeat'
  PARTITION BY RANGE COLUMNS (`recorded_at`) (
    PARTITION `pfuture` VALUES LESS THAN (MAXVALUE)
  );

-- What is safely in Google Drive: one row per archived bronze day or silver month. pzem_archive.py drops a bronze
-- day only when its row here says uploaded and checked, and the day still holds exactly the rows it uploaded.
CREATE TABLE IF NOT EXISTS `@SILVER_DB@`.`archive_log` (
  `id` int unsigned NOT NULL AUTO_INCREMENT,
  `layer` enum('bronze','silver') NOT NULL,
  `period` varchar(10) NOT NULL COMMENT 'bronze: YYYY-MM-DD, silver: YYYY-MM',
  `partition_name` varchar(16) NOT NULL,
  `rows_total` bigint unsigned NOT NULL,
  `rows_per_meter` varchar(255) NOT NULL COMMENT 'JSON, e.g. {"1": 288000, "2": 288000}',
  `first_at` datetime(3) NULL,
  `last_at` datetime(3) NULL,
  `csv_path` varchar(255) NOT NULL,
  `csv_md5` char(32) NOT NULL,
  `csv_bytes` bigint unsigned NOT NULL,
  `parquet_path` varchar(255) NOT NULL,
  `parquet_md5` char(32) NOT NULL,
  `parquet_bytes` bigint unsigned NOT NULL,
  `uploaded_at` datetime NOT NULL COMMENT 'when both files were uploaded and their checksums matched in the cloud',
  `dropped_at` datetime NULL COMMENT 'bronze only: when the day partition was dropped from the SD card',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_layer_period` (`layer`, `period`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci
  COMMENT='Archive runs of pzem_archive.py';
