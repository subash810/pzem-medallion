#!/usr/bin/env python3
"""Create the medallion databases, their logins and the config files that hold the logins.

    sudo python3 setup_db.py test    # pzem_test_bronze + pzem_test_silver, logins pzem_t_*, configs in ./test/
    sudo python3 setup_db.py prod    # pzem_bronze + pzem_silver, logins pzem_collector/archive/web,
                                     #   configs in /etc/pzem_medallion/

Safe to run again: databases, tables and logins are created only if missing, and a login keeps the password
already in its config file (a new random one is made only the first time). Passwords never appear on the screen
or on a command line: they go to MariaDB through its standard input and into the config files only.
myapp and everything in it (pzem_readings, pzem_readings_nodup, the pzem login) are not touched.

Logins and what each may do (least privilege):
  collector  INSERT into bronze.readings and silver.readings                   (pzem_collector.py)
  archive    read both, manage their partitions (ALTER/DROP), write archive_log  (pzem_archive.py)
  web        SELECT silver.readings, archive_log and bronze.readings  (pzemWithGraph.php, pzem-full.php)
  admin      test only: everything on the two test databases, so tests can empty and rebuild them without sudo
"""
import configparser
import grp
import os
import pwd
import secrets
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
OWNER = "pi5"          # the collector and the archiver run as this user
WEB_GROUP = "www-data"  # Apache's group: may read web.ini only

MODES = {
    "test": {
        "bronze": "pzem_test_bronze", "silver": "pzem_test_silver", "prefix": "pzem_t_",
        "conf_dir": os.path.join(HERE, "test"), "remote": os.path.join(HERE, "test", "fake_drive"),
        "work_dir": os.path.join(HERE, "test", "work"),
    },
    "prod": {
        "bronze": "pzem_bronze", "silver": "pzem_silver", "prefix": "pzem_",
        "conf_dir": "/etc/pzem_medallion", "remote": "gdrive:pzem", "work_dir": "/var/lib/pzem/archive_work",
    },
}


def run_sql(sql):
    """Run SQL as MariaDB's root (unix socket login, needs sudo); the SQL goes in on standard input."""
    done = subprocess.run(["mariadb", "--batch"], input=sql, text=True, capture_output=True)
    if done.returncode:
        sys.exit("MariaDB refused:\n" + done.stderr.strip())
    return done.stdout


def quote(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def existing_password(path):
    cfg = configparser.ConfigParser(interpolation=None)
    try:
        cfg.read(path)
        return cfg.get("db", "password", fallback=None)
    except configparser.Error:
        return None


def write_ini(path, sections, owner, group, mode):
    cfg = configparser.ConfigParser(interpolation=None)
    for name, values in sections.items():
        cfg[name] = values
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)  # never readable by others, not even briefly
    with os.fdopen(fd, "w") as f:
        f.write(f"# Written by setup_db.py; holds a MariaDB password, keep it private (mode {mode:o}).\n")
        cfg.write(f)
    os.chown(tmp, pwd.getpwnam(owner).pw_uid, grp.getgrnam(group).gr_gid)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in MODES:
        sys.exit("usage: sudo python3 setup_db.py test|prod")
    if os.geteuid() != 0:
        sys.exit("run it with sudo: it logs in to MariaDB as root and writes the config files")
    mode = sys.argv[1]
    m = MODES[mode]
    b, s, p = m["bronze"], m["silver"], m["prefix"]

    with open(os.path.join(HERE, "schema_medallion.sql")) as f:
        run_sql(f.read().replace("@BRONZE_DB@", b).replace("@SILVER_DB@", s))

    os.makedirs(m["conf_dir"], exist_ok=True)
    os.chmod(m["conf_dir"], 0o755 if mode == "prod" else 0o700)
    if mode == "test":
        os.chown(m["conf_dir"], pwd.getpwnam(OWNER).pw_uid, grp.getgrnam(OWNER).gr_gid)

    roles = {
        "collector": [f"INSERT ON `{b}`.`readings`", f"INSERT ON `{s}`.`readings`"],
        "archive": [f"SELECT, INSERT, CREATE, ALTER, DROP ON `{b}`.`readings`",
                    f"SELECT, INSERT, CREATE, ALTER, DROP ON `{s}`.`readings`",
                    f"SELECT, INSERT, UPDATE ON `{s}`.`archive_log`"],
        "web": [f"SELECT ON `{s}`.`readings`", f"SELECT ON `{s}`.`archive_log`",
                f"SELECT ON `{b}`.`readings`"],  # pzem-full.php shows bronze
    }
    if mode == "test":
        roles["admin"] = [f"ALL PRIVILEGES ON `{b}`.*", f"ALL PRIVILEGES ON `{s}`.*"]

    sql = []
    for role, grants in roles.items():
        user = p + role
        path = os.path.join(m["conf_dir"], role + ".ini")
        password = existing_password(path) or secrets.token_urlsafe(24)
        sql += [f"CREATE USER IF NOT EXISTS {quote(user)}@'localhost' IDENTIFIED BY {quote(password)};",
                f"ALTER USER {quote(user)}@'localhost' IDENTIFIED BY {quote(password)};"]
        sql += [f"GRANT {g} TO {quote(user)}@'localhost';" for g in grants]
        sections = {"db": {"host": "localhost", "user": user, "password": password,
                           "database": s, "bronze_table": f"{b}.readings", "silver_table": f"{s}.readings",
                           "log_table": f"{s}.archive_log"}}
        if role == "archive":
            sections["archive"] = {
                "remote": m["remote"],              # rclone destination: gdrive:pzem, or a plain folder for tests
                "rclone": os.path.join(HERE, "rclone"),
                "rclone_config": f"/home/{OWNER}/.config/rclone/rclone.conf",
                "work_dir": m["work_dir"],
                "keep_days": "3",                   # bronze days kept on the SD card, today included
                "bronze_ahead_days": "3",           # day partitions made ahead of time
                "silver_ahead_months": "2",         # month partitions made ahead of time
            }
        if role == "web":
            write_ini(path, sections, "root" if mode == "prod" else OWNER, WEB_GROUP if mode == "prod" else OWNER,
                      0o640 if mode == "prod" else 0o600)
        else:
            write_ini(path, sections, OWNER, OWNER, 0o600)
        print(f"login {user:<22} config {path}")
    sql.append("FLUSH PRIVILEGES;")
    run_sql("\n".join(sql))

    print(run_sql(f"SELECT CONCAT(table_schema, '.', table_name) AS ready_table, partition_name "
                  f"FROM information_schema.partitions WHERE table_schema IN ('{b}', '{s}') ORDER BY 1, 2;"))
    print(f"{mode}: databases {b}, {s} ready; myapp untouched.")


if __name__ == "__main__":
    main()
