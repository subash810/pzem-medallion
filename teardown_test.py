#!/usr/bin/env python3
"""Remove everything setup_db.py test made: the databases pzem_test_bronze and pzem_test_silver, the logins
pzem_t_*, and the folder test/ (its config files, fake_drive, work). Nothing else is touched: not myapp, not
pzem_bronze / pzem_silver, not the pzem_* production logins.

    sudo python3 teardown_test.py
"""
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROLES = ("collector", "archive", "web", "admin")


def main():
    if os.geteuid() != 0:
        sys.exit("run it with sudo: it logs in to MariaDB as root")
    sql = ["DROP DATABASE IF EXISTS `pzem_test_bronze`;", "DROP DATABASE IF EXISTS `pzem_test_silver`;"]
    sql += [f"DROP USER IF EXISTS 'pzem_t_{r}'@'localhost';" for r in ROLES]
    done = subprocess.run(["mariadb", "--batch"], input="\n".join(sql), text=True, capture_output=True)
    if done.returncode:
        sys.exit("MariaDB refused:\n" + done.stderr.strip())
    shutil.rmtree(os.path.join(HERE, "test"), ignore_errors=True)
    print("test databases, pzem_t_* logins and the test/ folder removed; nothing else touched")


if __name__ == "__main__":
    main()
