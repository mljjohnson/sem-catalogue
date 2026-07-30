#!/usr/bin/env python3
"""Continuously sample the MySQL connection roster to find what is opening
connections on the shared staging RDS.

WHY THIS EXISTS
    A live `SHOW PROCESSLIST` snapshot only shows what's connected THIS instant,
    and — critically — a non-privileged user only sees ITS OWN connections. When
    "Too many connections" (error 1040) is caused by a *burst*, a manual snapshot
    of the calm state afterwards tells you nothing.

    This script connects ONCE as an admin user (the RDS master user, which has the
    PROCESS privilege and can therefore see EVERY connection from EVERY tool on the
    shared instance), then polls `information_schema.processlist` every few seconds
    and appends a timestamped, grouped breakdown to a log file. When a 1040 fires,
    open the log, scroll to that timestamp, and read off exactly which user / source
    IP / database spiked.

    The `host` column is the answer to "where are these coming from": it is the
    source IP:port of the client. If those IPs aren't your ECS task / your laptop,
    it's another tool on the shared RDS and this is a capacity/neighbour problem,
    not yours.

USAGE
    You MUST connect as the master user to see other tools' connections.
    Grab host + master creds from AWS Secrets Manager (any staging DB secret) or
    Bitwarden, then:

        MYSQL_HOST=<staging-host> \
        MYSQL_USER=<master-user> \
        MYSQL_PASSWORD=<master-pass> \
        python scripts/database/watch_connections.py

    Options (env or flag):
        --interval  seconds between samples          (default 2)
        --alert     total-connection count to flag   (default 40)
        --logfile   path to append snapshots to      (default ./conn_watch.log)
        --top       rows to print per sample          (default 15)

    Leave it running in a spare terminal. Ctrl+C to stop. It uses a SINGLE
    dedicated connection and does not touch the app's pools.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timezone

try:
    import pymysql
except ImportError:
    sys.exit("pymysql not installed. Run: pip install pymysql  (it's in requirements.txt)")


# Grouped view: who / from where / which DB / doing what.
SAMPLE_SQL = """
SELECT
    COALESCE(user, '?')                              AS user,
    SUBSTRING_INDEX(COALESCE(host, ''), ':', 1)      AS ip,
    COALESCE(db, '(none)')                            AS db,
    command,
    COUNT(*)                                          AS conns,
    SUM(command = 'Sleep')                            AS idle,
    MAX(time)                                         AS oldest_s
FROM information_schema.processlist
GROUP BY user, ip, db, command
ORDER BY conns DESC
"""

TOTAL_SQL = "SELECT COUNT(*) FROM information_schema.processlist"
MAXCONN_SQL = "SHOW VARIABLES LIKE 'max_connections'"


def _resolve_conn_params() -> dict:
    """Prefer explicit MYSQL_* env vars (master creds); fall back to parsing the
    app's DATABASE_URL — but warn, because the app user usually can't see other
    tenants' connections."""
    host = os.getenv("MYSQL_HOST")
    user = os.getenv("MYSQL_USER")
    password = os.getenv("MYSQL_PASSWORD")
    port = int(os.getenv("MYSQL_PORT", "3306"))

    if host and user:
        return {"host": host, "user": user, "password": password or "", "port": port}

    url = os.getenv("DATABASE_URL")
    if url:
        try:
            from sqlalchemy.engine import make_url

            u = make_url(url)
            if u.get_backend_name().startswith("mysql"):
                print(
                    "WARNING: using DATABASE_URL (the app's DB user). This usually\n"
                    "         only sees the app's OWN connections. To see the whole\n"
                    "         shared RDS, set MYSQL_HOST/USER/PASSWORD to the master creds.\n",
                    file=sys.stderr,
                )
                return {
                    "host": u.host,
                    "user": u.username,
                    "password": u.password or "",
                    "port": u.port or 3306,
                }
        except Exception:
            pass

    sys.exit(
        "No connection info. Set MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD "
        "(master creds from Secrets Manager) and re-run."
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--interval", type=float, default=2.0, help="seconds between samples")
    ap.add_argument("--alert", type=int, default=40, help="flag samples at/above this total")
    ap.add_argument("--logfile", default="conn_watch.log", help="append snapshots here")
    ap.add_argument("--top", type=int, default=15, help="rows to print per sample")
    args = ap.parse_args()

    params = _resolve_conn_params()

    conn = pymysql.connect(
        connect_timeout=10,
        read_timeout=30,
        autocommit=True,
        cursorclass=pymysql.cursors.Cursor,
        **params,
    )

    # One-time: show the ceiling so you know how much headroom exists.
    with conn.cursor() as cur:
        cur.execute(MAXCONN_SQL)
        row = cur.fetchone()
        max_conn = row[1] if row else "?"
    banner = (
        f"Connected to {params['host']} as {params['user']} | "
        f"max_connections={max_conn} | interval={args.interval}s | alert>={args.alert}\n"
        f"Logging to {os.path.abspath(args.logfile)} — Ctrl+C to stop.\n"
    )
    print(banner)

    with open(args.logfile, "a") as log:
        log.write(f"\n===== watch_connections started {datetime.now(timezone.utc).isoformat()} =====\n")
        log.write(banner)
        log.flush()

        try:
            while True:
                ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                with conn.cursor() as cur:
                    cur.execute(TOTAL_SQL)
                    total = cur.fetchone()[0]
                    cur.execute(SAMPLE_SQL)
                    rows = cur.fetchall()

                flag = "  <<< SPIKE" if total >= args.alert else ""
                header = f"[{ts}] total={total}/{max_conn}{flag}"
                lines = [header]
                lines.append(
                    f"    {'user':<18} {'source_ip':<16} {'db':<22} {'cmd':<8} {'n':>4} {'idle':>5} {'oldest_s':>9}"
                )
                for user, ip, db, command, conns, idle, oldest in rows[: args.top]:
                    lines.append(
                        f"    {str(user):<18} {str(ip):<16} {str(db):<22} "
                        f"{str(command):<8} {conns:>4} {int(idle or 0):>5} {int(oldest or 0):>9}"
                    )
                block = "\n".join(lines)

                # Console: only print full detail on spikes to reduce noise; otherwise a one-liner.
                if flag:
                    print(block + "\n")
                else:
                    print(header)

                log.write(block + "\n")
                log.flush()

                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("\nStopped.")
        finally:
            conn.close()


if __name__ == "__main__":
    main()
