#!/usr/bin/env python3
"""
LDAP search flood script
- Randomizes cn=pgwOperDEFAULT_<num>
- Supports configurable QPS via command-line option
- Runs forever until interrupted with Ctrl+C
- Prints statistics every 5 seconds
python3 /tmp/ldap_flood.py --qps 50
"""

import argparse
import subprocess
import time
import random
import threading

# ========= Configuration =========
LDAP_HOST = "100.104.9.132"
LDAP_PORT = 16611
LDAP_BASE = "o=imsSharedProfile,o=hlr,o=nss,o=services,o=DEFAULT,dc=C-NTDB"
LDAP_PASS = "QN%Sn8jn1234"

# Statistics reporting interval (seconds)
STAT_INTERVAL = 5
# =================================

# Global counter for completed LDAP searches
ldap_counter = 0
counter_lock = threading.Lock()


def run_ldapsearch(user_num):
    """
    Execute a single ldapsearch command
    """
    global ldap_counter

    dn = f"cn=pgwOperDEFAULT_{user_num}"
    cmd = [
        "ldapsearch",
        "-x",
        "-h", LDAP_HOST,
        "-p", str(LDAP_PORT),
        "-o", "ldif-wrap=no",
        "-D", dn,
        "-w", LDAP_PASS,
        "-b", LDAP_BASE,
        "-LLL"
    ]

    try:
        subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5
        )
    except subprocess.TimeoutExpired:
        pass
    except Exception:
        pass
    finally:
        with counter_lock:
            ldap_counter += 1


def stats_reporter():
    """
    Print LDAP search count every STAT_INTERVAL seconds
    """
    global ldap_counter
    last_count = 0

    while True:
        time.sleep(STAT_INTERVAL)
        with counter_lock:
            current_count = ldap_counter

        delta = current_count - last_count
        last_count = current_count

        print(
            f"[STATS] LDAP searches performed in last "
            f"{STAT_INTERVAL}s: {delta} | Total: {current_count}"
        )


def worker(qps):
    """
    Main scheduler:
    - Sends QPS requests every second
    - Runs indefinitely until Ctrl+C
    """
    reporter_thread = threading.Thread(target=stats_reporter, daemon=True)
    reporter_thread.start()

    while True:
        threads = []

        for _ in range(qps):
            user_num = random.randint(1, 999999)
            t = threading.Thread(target=run_ldapsearch, args=(user_num,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        time.sleep(1)


def parse_args():
    """
    Parse command-line arguments
    """
    parser = argparse.ArgumentParser(
        description="LDAP search flood tool"
    )
    parser.add_argument(
        "-q",
        "--qps",
        type=int,
        default=10,
        help="Number of LDAP searches per second (default: 10)"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    print(f"[INFO] Starting LDAP flood with QPS={args.qps}")
    print("[INFO] Press Ctrl+C to stop")

    try:
        worker(args.qps)
    except KeyboardInterrupt:
        print("\n[INFO] Script stopped by user (Ctrl+C)")