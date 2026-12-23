"""Run every statement in a .sql file through Athena, one at a time, and stop on the first error.

    python3 scripts/run_athena.py --workgroup smogscope --file aws/athena/02_views.sql
    python3 scripts/run_athena.py --workgroup smogscope --sql "SELECT * FROM smogscope_db.vw_dq_checks" --show
"""
import argparse
import re
import sys
import time

import boto3


def statements(text):
    text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in re.split(r";\s*(?:\n|$)", text) if s.strip()]


def run(client, sql, workgroup):
    qid = client.start_query_execution(QueryString=sql, WorkGroup=workgroup)["QueryExecutionId"]
    while True:
        q = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = q["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            return qid, state, q["Status"].get("StateChangeReason", ""), q.get("Statistics", {})
        time.sleep(1)


def show(client, qid, limit=50):
    rows = client.get_query_results(QueryExecutionId=qid, MaxResults=limit + 1)["ResultSet"]["Rows"]
    data = [[c.get("VarCharValue", "") for c in r["Data"]] for r in rows]
    widths = [max(len(r[i]) for r in data) for i in range(len(data[0]))] if data else []
    for r in data:
        print("  ".join(v.ljust(w) for v, w in zip(r, widths)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workgroup", default="smogscope")
    ap.add_argument("--file")
    ap.add_argument("--sql")
    ap.add_argument("--show", action="store_true", help="print the result rows")
    a = ap.parse_args()
    sqls = statements(open(a.file).read()) if a.file else [a.sql]
    client = boto3.client("athena")
    for sql in sqls:
        first = " ".join(sql.split())[:90]
        qid, state, reason, stats = run(client, sql, a.workgroup)
        scanned = stats.get("DataScannedInBytes", 0)
        print(f"[{state}] {first} ... ({scanned / 1e6:.2f} MB scanned)")
        if state != "SUCCEEDED":
            print("  reason:", reason)
            sys.exit(1)
        if a.show or a.file and a.file.endswith("03_validation.sql"):
            show(client, qid)
            print()


if __name__ == "__main__":
    main()
