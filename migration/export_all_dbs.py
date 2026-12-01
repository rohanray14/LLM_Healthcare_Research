"""
Phase 1: Export all annotation data from the 3 Render PostgreSQL databases to local CSV files.
This is a READ-ONLY script — it does not modify any data.
"""

import os
import csv
import psycopg2
from pathlib import Path

OUTPUT_DIR = Path(__file__).parent / "exports"
OUTPUT_DIR.mkdir(exist_ok=True)

# ── Connection strings ──────────────────────────────────
DBS = {
    "moud": os.environ["MOUD_DB_URL"],
    "suboxone": os.environ["SUBOXONE_DB_URL"],
    "methadone": os.environ["METHADONE_DB_URL"],
}


def export_table(cursor, table_name, db_label):
    """Export a single table to CSV. Returns row count."""
    cursor.execute(f"SELECT * FROM {table_name}")
    rows = cursor.fetchall()
    cols = [desc[0] for desc in cursor.description]

    out_path = OUTPUT_DIR / f"{db_label}__{table_name}.csv"
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(cols)
        writer.writerows(rows)

    return len(rows)


def export_db(label, conn_string):
    """Connect to a DB, discover all user tables, and export each one."""
    print(f"\n{'='*60}")
    print(f"Exporting: {label}")
    print(f"{'='*60}")

    try:
        conn = psycopg2.connect(conn_string, connect_timeout=15)
        conn.set_session(readonly=True)
        cur = conn.cursor()

        # Get all user tables (exclude system tables)
        cur.execute("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
            ORDER BY table_name
        """)
        tables = [row[0] for row in cur.fetchall()]
        print(f"Found {len(tables)} tables: {tables}")

        summary = {}
        for table in tables:
            count = export_table(cur, table, label)
            summary[table] = count
            print(f"  {table}: {count} rows")

        cur.close()
        conn.close()
        return summary

    except Exception as e:
        print(f"  ERROR connecting to {label}: {e}")
        return None


if __name__ == "__main__":
    all_summaries = {}
    for label, conn_str in DBS.items():
        result = export_db(label, conn_str)
        if result:
            all_summaries[label] = result

    # Print final summary
    print(f"\n{'='*60}")
    print("EXPORT SUMMARY")
    print(f"{'='*60}")
    for db_label, tables in all_summaries.items():
        total = sum(tables.values())
        print(f"\n{db_label} ({total} total rows):")
        for table, count in tables.items():
            print(f"  {table}: {count}")

    print(f"\nAll exports saved to: {OUTPUT_DIR.resolve()}")
