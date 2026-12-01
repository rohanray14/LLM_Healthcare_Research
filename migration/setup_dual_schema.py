"""
Set up dual-schema routing: peer and expert schemas for data tables,
shared tables stay in abstractable schema.

Creates peer/expert schemas, copies data tables, moves data based on
project_type, then drops data tables from abstractable.
"""

import os
import psycopg2
from psycopg2.extras import execute_values

MOUD_DB = os.environ.get("MOUD_DB_URL",
    "postgresql://moud_annotation_db_user:eYBMLJn8ofP9CLgkBlVrMrbmoI1StWTf@dpg-d9o4cf3ncjis73b8d5j0-a.oregon-postgres.render.com/moud_annotation_db")

DATA_TABLES = ["assignment", "text_annotation", "comment_code"]


def run(dry_run=True):
    conn = psycopg2.connect(MOUD_DB, connect_timeout=15)
    cur = conn.cursor()

    try:
        # ── 1. Create schemas ────────────────────────────
        print("Creating peer and expert schemas...")
        cur.execute("CREATE SCHEMA IF NOT EXISTS peer")
        cur.execute("CREATE SCHEMA IF NOT EXISTS expert")

        # ── 2. Create data tables in both schemas ────────
        for schema in ["peer", "expert"]:
            for table in DATA_TABLES:
                # Drop if exists (in case of re-run)
                cur.execute(f"DROP TABLE IF EXISTS {schema}.{table} CASCADE")
                # Create with same structure but no data
                cur.execute(f"""
                    CREATE TABLE {schema}.{table}
                    (LIKE abstractable.{table} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)
                """)
                # Re-create sequences for serial/identity columns
                cur.execute(f"""
                    SELECT column_name, column_default
                    FROM information_schema.columns
                    WHERE table_schema = 'abstractable' AND table_name = '{table}'
                    AND column_default LIKE 'nextval%%'
                """)
                for col, default in cur.fetchall():
                    seq_name = f"{schema}.{table}_{col}_seq"
                    cur.execute(f"CREATE SEQUENCE IF NOT EXISTS {seq_name}")
                    cur.execute(f"ALTER TABLE {schema}.{table} ALTER COLUMN {col} SET DEFAULT nextval('{seq_name}')")
            print(f"  Created tables in {schema} schema")

        # ── 3. Determine which projects are peer vs expert ─
        cur.execute("SET search_path TO abstractable")
        cur.execute("SELECT id, slug, config_json FROM project")
        projects = cur.fetchall()

        peer_ids = []
        expert_ids = []
        for pid, slug, config_json in projects:
            import json
            config = json.loads(config_json or "{}")
            ptype = config.get("project_type", "peer")
            if ptype == "expert":
                expert_ids.append(pid)
                print(f"  Project '{slug}' (id={pid}) → expert")
            else:
                peer_ids.append(pid)
                print(f"  Project '{slug}' (id={pid}) → peer")

        # ── 4. Move data to appropriate schemas ──────────
        for table in DATA_TABLES:
            # Move peer data
            if peer_ids:
                placeholders = ",".join(["%s"] * len(peer_ids))
                cur.execute(f"""
                    INSERT INTO peer.{table}
                    SELECT * FROM abstractable.{table}
                    WHERE project_id IN ({placeholders})
                """, peer_ids)
                print(f"  Moved {cur.rowcount} rows from abstractable.{table} → peer.{table}")

                # Set sequence to max id
                cur.execute(f"SELECT COALESCE(MAX(id), 0) FROM peer.{table}")
                max_id = cur.fetchone()[0]
                if max_id > 0:
                    cur.execute(f"SELECT setval('peer.{table}_id_seq', {max_id})")

            # Move expert data
            if expert_ids:
                placeholders = ",".join(["%s"] * len(expert_ids))
                cur.execute(f"""
                    INSERT INTO expert.{table}
                    SELECT * FROM abstractable.{table}
                    WHERE project_id IN ({placeholders})
                """, expert_ids)
                print(f"  Moved {cur.rowcount} rows from abstractable.{table} → expert.{table}")

                cur.execute(f"SELECT COALESCE(MAX(id), 0) FROM expert.{table}")
                max_id = cur.fetchone()[0]
                if max_id > 0:
                    cur.execute(f"SELECT setval('expert.{table}_id_seq', {max_id})")

        # ── 5. Verify counts match ───────────────────────
        print(f"\n{'='*60}")
        print("VERIFICATION")
        print(f"{'='*60}")

        all_ok = True
        for table in DATA_TABLES:
            cur.execute(f"SELECT COUNT(*) FROM abstractable.{table}")
            original = cur.fetchone()[0]

            cur.execute(f"SELECT COUNT(*) FROM peer.{table}")
            peer_count = cur.fetchone()[0]

            cur.execute(f"SELECT COUNT(*) FROM expert.{table}")
            expert_count = cur.fetchone()[0]

            match = (peer_count + expert_count) == original
            status = "OK" if match else "MISMATCH"
            if not match:
                all_ok = False
            print(f"  {status:8s} {table}: original={original}, peer={peer_count}, expert={expert_count}, sum={peer_count + expert_count}")

        if not all_ok:
            print("\nMISMATCH — rolling back")
            conn.rollback()
            return

        # ── 6. Drop data tables from abstractable ────────
        if not dry_run:
            print("\nDropping data tables from abstractable schema...")
            for table in reversed(DATA_TABLES):
                cur.execute(f"DROP TABLE abstractable.{table} CASCADE")
                print(f"  Dropped abstractable.{table}")

        # ── 7. Grant permissions ─────────────────────────
        # Ensure the DB user can access both schemas
        cur.execute("SELECT current_user")
        db_user = cur.fetchone()[0]
        for schema in ["peer", "expert"]:
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {db_user}")
            cur.execute(f"GRANT ALL ON ALL TABLES IN SCHEMA {schema} TO {db_user}")
            cur.execute(f"GRANT ALL ON ALL SEQUENCES IN SCHEMA {schema} TO {db_user}")

        if dry_run:
            print(f"\nDRY RUN — rolling back")
            conn.rollback()
        else:
            print(f"\nCommitting...")
            conn.commit()
            print("DONE!")

    except Exception as e:
        conn.rollback()
        print(f"\nERROR: {e}")
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    import sys
    dry_run = "--commit" not in sys.argv
    if dry_run:
        print("DRY RUN mode (pass --commit to write)\n")
    else:
        print("COMMIT mode — will modify database!\n")
    run(dry_run=dry_run)
