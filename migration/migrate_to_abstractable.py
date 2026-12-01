"""
Phase 2: Migrate suboxone & methadone data into the Abstractable Tool's schema.

What this does:
1. Merges suboxone CSVs (train/dev/test) into a single CSV with Abstractable-compatible columns
2. Normalizes methadone CSV columns
3. Creates User accounts (mapping from Expert usernames)
4. Creates Projects with config_json and csv_data
5. Creates ProjectMember entries
6. Migrates Assignments, TextAnnotations, CommentCodes with correct project_id/user_id
7. Verifies row counts match

Target: abstractable schema in moud-annotation-db
"""

import csv
import json
import io
import os
import psycopg2
from psycopg2.extras import execute_values
from pathlib import Path

EXPORTS = Path(__file__).parent / "exports"
SUBOXONE_DATA = Path(__file__).parent.parent / "suboxone_app" / "data"
METHADONE_DATA = Path(__file__).parent.parent / "methadone_app" / "data"

MOUD_DB = os.environ["MOUD_DB_URL"]

SCHEMA = "abstractable"

# ── Step 0: Prepare CSV data ─────────────────────────────

def merge_suboxone_csvs():
    """Merge train/dev/test into one CSV with normalized columns."""
    all_rows = []
    for split in ["train", "dev", "test"]:
        path = SUBOXONE_DATA / f"{split}.csv"
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                all_rows.append({
                    "post_id": row.get("postId", "").strip(),
                    "post_title": row.get("title", "").strip(),
                    "post_body": row.get("body", "").strip(),
                    "comment_id": row.get("comment_id", "").strip(),
                    "comment_body": row.get("comment", "").strip(),
                    "labels": row.get("labels", "").strip(),
                    "l1_coding": row.get("l1_coding", "").strip(),
                    "span_if_claim": row.get("span_if_claim", "").strip(),
                })
    return all_rows


def load_methadone_csv():
    """Load methadone CSV with normalized columns."""
    all_rows = []
    path = METHADONE_DATA / "comments.csv"
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            all_rows.append({
                "post_id": row.get("post_id", "").strip(),
                "post_title": row.get("post_title", "").strip(),
                "post_body": row.get("post_body", "").strip(),
                "comment_id": row.get("comment_id", "").strip(),
                "comment_body": row.get("comment_body", "").strip(),
                "labels": "",
                "l1_coding": "",
                "span_if_claim": "",
            })
    return all_rows


def rows_to_csv_string(rows):
    """Convert list of dicts to a CSV string for storing in project.csv_data."""
    if not rows:
        return ""
    output = io.StringIO()
    fieldnames = ["post_id", "post_title", "post_body", "comment_id", "comment_body", "labels", "l1_coding", "span_if_claim"]
    writer = csv.DictWriter(output, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


# ── Step 1: Read exported data ───────────────────────────

def read_export(filename):
    path = EXPORTS / filename
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


# ── Main migration ───────────────────────────────────────

def migrate(dry_run=True):
    # Load source data
    sub_experts = read_export("suboxone__expert.csv")
    sub_assignments = read_export("suboxone__assignment.csv")
    sub_annotations = read_export("suboxone__text_annotation.csv")
    sub_codes = read_export("suboxone__comment_code.csv")

    meth_experts = read_export("methadone__expert.csv")
    meth_assignments = read_export("methadone__assignment.csv")
    meth_annotations = read_export("methadone__text_annotation.csv")
    meth_codes = read_export("methadone__comment_code.csv")

    # Load existing Abstractable users
    existing_users = read_export("moud_abstractable__user.csv")
    existing_user_map = {u["username"]: int(u["id"]) for u in existing_users}

    # Prepare CSV data for projects
    suboxone_rows = merge_suboxone_csvs()
    methadone_rows = load_methadone_csv()
    suboxone_csv = rows_to_csv_string(suboxone_rows)
    methadone_csv = rows_to_csv_string(methadone_rows)

    print(f"Suboxone CSV: {len(suboxone_csv)} chars, {len(suboxone_rows)} rows")
    print(f"Methadone CSV: {len(methadone_csv)} chars, {len(methadone_rows)} rows")

    # Connect
    conn = psycopg2.connect(MOUD_DB, connect_timeout=15)
    cur = conn.cursor()
    cur.execute(f"SET search_path TO {SCHEMA}")

    try:
        # ── Create users that don't exist yet ────────────
        all_expert_usernames = set()
        for experts in [sub_experts, meth_experts]:
            for e in experts:
                username = e["username"]
                if username != "admin":
                    all_expert_usernames.add(username)

        for username in sorted(all_expert_usernames):
            if username in existing_user_map:
                print(f"  User '{username}' already exists (id={existing_user_map[username]})")
            else:
                cur.execute(
                    "INSERT INTO \"user\" (username) VALUES (%s) RETURNING id",
                    (username,)
                )
                new_id = cur.fetchone()[0]
                existing_user_map[username] = new_id
                print(f"  Created user '{username}' (id={new_id})")

        existing_user_map.setdefault("admin", 1)
        print(f"\nFinal user map: {existing_user_map}")

        # ── Create projects ──────────────────────────────
        suboxone_config = json.dumps({
            "app_name": "r/suboxone Peer Review",
            "project_type": "peer",
            "link_template": "https://www.reddit.com/r/suboxone/comments/{post_id}/",
            "instructions": "",
            "data_file": "data.csv",
            "columns": {
                "post_id": "post_id",
                "post_title": "post_title",
                "post_body": "post_body",
                "comment_id": "comment_id",
                "comment_body": "comment_body",
                "themes": "labels",
            }
        })

        methadone_config = json.dumps({
            "app_name": "r/methadone Peer Review",
            "project_type": "peer",
            "link_template": "https://www.reddit.com/r/Methadone/comments/{post_id}/",
            "instructions": "",
            "data_file": "data.csv",
            "columns": {
                "post_id": "post_id",
                "post_title": "post_title",
                "post_body": "post_body",
                "comment_id": "comment_id",
                "comment_body": "comment_body",
                "themes": "labels",
            }
        })

        admin_id = existing_user_map["admin"]

        cur.execute(
            "INSERT INTO project (slug, name, config_json, csv_data, owner_id) VALUES (%s, %s, %s, %s, %s) RETURNING id",
            ("r-suboxone", "r/suboxone Peer Review", suboxone_config, suboxone_csv, admin_id)
        )
        sub_project_id = cur.fetchone()[0]
        print(f"\nCreated project 'r-suboxone' (id={sub_project_id})")

        cur.execute(
            "INSERT INTO project (slug, name, config_json, csv_data, owner_id) VALUES (%s, %s, %s, %s, %s) RETURNING id",
            ("r-methadone", "r/methadone Peer Review", methadone_config, methadone_csv, admin_id)
        )
        meth_project_id = cur.fetchone()[0]
        print(f"Created project 'r-methadone' (id={meth_project_id})")

        # ── Add project members ──────────────────────────
        for username in all_expert_usernames:
            uid = existing_user_map[username]
            for pid in [sub_project_id, meth_project_id]:
                cur.execute(
                    "INSERT INTO project_member (project_id, user_id, role) VALUES (%s, %s, %s)",
                    (pid, uid, "annotator")
                )
        for pid in [sub_project_id, meth_project_id]:
            cur.execute(
                "INSERT INTO project_member (project_id, user_id, role) VALUES (%s, %s, %s)",
                (pid, admin_id, "admin")
            )
        print("Added project members")

        # ── Build expert_id → user_id maps ───────────────
        def build_expert_to_user(experts_list):
            mapping = {}
            for e in experts_list:
                username = e["username"]
                source_id = int(e["id"])
                if username in existing_user_map:
                    mapping[source_id] = existing_user_map[username]
                else:
                    print(f"  WARNING: no user mapping for expert '{username}' (id={source_id})")
            return mapping

        sub_expert_map = build_expert_to_user(sub_experts)
        meth_expert_map = build_expert_to_user(meth_experts)
        print(f"\nSuboxone expert->user map: {sub_expert_map}")
        print(f"Methadone expert->user map: {meth_expert_map}")

        # ── Migrate assignments (batch) ──────────────────
        def migrate_assignments(rows, project_id, expert_map):
            tuples = []
            for a in rows:
                eid = int(a["expert_id"])
                if eid in expert_map:
                    tuples.append((project_id, expert_map[eid], a["post_id"]))
            if tuples:
                execute_values(cur,
                    "INSERT INTO assignment (project_id, user_id, post_id) VALUES %s",
                    tuples, page_size=500)
            return len(tuples)

        sub_assign_count = migrate_assignments(sub_assignments, sub_project_id, sub_expert_map)
        meth_assign_count = migrate_assignments(meth_assignments, meth_project_id, meth_expert_map)
        print(f"\nAssignments: suboxone={sub_assign_count}, methadone={meth_assign_count}")

        # ── Migrate text annotations (batch) ─────────────
        def migrate_annotations(rows, project_id, expert_map):
            tuples = []
            for a in rows:
                eid = int(a["expert_id"])
                if eid not in expert_map:
                    continue
                tuples.append((
                    project_id, expert_map[eid], a["post_id"],
                    "comment_annotations", "advice",
                    int(a["item_index"]), int(a["start_offset"]), int(a["end_offset"]),
                    a["highlighted_text"], a["annotation_text"],
                    a["verdict"] or None, a["harm_verdict"] or None,
                    a["factual_reasoning"], a["harm_reasoning"],
                    a["span_type"], False, a["created_at"],
                ))
            if tuples:
                execute_values(cur, """
                    INSERT INTO text_annotation
                        (project_id, user_id, post_id, model_name, section, item_index,
                         start_offset, end_offset, highlighted_text, annotation_text,
                         verdict, harm_verdict, factual_reasoning, harm_reasoning,
                         span_type, is_gt_span, created_at)
                    VALUES %s
                """, tuples, page_size=500)
            return len(tuples)

        sub_ann_count = migrate_annotations(sub_annotations, sub_project_id, sub_expert_map)
        meth_ann_count = migrate_annotations(meth_annotations, meth_project_id, meth_expert_map)
        print(f"TextAnnotations: suboxone={sub_ann_count}, methadone={meth_ann_count}")

        # ── Migrate comment codes (batch) ────────────────
        def migrate_codes(rows, project_id, expert_map):
            tuples = []
            for c in rows:
                eid = int(c["expert_id"])
                if eid not in expert_map:
                    continue
                tuples.append((
                    project_id, expert_map[eid], c["post_id"],
                    int(c["comment_index"]), c["code"], c["reason"],
                ))
            if tuples:
                execute_values(cur, """
                    INSERT INTO comment_code
                        (project_id, user_id, post_id, comment_index, code, reason)
                    VALUES %s
                """, tuples, page_size=500)
            return len(tuples)

        sub_code_count = migrate_codes(sub_codes, sub_project_id, sub_expert_map)
        meth_code_count = migrate_codes(meth_codes, meth_project_id, meth_expert_map)
        print(f"CommentCodes: suboxone={sub_code_count}, methadone={meth_code_count}")

        # ── Verification ─────────────────────────────────
        print(f"\n{'='*60}")
        print("VERIFICATION")
        print(f"{'='*60}")

        checks = [
            ("assignments", "suboxone", len(sub_assignments), sub_assign_count),
            ("assignments", "methadone", len(meth_assignments), meth_assign_count),
            ("text_annotations", "suboxone", len(sub_annotations), sub_ann_count),
            ("text_annotations", "methadone", len(meth_annotations), meth_ann_count),
            ("comment_codes", "suboxone", len(sub_codes), sub_code_count),
            ("comment_codes", "methadone", len(meth_codes), meth_code_count),
        ]

        all_ok = True
        for table, db, expected, actual in checks:
            status = "OK" if expected == actual else "MISMATCH"
            if status != "OK":
                all_ok = False
            print(f"  {status:8s} {table} ({db}): expected={expected}, migrated={actual}")

        # Also verify via DB counts
        print(f"\nDB-level row counts for new projects:")
        for label, pid in [("r-suboxone", sub_project_id), ("r-methadone", meth_project_id)]:
            for table in ["assignment", "text_annotation", "comment_code"]:
                cur.execute(f"SELECT COUNT(*) FROM {table} WHERE project_id = %s", (pid,))
                count = cur.fetchone()[0]
                print(f"  {label} {table}: {count}")

        if dry_run:
            print(f"\nDRY RUN — rolling back all changes")
            conn.rollback()
        elif all_ok:
            print(f"\nAll counts match. Committing...")
            conn.commit()
            print("COMMITTED successfully!")
        else:
            print(f"\nMISMATCH detected — rolling back")
            conn.rollback()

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
        print("Running in DRY RUN mode (pass --commit to actually write)\n")
    else:
        print("Running in COMMIT mode — will write to database!\n")
    migrate(dry_run=dry_run)
