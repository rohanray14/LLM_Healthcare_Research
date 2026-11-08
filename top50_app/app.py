"""
Top-50 Review App: Browse top-50 Reddit posts per TIN class (by upvotes)
with pre-computed LLM analysis from Claude Opus and GPT 5.5.
"""

import json
import os
import sqlite3
from pathlib import Path

from flask import Flask, render_template, request, jsonify, g

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "top50-dev-key-2024")

SCRIPT_DIR = Path(__file__).resolve().parent
DB_PATH = SCRIPT_DIR / "instance" / "divergence_votes.db"

DATASETS = {
    "suboxone": {
        "label": "Suboxone",
        "data_file": SCRIPT_DIR / "data" / "top50.json",
        "llm_file": SCRIPT_DIR / "data" / "llm_outputs.json",
        "data": {},
        "llm": {},
    },
    "methadone": {
        "label": "Methadone",
        "data_file": SCRIPT_DIR / "data" / "methadone_top50.json",
        "llm_file": SCRIPT_DIR / "data" / "methadone_llm_outputs.json",
        "data": {},
        "llm": {},
    },
}


def get_dataset():
    """Return the active dataset dict based on ?dataset= param."""
    ds = request.args.get("dataset", "suboxone")
    return DATASETS.get(ds, DATASETS["suboxone"]), ds


# ---- SQLite helpers for divergence votes ----

def get_db():
    if "db" not in g:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        g.db = sqlite3.connect(str(DB_PATH))
        g.db.row_factory = sqlite3.Row
        g.db.execute("""CREATE TABLE IF NOT EXISTS votes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            post_id TEXT NOT NULL,
            class_label TEXT NOT NULL,
            model TEXT NOT NULL,
            div_index INTEGER NOT NULL,
            vote TEXT NOT NULL,
            comment TEXT DEFAULT '',
            reviewer TEXT DEFAULT '',
            dataset TEXT DEFAULT 'suboxone',
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(post_id, class_label, model, div_index, reviewer, dataset)
        )""")
        g.db.commit()
    return g.db


@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def load_data():
    for ds in DATASETS.values():
        if ds["data_file"].exists():
            with open(ds["data_file"]) as f:
                ds["data"] = json.load(f)
        if ds["llm_file"].exists():
            with open(ds["llm_file"]) as f:
                ds["llm"] = json.load(f)


@app.context_processor
def inject_dataset_info():
    """Make dataset info available to all templates."""
    ds_key = request.args.get("dataset", "suboxone")
    return {
        "dataset": ds_key,
        "dataset_label": DATASETS.get(ds_key, DATASETS["suboxone"])["label"],
        "all_datasets": {k: v["label"] for k, v in DATASETS.items()},
    }


@app.route("/")
def dashboard():
    ds, ds_key = get_dataset()
    DATA = ds["data"]
    LLM_OUTPUTS = ds["llm"]

    classes = DATA.get("classes", {})
    selected = request.args.get("class", "")
    sort_by = request.args.get("sort", "upvotes")
    search = request.args.get("search", "").strip()

    class_names = sorted(classes.keys())
    class_counts = {label: len(posts) for label, posts in classes.items()}

    if selected and selected in classes:
        posts = list(classes[selected])
    else:
        seen = set()
        posts = []
        for label in class_names:
            for p in classes[label]:
                if p["post_id"] not in seen:
                    seen.add(p["post_id"])
                    posts.append(p)

    if search:
        search_lower = search.lower()
        posts = [p for p in posts
                 if search_lower in p["title"].lower()
                 or search_lower in p["post_id"].lower()]

    if sort_by == "upvotes":
        posts = sorted(posts, key=lambda x: x["upvotes"], reverse=True)
    elif sort_by == "comments":
        posts = sorted(posts, key=lambda x: x["total_comments"], reverse=True)
    elif sort_by == "date":
        posts = sorted(posts, key=lambda x: x.get("date", ""), reverse=True)

    opus_done = 0
    gpt55_done = 0
    for p in posts:
        key = f"{p['post_id']}_{selected}" if selected else None
        if not key:
            for k in LLM_OUTPUTS:
                if k.startswith(p["post_id"] + "_"):
                    key = k
                    break
        p["has_opus"] = bool(key and LLM_OUTPUTS.get(key, {}).get("opus", {}).get("status") == "ok")
        p["has_gpt55"] = bool(key and LLM_OUTPUTS.get(key, {}).get("gpt55", {}).get("status") == "ok")
        if p["has_opus"]:
            opus_done += 1
        if p["has_gpt55"]:
            gpt55_done += 1

    all_ids = set()
    for label in class_names:
        for p in classes[label]:
            all_ids.add(p["post_id"])

    return render_template("dashboard.html",
                           classes=class_names,
                           class_counts=class_counts,
                           selected=selected,
                           sort_by=sort_by,
                           search=search,
                           posts=posts,
                           total_posts=len(posts),
                           total_all=len(all_ids),
                           opus_done=opus_done,
                           gpt55_done=gpt55_done)


@app.route("/post/<post_id>")
def post_detail(post_id):
    ds, ds_key = get_dataset()
    DATA = ds["data"]
    LLM_OUTPUTS = ds["llm"]

    classes = DATA.get("classes", {})
    class_filter = request.args.get("class", "")

    post = None
    post_class = class_filter
    for label, posts in classes.items():
        for p in posts:
            if p["post_id"] == post_id:
                post = p
                if not post_class:
                    post_class = label
                break
        if post:
            break

    if not post:
        return "Post not found", 404

    key = f"{post_id}_{post_class}"
    llm = LLM_OUTPUTS.get(key, {})

    if not llm.get("opus"):
        for k, v in LLM_OUTPUTS.items():
            if k.startswith(post_id + "_"):
                llm = v
                break

    opus_output = llm.get("opus", {}).get("output")
    gpt55_output = llm.get("gpt55", {}).get("output")

    prev_id = next_id = None
    if post_class and post_class in classes:
        class_posts = sorted(classes[post_class], key=lambda x: x["upvotes"], reverse=True)
        ids = [p["post_id"] for p in class_posts]
        if post_id in ids:
            idx = ids.index(post_id)
            if idx > 0:
                prev_id = ids[idx - 1]
            if idx < len(ids) - 1:
                next_id = ids[idx + 1]

    return render_template("post_detail.html",
                           post=post,
                           post_class=post_class,
                           opus=opus_output,
                           gpt55=gpt55_output,
                           prev_id=prev_id,
                           next_id=next_id)


# ---- Divergence review routes ----

def _build_divergence_index(ds=None):
    """Build a list of (post_id, class_label, post, divergences_by_model)."""
    if ds is None:
        ds, _ = get_dataset()
    DATA = ds["data"]
    LLM_OUTPUTS = ds["llm"]

    classes = DATA.get("classes", {})
    items = []
    for class_label in sorted(classes.keys()):
        for post in classes[class_label]:
            key = f"{post['post_id']}_{class_label}"
            llm = LLM_OUTPUTS.get(key, {})
            opus_divs = (llm.get("opus", {}).get("output") or {}).get("divergences", [])
            gpt_divs = (llm.get("gpt55", {}).get("output") or {}).get("divergences", [])
            if opus_divs or gpt_divs:
                items.append({
                    "post_id": post["post_id"],
                    "class_label": class_label,
                    "title": post["title"],
                    "upvotes": post["upvotes"],
                    "opus_count": len(opus_divs),
                    "gpt_count": len(gpt_divs),
                })
    return items


@app.route("/divergences")
def divergence_list():
    ds, ds_key = get_dataset()
    items = _build_divergence_index(ds)
    reviewer = request.args.get("reviewer", "")
    class_filter = request.args.get("class", "")

    db = get_db()
    vote_rows = db.execute(
        "SELECT post_id, class_label, COUNT(*) as cnt FROM votes WHERE dataset=? GROUP BY post_id, class_label",
        (ds_key,)
    ).fetchall()
    vote_map = {(r["post_id"], r["class_label"]): r["cnt"] for r in vote_rows}

    for item in items:
        total_divs = item["opus_count"] + item["gpt_count"]
        voted = vote_map.get((item["post_id"], item["class_label"]), 0)
        item["total_divs"] = total_divs
        item["voted"] = voted
        item["complete"] = voted >= total_divs

    class_names = sorted(set(i["class_label"] for i in items))
    if class_filter:
        items = [i for i in items if i["class_label"] == class_filter]

    return render_template("divergence_list.html",
                           items=items,
                           classes=class_names,
                           selected_class=class_filter,
                           reviewer=reviewer,
                           total_posts=len(items),
                           done_posts=sum(1 for i in items if i["complete"]))


@app.route("/divergences/<post_id>")
def divergence_review(post_id):
    ds, ds_key = get_dataset()
    DATA = ds["data"]
    LLM_OUTPUTS = ds["llm"]

    class_label = request.args.get("class", "")
    reviewer = request.args.get("reviewer", "")
    classes = DATA.get("classes", {})

    post = None
    if class_label and class_label in classes:
        for p in classes[class_label]:
            if p["post_id"] == post_id:
                post = p
                break

    if not post:
        for label, posts in classes.items():
            for p in posts:
                if p["post_id"] == post_id:
                    post = p
                    if not class_label:
                        class_label = label
                    break
            if post:
                break

    if not post:
        return "Post not found", 404

    key = f"{post_id}_{class_label}"
    llm = LLM_OUTPUTS.get(key, {})
    opus_out = (llm.get("opus", {}).get("output") or {})
    gpt_out = (llm.get("gpt55", {}).get("output") or {})
    opus_divs = opus_out.get("divergences", [])
    gpt_divs = gpt_out.get("divergences", [])

    divergences = []
    for i, d in enumerate(opus_divs):
        divergences.append({**d, "model": "opus", "model_label": "Claude Opus", "index": i})
    for i, d in enumerate(gpt_divs):
        divergences.append({**d, "model": "gpt55", "model_label": "GPT 5.5", "index": i})

    db = get_db()
    rows = db.execute(
        "SELECT model, div_index, vote, comment FROM votes WHERE post_id=? AND class_label=? AND dataset=?",
        (post_id, class_label, ds_key)
    ).fetchall()
    existing_votes = {}
    for r in rows:
        existing_votes[(r["model"], r["div_index"])] = {
            "vote": r["vote"], "comment": r["comment"]
        }

    for d in divergences:
        ev = existing_votes.get((d["model"], d["index"]))
        d["saved_vote"] = ev["vote"] if ev else ""
        d["saved_comment"] = ev["comment"] if ev else ""

    idx_items = _build_divergence_index(ds)
    if class_label:
        idx_items = [i for i in idx_items if i["class_label"] == class_label]
    ids = [(i["post_id"], i["class_label"]) for i in idx_items]
    current = (post_id, class_label)
    prev_item = next_item = None
    if current in ids:
        ci = ids.index(current)
        if ci > 0:
            prev_item = idx_items[ci - 1]
        if ci < len(ids) - 1:
            next_item = idx_items[ci + 1]

    return render_template("divergence_review.html",
                           post=post,
                           class_label=class_label,
                           divergences=divergences,
                           reviewer=reviewer,
                           prev_item=prev_item,
                           next_item=next_item,
                           current_index=(ids.index(current) + 1) if current in ids else 0,
                           total_in_class=len(ids))


@app.route("/api/vote", methods=["POST"])
def save_vote():
    data = request.get_json()
    post_id = data.get("post_id", "")
    class_label = data.get("class_label", "")
    model = data.get("model", "")
    div_index = data.get("div_index", 0)
    vote = data.get("vote", "")
    comment = data.get("comment", "")
    reviewer = data.get("reviewer", "")
    ds_key = data.get("dataset", "suboxone")

    if not all([post_id, model, vote]):
        return jsonify({"error": "Missing fields"}), 400

    db = get_db()
    db.execute("""INSERT INTO votes (post_id, class_label, model, div_index, vote, comment, reviewer, dataset, updated_at)
                  VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                  ON CONFLICT(post_id, class_label, model, div_index, reviewer, dataset)
                  DO UPDATE SET vote=excluded.vote, comment=excluded.comment, updated_at=CURRENT_TIMESTAMP""",
               (post_id, class_label, model, div_index, vote, comment, reviewer, ds_key))
    db.commit()
    return jsonify({"status": "saved"})


@app.route("/health")
def health():
    total = 0
    for ds in DATASETS.values():
        total += sum(len(v) for v in ds["data"].get("classes", {}).values())
    return jsonify({"status": "ok", "posts": total})


with app.app_context():
    load_data()

if __name__ == "__main__":
    app.run(debug=True, port=5006)
