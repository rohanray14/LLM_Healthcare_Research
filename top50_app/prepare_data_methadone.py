"""
Prepare top-50-per-theme methadone dataset.
Joins LLM-labeled batches (themes) with raw Reddit data (comments + upvotes).
Saves to data/methadone_top50.json.
"""

import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path

# --- Source files ---
BATCH2 = Path("/Users/rohanray/Downloads/LLM_1700_samples_batch2.json")
BATCH3 = Path("/Users/rohanray/Downloads/LLM_2001-4000_samples_batch3.json")
RAW_DATA = Path("/Users/rohanray/Downloads/posts_with_comments_after_deleting_adjusted_time_period.json")

OUTPUT = Path(__file__).resolve().parent / "data" / "methadone_top50.json"

TOP_N = 55

# Normalize theme labels to the 7 official codebook themes
LABEL_NORMALIZE = {
    "treatment-process": "others",
    "recovery-community-influence": "others",
}

# Display names for themes
THEME_DISPLAY = {
    "psychological-and-physical-effects-of-methadone": "Psychological and Physical Effects of Methadone",
    "methadone-how-tos": "Methadone How-Tos",
    "treatment-access": "Treatment Access",
    "managing-return-to-usage-risks": "Managing Return to Usage Risks",
    "tapering": "Tapering",
    "patient-provider-interaction": "Patient-Provider Interaction",
    "others": "Others",
}


def load_labeled_posts():
    """Load LLM batch files and return {post_id: set of normalized themes}."""
    labeled = {}
    for path in [BATCH2, BATCH3]:
        if not path.exists():
            print(f"WARNING: {path} not found, skipping")
            continue
        with open(path) as f:
            data = json.load(f)
        for post in data:
            pid = post["Id"]
            themes = post.get("gpt-4.1-mini-2025-04-14-themes", [])
            normalized = set()
            for t in themes:
                t_norm = LABEL_NORMALIZE.get(t, t)
                if t_norm in THEME_DISPLAY:
                    normalized.add(t_norm)
            if pid not in labeled:
                labeled[pid] = set()
            labeled[pid].update(normalized)
    return labeled


def format_date(utc_ts):
    """Convert unix timestamp to formatted date string."""
    try:
        return datetime.utcfromtimestamp(int(utc_ts)).strftime("%d %b %Y")
    except (ValueError, TypeError, OSError):
        return ""


def main():
    if not RAW_DATA.exists():
        print(f"ERROR: Raw data not found at {RAW_DATA}")
        return

    labeled = load_labeled_posts()
    print(f"Loaded {len(labeled)} labeled posts from LLM batches")

    with open(RAW_DATA) as f:
        raw = json.load(f)
    print(f"Loaded {len(raw)} raw posts")

    # Index raw posts by ID
    raw_by_id = {p["id"]: p for p in raw}

    # Group posts by theme
    class_posts = defaultdict(list)
    for pid, themes in labeled.items():
        if pid not in raw_by_id:
            continue
        raw_post = raw_by_id[pid]
        for theme in themes:
            class_posts[theme].append(raw_post)

    # Select top N per theme by upvotes
    result = {"classes": {}, "meta": {"top_n": TOP_N, "source": "methadone", "dataset": "methadone"}}
    seen_ids = set()

    for theme_key in sorted(class_posts.keys()):
        posts = class_posts[theme_key]
        posts_sorted = sorted(posts, key=lambda x: x.get("score", 0), reverse=True)
        top = posts_sorted[:TOP_N]

        display_name = THEME_DISPLAY.get(theme_key, theme_key)
        result["classes"][display_name] = []

        for p in top:
            seen_ids.add(p["id"])

            # Format comments
            comments = []
            for i, c in enumerate(p.get("comments", []), 1):
                # Only top-level comments (parent_id starts with t3_)
                parent = c.get("parent_id", "")
                if not parent.startswith("t3_"):
                    continue
                comments.append({
                    "index": len(comments) + 1,
                    "label": f"C{len(comments) + 1}",
                    "body": c.get("body", ""),
                    "author": c.get("author", "[deleted]"),
                    "comment_id": c.get("id", ""),
                    "upvotes": c.get("score", 0),
                })

            # Build permalink
            permalink = p.get("permalink", "")
            link = f"https://www.reddit.com{permalink}" if permalink.startswith("/") else permalink

            result["classes"][display_name].append({
                "post_id": p["id"],
                "title": p.get("title", ""),
                "body": p.get("selftext", ""),
                "upvotes": p.get("score", 0),
                "upvote_ratio": 0,
                "author": p.get("author", "[deleted]"),
                "link": link,
                "date": format_date(p.get("created_utc", 0)),
                "labels": [THEME_DISPLAY.get(t, t) for t in labeled.get(p["id"], set())],
                "total_comments": p.get("num_comments", 0),
                "total_top_level_comments": len(comments),
                "comments": comments,
            })

    # Summary
    print(f"\nTop {TOP_N} per theme:")
    for label, posts in result["classes"].items():
        if posts:
            upvotes = [p["upvotes"] for p in posts]
            print(f"  {label}: {len(posts)} posts, upvotes {max(upvotes)}-{min(upvotes)}")
        else:
            print(f"  {label}: 0 posts")
    print(f"\nTotal unique posts: {len(seen_ids)}")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT, "w") as f:
        json.dump(result, f, indent=2)
    print(f"Saved to {OUTPUT}")


if __name__ == "__main__":
    main()
