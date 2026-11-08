"""
Prepare top-50-per-class dataset from the raw annotated JSON.
Reads annotated_suboxone_post_with_top_level_comments.json,
filters top 50 posts per TIN class by upvotes, saves to data/top50.json.
"""

import json
from collections import defaultdict
from pathlib import Path

RAW_JSON = Path("/Users/rohanray/Downloads/annotated_suboxone_post_with_top_level_comments.json")
# Fallback: check in the data/ directory
RAW_JSON_ALT = Path(__file__).resolve().parent / "data" / "annotated_suboxone_post_with_top_level_comments.json"
OUTPUT = Path(__file__).resolve().parent / "data" / "top50.json"

LABEL_NORMALIZE = {"Psycho-Physical Effects": "Psychophysical Effects"}
TOP_N = 50


def main():
    src = RAW_JSON if RAW_JSON.exists() else RAW_JSON_ALT
    if not src.exists():
        print(f"ERROR: Cannot find raw JSON at {RAW_JSON} or {RAW_JSON_ALT}")
        print("Copy annotated_suboxone_post_with_top_level_comments.json into top50_app/data/")
        return

    with open(src) as f:
        data = json.load(f)
    print(f"Loaded {len(data)} posts from {src.name}")

    # Group posts by normalized label
    class_posts = defaultdict(list)
    for post in data:
        for label in post["tin_labels"]:
            norm = LABEL_NORMALIZE.get(label, label)
            class_posts[norm].append(post)

    # Select top N per class by upvotes
    result = {"classes": {}, "meta": {"top_n": TOP_N, "source": src.name}}
    seen_ids = set()

    for label in sorted(class_posts.keys()):
        posts = class_posts[label]
        posts_sorted = sorted(posts, key=lambda x: x["upvote"], reverse=True)
        top = posts_sorted[:TOP_N]

        result["classes"][label] = []
        for p in top:
            seen_ids.add(p["id"])
            # Format comments with C# labels
            comments = []
            for i, c in enumerate(p.get("comments", []), 1):
                comments.append({
                    "index": i,
                    "label": f"C{i}",
                    "body": c["body"],
                    "author": c["author"],
                    "comment_id": c["id"],
                    "upvotes": c.get("upvotes", 0),
                })

            result["classes"][label].append({
                "post_id": p["id"],
                "title": p["title"],
                "body": p["post"],
                "upvotes": p["upvote"],
                "upvote_ratio": p["upvote_ratio"],
                "author": p["author"],
                "link": p["link"],
                "date": p["date"],
                "labels": [LABEL_NORMALIZE.get(l, l) for l in p["tin_labels"]],
                "total_comments": p["total_comments"],
                "total_top_level_comments": p["total_top_level_comments"],
                "comments": comments,
            })

    # Summary
    print(f"\nTop {TOP_N} per class:")
    for label, posts in result["classes"].items():
        upvotes = [p["upvotes"] for p in posts]
        print(f"  {label}: {len(posts)} posts, upvotes {max(upvotes)}-{min(upvotes)}")
    print(f"\nTotal unique posts: {len(seen_ids)}")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT, "w") as f:
        json.dump(result, f, indent=2)
    print(f"Saved to {OUTPUT}")


if __name__ == "__main__":
    main()
