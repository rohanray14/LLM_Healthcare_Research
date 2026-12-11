"""
Fetch upvote scores from Reddit for all posts in the 6K dataset.
Uses Reddit's public JSON API with rate limiting to avoid bans.
Saves results to upvotes.csv as we go (resumable).
"""

import openpyxl
import csv
import time
import json
import os
import urllib.request
import urllib.error

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
_DATA_DIR = os.path.join(os.path.dirname(_SCRIPT_DIR), "data")
XLSX_PATH = os.path.join(_DATA_DIR, "6K_data_with_comments (1).xlsx")
OUTPUT_PATH = os.path.join(_DATA_DIR, "upvotes.csv")
USER_AGENT = "Mozilla/5.0 (research-project) Python/3"
DELAY = 1.5  # seconds between requests to avoid rate limiting

def load_post_ids():
    wb = openpyxl.load_workbook(XLSX_PATH, read_only=True)
    ws = wb["Combined"]
    rows = ws.iter_rows(min_row=2, values_only=True)
    post_ids = []
    for row in rows:
        pid = row[0]
        if pid:
            post_ids.append(str(pid).strip())
    wb.close()
    return post_ids

def load_existing():
    """Load already-fetched results so we can resume."""
    existing = {}
    if os.path.exists(OUTPUT_PATH):
        with open(OUTPUT_PATH, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                existing[row["post_id"]] = row
    return existing

def fetch_score(post_id):
    """Fetch upvote score for a single Reddit post."""
    url = f"https://www.reddit.com/comments/{post_id}.json"
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode())
            post_data = data[0]["data"]["children"][0]["data"]
            return {
                "post_id": post_id,
                "score": post_data.get("score", 0),
                "upvote_ratio": post_data.get("upvote_ratio", 0),
                "num_comments": post_data.get("num_comments", 0),
                "subreddit": post_data.get("subreddit", ""),
                "status": "ok",
            }
    except urllib.error.HTTPError as e:
        return {"post_id": post_id, "score": 0, "upvote_ratio": 0,
                "num_comments": 0, "subreddit": "", "status": f"http_{e.code}"}
    except Exception as e:
        return {"post_id": post_id, "score": 0, "upvote_ratio": 0,
                "num_comments": 0, "subreddit": "", "status": f"error_{type(e).__name__}"}

def main():
    post_ids = load_post_ids()
    existing = load_existing()
    print(f"Total posts: {len(post_ids)}")
    print(f"Already fetched: {len(existing)}")

    remaining = [pid for pid in post_ids if pid not in existing]
    print(f"Remaining to fetch: {len(remaining)}")

    if not remaining:
        print("All done!")
        return

    fieldnames = ["post_id", "score", "upvote_ratio", "num_comments", "subreddit", "status"]
    file_exists = os.path.exists(OUTPUT_PATH) and len(existing) > 0

    with open(OUTPUT_PATH, "a" if file_exists else "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()

        for i, pid in enumerate(remaining):
            result = fetch_score(pid)
            writer.writerow(result)
            f.flush()

            status_char = "+" if result["status"] == "ok" else "x"
            score_str = result["score"] if result["status"] == "ok" else result["status"]
            print(f"  [{i+1}/{len(remaining)}] {status_char} {pid}: {score_str}")

            if i < len(remaining) - 1:
                time.sleep(DELAY)

    # Summary
    all_results = load_existing()
    ok = sum(1 for r in all_results.values() if r["status"] == "ok")
    print(f"\nDone! {ok}/{len(all_results)} fetched successfully.")

if __name__ == "__main__":
    main()
