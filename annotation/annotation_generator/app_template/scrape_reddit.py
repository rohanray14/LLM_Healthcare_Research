"""Scrape Reddit posts and comments into a CSV using PullPush archive API."""
import csv
import json
import time
import requests
import sys
import warnings
warnings.filterwarnings('ignore')

URLS = [
    "https://www.reddit.com/r/dartmouth/comments/ovxxr6/financial_aid_for_international_students/",
    "https://www.reddit.com/r/dartmouth/comments/jqll1y/best_sat_subject_tests_for_dartmouth_admissions/",
    "https://www.reddit.com/r/dartmouth/comments/1ltw7tw/not_submitting_certain_aps/",
    "https://www.reddit.com/r/dartmouth/comments/u47eec/will_i_get_rescinded_if_i_get_two_cs/",
    "https://www.reddit.com/r/dartmouth/comments/1kfo1zg/how_much_do_ap_exams_matter_for_admission/",
    "https://www.reddit.com/r/dartmouth/comments/157jkfl/prospective_transfer_student/",
    "https://www.reddit.com/r/dartmouth/comments/1do3745/does_ap_help_with_admission_or_just_the_college/",
    "https://www.reddit.com/r/dartmouth/comments/1iymho0/is_foreign_language_valued_a_lot_in_admission/",
    "https://www.reddit.com/r/dartmouth/comments/1p3pydr/does_dartmouth_have_a_virtual_campus_tour/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/1fbt4a1/why_dartmouth_is_considered_a_t20_when_its_ranked/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/r3l1zj/friend_messed_up_my_dartmouth_application_what_do/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/1j48qhg/how_seriously_is_dartmouth_taken_in_the_job_market/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/uh6t8s/is_dartmouth_ed_worth_it/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/tqr0b9/is_dartmouth_weak_in_stem/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/ygmtos/dartmouth_ed_admissions_boost/",
    "https://www.reddit.com/r/dartmouth/comments/k18wf5/sat_scoreadmissions_question/",
    "https://www.reddit.com/r/dartmouth/comments/nw5lpb/housing_accommodation/",
    "https://www.reddit.com/r/dartmouth/comments/1oysy0k/does_being_a_first_gen_help_in_admissions/",
    "https://www.reddit.com/r/dartmouth/comments/13jq182/is_it_mandatory_to_send_all_ap_scores_after/",
    "https://www.reddit.com/r/dartmouth/comments/1gmq6aa/what_are_the_niches_of_interests_of_dartmouth_in/",
    "https://www.reddit.com/r/ApplyingIvyLeague/comments/1puttd1/need_honest_answer/",
    "https://www.reddit.com/r/ApplyingToCollege/comments/bgqxgp/what_i_learned_about_dartmouths_admissions/",
    "https://www.reddit.com/r/ApplyingIvyLeague/comments/abvadw/dartmouth_peer_rec/",
]

SKIP_AUTHORS = {"AutoModerator", "[deleted]"}
BASE = "https://api.pullpush.io"

s = requests.Session()
s.headers['User-Agent'] = 'DartmouthAnnotationResearch/1.0'


def extract_post_id(url):
    parts = url.rstrip("/").split("/")
    return parts[parts.index("comments") + 1]


def fetch_post(post_id):
    r = s.get(f"{BASE}/reddit/search/submission/", params={"ids": post_id}, verify=False, timeout=15)
    if r.status_code != 200:
        return None
    data = r.json().get("data", [])
    if not data:
        return None
    return data[0]


def fetch_comments(post_id):
    r = s.get(f"{BASE}/reddit/comment/search", params={"link_id": post_id, "limit": 200}, verify=False, timeout=15)
    if r.status_code != 200:
        return []
    data = r.json().get("data", [])
    return [c for c in data if c.get("author") not in SKIP_AUTHORS
            and c.get("body", "").strip() not in ("", "[deleted]", "[removed]")]


def main():
    out_path = "dartmouth_dataset.csv"
    rows = []
    failed = []

    for i, url in enumerate(URLS):
        post_id = extract_post_id(url)
        print(f"[{i+1}/{len(URLS)}] {post_id}: ", end="", flush=True)

        post = fetch_post(post_id)
        if not post:
            print("FAILED (post not found)")
            failed.append(url)
            time.sleep(1)
            continue

        title = post.get("title", "")
        body = post.get("selftext", "")
        subreddit = post.get("subreddit", "")
        link = f"https://www.reddit.com{post.get('permalink', '')}"

        comments = fetch_comments(post_id)
        print(f"{title[:50]}... ({len(comments)} comments)")

        for j, comment in enumerate(comments):
            rows.append({
                "post_id": post_id,
                "post_title": title,
                "post_body": body,
                "comment_id": f"{post_id}_C{j+1:03d}",
                "comment_body": comment.get("body", ""),
                "comment_author": comment.get("author", ""),
                "subreddit": subreddit,
                "link": link,
            })

        time.sleep(1.5)

    if rows:
        with open(out_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=[
                "post_id", "post_title", "post_body", "comment_id",
                "comment_body", "comment_author", "subreddit", "link",
            ])
            writer.writeheader()
            writer.writerows(rows)

    posts_ok = len(set(r["post_id"] for r in rows))
    print(f"\nDone! {len(rows)} comments from {posts_ok} posts saved to {out_path}")
    if failed:
        print(f"\nFailed ({len(failed)}):")
        for u in failed:
            print(f"  {u}")


if __name__ == "__main__":
    main()
