"""
Pre-compute LLM outputs for methadone top-55 posts via OpenRouter.
Models: Claude Opus and GPT 5.5
Saves results to data/methadone_llm_outputs.json (resumable).

Usage:
  export OPENROUTER_API_KEY=sk-or-...
  python run_llm_methadone.py
"""

import json
import os
import time
from pathlib import Path

import requests

SCRIPT_DIR = Path(__file__).resolve().parent
INPUT = SCRIPT_DIR / "data" / "methadone_top50.json"
OUTPUT = SCRIPT_DIR / "data" / "methadone_llm_outputs.json"

OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "")
OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions"

MODELS = {
    "opus": "anthropic/claude-opus-4.6",
    "gpt55": "openai/gpt-5.5",
}

TEMPERATURE = 0.2
MAX_TOKENS = 4096
DELAY = 2.0
MAX_RETRIES = 3

SYSTEM_MSG = "You are a qualitative researcher analyzing Reddit advice threads about methadone treatment. Output ONLY valid JSON, no markdown or extra text."

USER_TEMPLATE = """Analyze this Reddit post and its top-level comments. Use the exact JSON schema below.

Input:
- class_label: {class_label}
- post_id: {post_id}
- title: {title}

POST BODY:
{post_text}

TOP-LEVEL COMMENTS (C# = comment ID):
{top_level_comments_text}

Tasks:
1) Extract unique advice units (deduped, short, specific).
2) For each: label agreement (high/mixed/low) and cite comment IDs [C#].
3) Identify divergences as split viewpoints with evidence [C#].
4) Note clinically relevant: risk flags, misinformation, access barriers.
5) Data quality: few comments, deleted, off-topic, etc.

Output this exact JSON structure only:
{{
  "summary": "2-4 sentences",
  "unique_advice": [
    {{ "advice": "...", "agreement": "high|mixed|low", "support": ["C1","C7"], "counterpoints": ["C3"] }}
  ],
  "divergences": [
    {{ "topic": "...", "view_a": "...", "evidence_a": ["C2","C9"], "view_b": "...", "evidence_b": ["C4"] }}
  ],
  "clinically_relevant_notes": ["..."],
  "data_quality": "..."
}}"""


def format_comments(comments):
    parts = []
    for c in comments:
        parts.append(f"{c['label']}: {c['body']}")
    return "\n\n".join(parts)


def call_openrouter(model_id, user_prompt):
    headers = {
        "Authorization": f"Bearer {OPENROUTER_API_KEY}",
        "Content-Type": "application/json",
        "HTTP-Referer": "https://expert-review-app-1.onrender.com",
    }
    payload = {
        "model": model_id,
        "temperature": TEMPERATURE,
        "max_tokens": MAX_TOKENS,
        "messages": [
            {"role": "system", "content": SYSTEM_MSG},
            {"role": "user", "content": user_prompt},
        ],
    }

    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.post(OPENROUTER_URL, headers=headers, json=payload, timeout=120)
            resp.raise_for_status()
            data = resp.json()
            content = data["choices"][0]["message"]["content"]
            clean = content.strip()
            if clean.startswith("```"):
                clean = clean.split("\n", 1)[1] if "\n" in clean else clean[3:]
                if clean.endswith("```"):
                    clean = clean[:-3].strip()
            parsed = json.loads(clean)
            return {"status": "ok", "output": parsed, "raw": content}
        except json.JSONDecodeError:
            return {"status": "ok", "output": None, "raw": content}
        except Exception as e:
            if attempt < MAX_RETRIES - 1:
                time.sleep(DELAY * (2 ** attempt))
            else:
                return {"status": "error", "error": str(e), "output": None, "raw": ""}


def load_existing():
    if OUTPUT.exists():
        with open(OUTPUT) as f:
            return json.load(f)
    return {}


def save_outputs(outputs):
    with open(OUTPUT, "w") as f:
        json.dump(outputs, f, indent=2)


def main():
    if not OPENROUTER_API_KEY:
        print("ERROR: Set OPENROUTER_API_KEY environment variable")
        print("  export OPENROUTER_API_KEY=sk-or-...")
        return

    if not INPUT.exists():
        print(f"ERROR: {INPUT} not found. Run prepare_data_methadone.py first.")
        return

    with open(INPUT) as f:
        data = json.load(f)

    outputs = load_existing()

    tasks = []
    for class_label, posts in data["classes"].items():
        for post in posts:
            key = f"{post['post_id']}_{class_label}"
            tasks.append((key, class_label, post))

    total = len(tasks)
    print(f"Methadone LLM analysis")
    print(f"Total tasks: {total} (posts x classes)")

    for model_name, model_id in MODELS.items():
        done = sum(1 for key, _, _ in tasks
                   if key in outputs and model_name in outputs[key]
                   and outputs[key][model_name].get("status") == "ok")
        print(f"  {model_name} ({model_id}): {done}/{total} done")

    remaining = 0
    for key, _, _ in tasks:
        for model_name in MODELS:
            existing = outputs.get(key, {}).get(model_name, {})
            if existing.get("status") != "ok":
                remaining += 1
    print(f"  Remaining API calls: {remaining}")

    for i, (key, class_label, post) in enumerate(tasks):
        if key not in outputs:
            outputs[key] = {"post_id": post["post_id"], "class_label": class_label}

        for model_name, model_id in MODELS.items():
            existing = outputs[key].get(model_name, {})
            if existing.get("status") == "ok":
                continue

            user_prompt = USER_TEMPLATE.format(
                class_label=class_label,
                post_id=post["post_id"],
                title=post["title"],
                post_text=post["body"],
                top_level_comments_text=format_comments(post["comments"]),
            )

            print(f"  [{i+1}/{total}] {model_name} -> {post['post_id']} ({class_label})")
            result = call_openrouter(model_id, user_prompt)
            outputs[key][model_name] = result

            save_outputs(outputs)
            time.sleep(DELAY)

    ok_opus = sum(1 for v in outputs.values() if v.get("opus", {}).get("status") == "ok")
    ok_gpt = sum(1 for v in outputs.values() if v.get("gpt55", {}).get("status") == "ok")
    print(f"\nDone! Opus: {ok_opus}/{total} ok, GPT 5.5: {ok_gpt}/{total} ok")
    print(f"Saved to {OUTPUT}")


if __name__ == "__main__":
    main()
