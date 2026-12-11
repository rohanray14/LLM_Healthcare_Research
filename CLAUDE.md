# Healthcare LLM — MOUD Reddit Analysis

LLM-powered analysis of r/suboxone posts about Medication for Opioid Use Disorder (MOUD).
Pipeline: Reddit scraping → data preparation → LLM analysis → expert review apps.

## Structure
- `pipeline/` — data acquisition, preparation, and LLM analysis scripts
  - `pipeline/scripts/` — all Python scripts and shell orchestration
  - `pipeline/data/` — input datasets (6K master, prepared batches)
  - `pipeline/outputs/` — LLM analysis results (PostLevel, ClassLevel, CrossClass)
- `review_apps/` — Flask apps for expert annotation and review
  - `expert_review_app/` — multi-expert review (deployed via Procfile)
  - `webapp/` — main MOUD post verifier (deployed via render.yaml)
  - `suboxone_app/`, `methadone_app/`, `top30_comments_app/`
- `annotation/` — generic annotation tooling
  - `annotation_tool/` — multi-dataset annotation app
  - `annotation_generator/` — template factory for new annotation apps
- `migration/` — DB schema migration scripts and exports

## Key Commands
- Run full pipeline: `python pipeline/scripts/run_full_pipeline.py`
- Run MOUD analysis: `python pipeline/scripts/run_moud_analysis.py`
- Prepare data batches: `python pipeline/scripts/prepare_top_n_by_comments.py --top 30`
- Scrape Reddit: `python pipeline/scripts/scrape_reddit_posts_browser.py`

## Deployment
- **Render** (webapp): `render.yaml` — deploys `review_apps/webapp/`
- **Railway/Procfile** (expert_review_app): `Procfile` → `main.py` → `review_apps/expert_review_app/`
- **Neon DB**: PostgreSQL for annotation data (see `.env` for `DATABASE_URL`)
- **SQLite**: `review_apps/webapp/verification.db` — local webapp data (not yet migrated to Neon)

## Environment
Requires `.env` with: `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `DATABASE_URL`, `REDDIT_CLIENT_ID`, `REDDIT_CLIENT_SECRET`

## graphify

This project has a knowledge graph at graphify-out/ with god nodes, community structure, and cross-file relationships.

- If graphify-out/wiki/index.md exists, use it for broad navigation instead of raw source browsing.
- Read graphify-out/GRAPH_REPORT.md only for broad architecture review or when query/path/explain do not surface enough context.
- After modifying code, run `graphify update .` to keep the graph current (AST-only, no API cost).
