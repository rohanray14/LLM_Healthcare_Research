# Graph Report - RoahnRay_Healthcare_LLM  (2026-08-14)

## Corpus Check
- Corpus is ~49,245 words - fits in a single context window. You may not need a graph.

## Summary
- 394 nodes · 692 edges · 29 communities (20 shown, 9 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 28 edges (avg confidence: 0.8)
- Token cost: 158,284 input · 158,284 output

## Community Hubs (Navigation)
- Webapp Core Routes & Models
- Expert Review App (Suboxone)
- Methadone Review App
- Webapp UI Templates & Concepts
- Multi-App UI Components
- Reddit Scraping & Analysis Scripts
- Cross-Class Report & Admin Templates
- Top30 Comments App Routes
- Google Sheets Sync
- Full Analysis Pipeline
- Top30 Data Loading
- Expert Review Data Loading
- Reddit API Scraping
- Deployment Configuration
- Upvote-Based Data Prep
- Next20 Overnight Batch
- DB Connection Manager
- Comment-Based Data Prep
- Class Synthesis Pipeline
- Next20 Data Prep
- Expert Review Auth Pages
- Methadone Deployment Config
- Methadone Auth Pages
- Combined Input Prep
- Top30 Deployment Config
- Top30 Class Views
- Webapp Build Script

## God Nodes (most connected - your core abstractions)
1. `get_db()` - 39 edges
2. `login_required()` - 17 edges
3. `get_expert()` - 13 edges
4. `get_expert()` - 13 edges
5. `Webapp Base HTML Layout` - 9 edges
6. `run_post_level()` - 8 edges
7. `get_user()` - 8 edges
8. `post_detail()` - 8 edges
9. `push_annotations()` - 8 edges
10. `Cross-Class Analysis Report` - 8 edges

## Surprising Connections (you probably didn't know these)
- `MOUD Post Verifier Service` --semantically_similar_to--> `Expert Review App Service`  [INFERRED] [semantically similar]
  render.yaml → expert_review_app/render.yaml
- `Expert Review Annotation UI (Suboxone)` --semantically_similar_to--> `Methadone Review Annotation UI (L1 codes + CLAIM spans)`  [INFERRED] [semantically similar]
  expert_review_app/templates/review.html → methadone_app/templates/review.html
- `Factual Accuracy 4-point Likert Scale` --semantically_similar_to--> `Verdict System (correct/incorrect/not_sure) for LLM Output Review`  [INFERRED] [semantically similar]
  expert_review_app/templates/review.html → top30_comments_app/templates/post_detail.html
- `Methadone App Base Layout Template` --semantically_similar_to--> `Top30 Comments App Base Layout Template`  [INFERRED] [semantically similar]
  methadone_app/templates/base.html → top30_comments_app/templates/base.html
- `Top30 Comments App Registration Page` --semantically_similar_to--> `Webapp Registration Template (with Role Selection)`  [INFERRED] [semantically similar]
  top30_comments_app/templates/register.html → webapp/templates/register.html

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **MOUD Post Classification System** — crossclass_report_co_occuring_drug_usage, crossclass_report_moud_administration, crossclass_report_access_logistics, crossclass_report_psycho_physical_effects, crossclass_report_tapering, crossclass_report_others [EXTRACTED 1.00]
- **Expert Review Admin UI Templates** — expert_review_app_templates_admin_admin_panel, expert_review_app_templates_admin_db_database_viewer, expert_review_app_templates_admin_review_admin_review, expert_review_app_templates_base_base_template [EXTRACTED 1.00]
- **MOUD Analysis Pipeline (Reddit to Synthesis)** — reddit_links_reddit_suboxone_posts, run_moud_analysis_run_moud_analysis_py, run_moud_analysis_run_class_synthesis_py, crossclass_report_cross_class_analysis [INFERRED 0.85]
- **Shared Text Annotation Pattern across all three apps** — expert_review_app_templates_review_annotation_ui, methadone_app_templates_review_annotation_ui, top30_comments_app_templates_post_detail_post_detail_view, concept_text_highlight_annotation [INFERRED 0.85]
- **Flask + Gunicorn + Render.com deployment stack** — methadone_app_render_deployment_config, methadone_app_requirements_dependencies, top30_comments_app_render_deployment_config, top30_comments_app_requirements_dependencies [INFERRED 0.95]
- **Methadone Admin Feature Suite (panel, db viewer, review)** — methadone_app_templates_admin_admin_panel, methadone_app_templates_admin_db_database_viewer, methadone_app_templates_admin_review_admin_review [EXTRACTED 1.00]
- **Annotation Workflow Pipeline** — webapp_templates_annotator_dashboard_page, webapp_templates_annotate_post_annotation_interface, concept_span_level_annotation, concept_comment_level_codes [INFERRED 0.85]
- **Expert Review Workflow Pipeline** — webapp_templates_expert_review_dashboard_page, webapp_templates_review_post_page, concept_expert_verdict [INFERRED 0.85]
- **Authentication Flow** — webapp_templates_login_page, webapp_templates_register_page, concept_user_roles [EXTRACTED 1.00]

## Communities (29 total, 9 thin omitted)

### Community 0 - "Webapp Core Routes & Models"
Cohesion: 0.07
Nodes (72): annotate_post(), annotator_dashboard(), api_progress(), dashboard(), expert_review_dashboard(), export_data(), login(), login_required() (+64 more)

### Community 1 - "Expert Review App (Suboxone)"
Cohesion: 0.12
Nodes (30): admin(), admin_add_expert(), admin_assign(), admin_db(), admin_delete_expert(), admin_export_csv(), admin_review(), assign_all_posts() (+22 more)

### Community 2 - "Methadone Review App"
Cohesion: 0.13
Nodes (29): admin(), admin_add_expert(), admin_assign(), admin_db(), admin_delete_expert(), admin_export_csv(), admin_review(), dashboard() (+21 more)

### Community 3 - "Webapp UI Templates & Concepts"
Cohesion: 0.10
Nodes (26): Auto-Save with Debounce Pattern, Claim Credibility Classification (supported/unsupported/misleading/unclear), Comment-Level Code Toggles (EXPER, HEDGED, etc.), Evidence Type Classification (clinical/anecdotal/general_knowledge/misinformation), Expert Verdict System (correct/incorrect/rumor/unsure), Google Sheets Push/Pull Sync, LLM Analysis Display (summary, divergences, clinical notes), Span-Level CLAIM Annotation System (+18 more)

### Community 4 - "Multi-App UI Components"
Cohesion: 0.10
Nodes (26): Bootstrap 5 UI Framework (shared across all apps), Expert User Management (add/delete/assign posts), Smart Word Boundary Snapping for Text Selection, Text Highlight Annotation Pattern (select text, annotate spans), Expert Review Dashboard Template, Annotation Save/Delete API Client (expert_review_app), Expert Review Annotation UI (Suboxone), Clinical Annotation Modal (Accuracy + Harm Likert) (+18 more)

### Community 5 - "Reddit Scraping & Analysis Scripts"
Cohesion: 0.13
Nodes (20): main(), Remove the placeholder/filler text from post_text and top_level_comments_text…, Path, call_claude(), call_openai(), main(), Agentic MOUD peer-response analysis. Reads…, clean_text() (+12 more)

### Community 6 - "Cross-Class Report & Admin Templates"
Cohesion: 0.09
Nodes (23): Access Barriers, Access Logistics, Co-occuring Drug Usage, Cross-Class Analysis Report, Divergence Axes, Misinformation Patterns, MOUD Administration, Others Class (+15 more)

### Community 7 - "Top30 Comments App Routes"
Cohesion: 0.17
Nodes (19): class_detail(), class_summaries(), dashboard(), delete_annotation(), get_user(), login(), logout(), post_detail() (+11 more)

### Community 8 - "Google Sheets Sync"
Cohesion: 0.13
Nodes (21): get_user_setting(), set_user_setting(), get_active_sheet_id(), _get_client(), _get_or_create_tab(), _get_spreadsheet(), get_sync_status(), is_configured() (+13 more)

### Community 9 - "Full Analysis Pipeline"
Cohesion: 0.23
Nodes (18): Exception, APITimeoutError, call_anthropic(), call_gemini(), call_openai(), extract_json_block(), main(), parse_post_json() (+10 more)

### Community 10 - "Top30 Data Loading"
Cohesion: 0.22
Nodes (13): init_data(), load_all(), load_class_summaries(), load_comments(), load_posts(), load_top30_post_ids(), _parse_comments_text(), Return dict keyed by class_label with class-level synthesis data. (+5 more)

### Community 11 - "Expert Review Data Loading"
Cohesion: 0.27
Nodes (9): init_data(), _build_posts_and_comments(), _compute_gt_spans(), load_all(), _load_csv(), Load a CSV file and group rows by post_id. Handles column order differences…, Convert grouped CSV data into posts and comment dicts., Load dev and test CSVs. Returns (post_ids, posts, comments, models). (+1 more)

### Community 12 - "Reddit API Scraping"
Cohesion: 0.27
Nodes (9): Reddit, clean_text(), fetch_post_and_comments(), get_post_id_from_link(), main(), Reddit post and top-level comments scraper. Install dependencies: pip install…, Extract Reddit post ID from post URL., Normalize whitespace and strip. (+1 more)

### Community 13 - "Deployment Configuration"
Cohesion: 0.29
Nodes (7): Expert Review Database (Render), Expert Review App Service, Flask Framework, Gunicorn, MOUD Database (Render), MOUD Post Verifier Service, Root Requirements (delegates to expert_review_app)

### Community 14 - "Upvote-Based Data Prep"
Cohesion: 0.38
Nodes (6): combine_comments(), main(), DataFrame, Select top N posts per class from the 6K dataset, ranked by Reddit upvotes…, Scrape upvote scores from Reddit for all post IDs., scrape_scores()

### Community 15 - "Next20 Overnight Batch"
Cohesion: 0.29
Nodes (6): CLASS_LEVEL_OUTPUT, CROSS_CLASS_JSON, CROSS_CLASS_MD, INPUT_EXCEL, POST_LEVEL_OUTPUT, run_next20_overnight.sh script

### Community 17 - "Comment-Based Data Prep"
Cohesion: 0.67
Nodes (3): combine_comments(), main(), Select top N posts per class from the 6K dataset, ranked by number of comments.…

### Community 18 - "Class Synthesis Pipeline"
Cohesion: 0.67
Nodes (3): call_openai(), main(), Class-level pattern synthesis for MOUD analysis. Reads post-level LLM outputs…

## Knowledge Gaps
- **50 isolated node(s):** `run_next20_overnight.sh script`, `INPUT_EXCEL`, `POST_LEVEL_OUTPUT`, `CLASS_LEVEL_OUTPUT`, `CROSS_CLASS_MD` (+45 more)
  These have ≤1 connection - possible missing edges or undocumented components.
- **9 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `get_db()` connect `Webapp Core Routes & Models` to `DB Connection Manager`, `Google Sheets Sync`?**
  _High betweenness centrality (0.018) - this node is a cross-community bridge._
- **Why does `DBConnection` connect `DB Connection Manager` to `Webapp Core Routes & Models`?**
  _High betweenness centrality (0.006) - this node is a cross-community bridge._
- **Why does `push_annotations()` connect `Google Sheets Sync` to `Webapp Core Routes & Models`?**
  _High betweenness centrality (0.005) - this node is a cross-community bridge._
- **What connects `run_next20_overnight.sh script`, `INPUT_EXCEL`, `POST_LEVEL_OUTPUT` to the rest of the system?**
  _50 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Webapp Core Routes & Models` be split into smaller, more focused modules?**
  _Cohesion score 0.07228070175438596 - nodes in this community are weakly interconnected._
- **Should `Expert Review App (Suboxone)` be split into smaller, more focused modules?**
  _Cohesion score 0.12121212121212122 - nodes in this community are weakly interconnected._
- **Should `Methadone Review App` be split into smaller, more focused modules?**
  _Cohesion score 0.1265597147950089 - nodes in this community are weakly interconnected._