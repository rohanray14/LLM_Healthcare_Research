# Weekly Progress Report -- NIH MOUD / Peer Advice Annotation Project
**Rohan Ray | Summer -- Fall 2026**
**Prepared for: Prof. Sarah Preum | Friday Meeting**

---

## Week 1: Aug 1--7 | Expert Review App v1 + Clinician Onboarding

| Task | Est. Hours |
|---|---|
| Build and deploy Expert Review App on Render with clinician login seeding (Jacob, Sarah Lord, Bryan, Luke) | 5.0 |
| Update annotation UI per clinician feedback: remove pre-highlighted spans, revise Likert scale | 1.5 |
| Rebuild annotation app to load dev + test sheets from r/Suboxone dataset | 1 |
| Implement admin dashboard with post assignment, per-expert stats, "Unsure" reasoning textboxes | 2.0 |
| Fix user persistence bug (experts disappearing on reload/redeploy) | 1.0 |
| Enforce one-expert-per-post assignment in admin panel; fix zero-post display bug | 1.0 |
| **Week Total** | **11.5** |

---

## Week 2: Aug 8--14 | Annotation UX Overhaul + Methadone App + Speech-to-Text

| Task | Est. Hours |
|---|---|
| Address Nikil's requests: update instructions with examples, confirm persistence fix, add theme + comment count in admin | 1.5 |
| Split annotation into two independent questions (factual accuracy + potential harm) with conditional reasoning fields | 1.5 |
| Add speech-to-text mic buttons on all annotation textboxes (Web Speech API) | 1 |
| Load full train set (231 posts) from correct Google Sheet tab | 0.5 |
| Address Jacob's feedback: reframe questions as statements, add hint labels, smart word-boundary selection, encourage elaboration | 2.0 |
| Filter out comments without semantic markers (CLAIM, HEDGE, EXPER) from expert review | 0.5 |
| Build r/Methadone peer annotation tool as separate app with span-level CLAIM and comment-level L1 coding | 4.0 |
| Add Exclude tag with reason textbox; deploy methadone app on Render | 1.0 |
| Add /admin/db database viewer; implement multi-annotator support | 1.5 |
| UI polish: per-expert admin review blocks, annotated comments column | 1.0 |
| **Week Total** | **14.5** |

---

## Week 3: Aug 15--21 | HEDGED Spans + UI Polish + Clinician Coordination

| Task | Est. Hours |
|---|---|
| Add HEDGED span annotation alongside CLAIM with mode toggle and keyboard shortcuts (C/H) | 2 |
| UI polish: progress dots, sticky span mode bar, warm backgrounds, blue-gray headers, pill badges, smooth scrolling | 1 |
| Add total/completed/remaining comment counts on dashboard and per-annotator progress on admin | 1.5 |
| Update CLAIM description and instruction wording per Nikil and expert feedback | 0.5 |
| Support live expert annotation sessions; coordinate onboarding email and instruction manual with Nikil | 2.0 |
| Team calls and clinician coordination (meeting prep, expert assignment of 10 posts / 77 comments each) | 2.0 |
| **Week Total** | **9.0** |

---

## Week 4: Aug 22--28 | r/Suboxone Peer Tool + Pre-Annotation Seeding

| Task | Est. Hours |
|---|---|
| Build and deploy r/Suboxone Peer Advice tool on Render with paid PostgreSQL | 2 |
| Pre-load L1 coding tags (CLAIM, HEDGE) and CLAIM spans using fuzzy/multi-strategy span matching | 1.5 |
| Build generic multi-project annotation tool configurable from CSV upload (early abstractable tool) | 2.0 |
| Implement HEDGE "needs span" badges (clickable/dismissable); fix HEDGED auto-removal bug | 1.5 |
| Re-upload full dev + test dataset without filters (134 posts, 1,446 comments); add dev/test split badges | 0.5 |
| Add train split (55 posts) without impacting existing annotations; fix annotated comments count bugs | 1.0 |
| **Week Total** | **8.5** |

---

## Week 5: Aug 29 -- Sep 4 | Speech-to-Text Bug Fix + Train Data Fix + Filters

| Task | Est. Hours |
|---|---|
| Debug and fix speech-to-text bug reported by Dr. Sarah Moore (autocomplete, modal listener, finalTranscript) | 2.5 |
| Replace train.csv with correct 231 train posts. Fix the data integrity issues. | 1.5 |
| Show full FA/PH annotation comments on admin review pages instead of truncating | 1.0 |
| Add Type column and annotator/type filters to admin dashboard | 2.0 |
| Update instruction wording ("any" to "every"); remove train_ prefix from post IDs | 0.5 |
| Team calls and clinician progress monitoring (Sarah Lord: 50+, Jacob: 2 -- flagged to Prof. Preum) | 1.5 |
| Test and verify all changes across both peer and expert tools | 1.0 |
| **Week Total** | **10.0** |

---

## Week 6: Sep 5--11 | Database Infrastructure + Clinician Support

| Task | Est. Hours |
|---|---|
| Upgrade all 3 Render databases to paid PostgreSQL ($10.50/month each): provision instances, migrate existing SQLite data, configure connection strings, verify persistence across redeploys, and test backup/restore workflows | 3.0 |
| Share GitHub repo with Nikil: restructure project directories, clean up legacy code paths, add inline documentation for onboarding, and walk through codebase on call | 2.5 |
| Monitor clinician annotation progress (Sarah Lord: 50+ comments, Jacob: 2); flag low engagement to Prof. Preum; troubleshoot login and UI issues raised by experts | 2.0 |
| Weekly team calls with Nikil and Prof. Preum: review annotation quality, plan r/Methadone peer annotation workflow, discuss next batch assignments for clinicians | 1.5 |
| Research and plan abstractable tool architecture for domain generalization | 2.0 |
| **Week Total** | **11.0** |

---

## Week 7: Sep 12--18 | Admin Filters + r/Methadone Expert Setup

| Task | Est. Hours |
|---|---|
| Add annotator filter dropdown to expert review admin dashboard so Nikil can view per-clinician progress without checking the DB directly | 1.5 |
| Add split filter (dev/test/train) and yellow in-progress badge to distinguish partially annotated posts from unannotated and completed ones | 1.5 |
| Debug and remove broken Filter button that was resetting selections; verify auto-filter behavior across all admin views | 1.0 |
| Load r/Methadone dataset into expert review app: parse CSV, map to existing schema, add subreddit column and filter toggle for mixed-dataset views | 2.0 |
| Profile and batch dashboard DB queries to fix slow page load (was ~8s, reduced to <1s by collapsing N+1 queries) | 2.0 |
| Add full annotation detail visibility (span type, text, FA/PH verdicts) on admin review pages per Nikil's request to avoid manual DB checks | 1.0 |
| Team call with Nikil: walk through r/Methadone expert workflow, assign initial posts to Dr. Archibald and Dr. Hybki, review annotation quality from r/Suboxone experts | 1.5 |
| **Week Total** | **10.5** |

---

## Week 8: Sep 19--25 | Abstractable Multi-Tenant Annotation Platform

| Task | Est. Hours |
|---|---|
| Complete tool revamp - Rewrite annotation tool as multi-tenant platform (registration, CSV upload, project creation) | 4.0 |
| Build project creation wizard with auto column detection | 2.0 |
| Implement two annotation GUIs with toggle (Peer Advice: spans + codes; Expert Advice: Likert) | 2.5 |
| Add join links for easy annotator onboarding | 0.5 |
| Deploy abstractable tool on Render and test end-to-end | 1.0 |
| **Week Total** | **10.0** |

---

## Week 9: Sep 26 -- Oct 2 | Export System Overhaul + Render Deployment Fixes

| Task | Est. Hours |
|---|---|
| Design and build multi-sheet Excel export: Sheet A (single-annotator comments), Sheet B (multi-annotator IAA-ready comments), plus comment-level rollup sheets combining claim/hedge spans via \| delimiter -- iterated on schema with Nikil across multiple rounds | 2.0 |
| Batch all DB queries in suboxone export to fix request timeouts on large datasets; refactor from per-post queries to bulk joins | 1.5 |
| Debug and fix Render deployment: correct app import path, wire up PostgreSQL addon, auto-generate SECRET_KEY on boot to prevent session resets | 1.5 |
| Add psycopg v3 driver across all 3 apps for SQLAlchemy 2.1 compatibility after Render upgraded their Python stack | 1.0 |
| Add peer advice GUI mode and project type selector to abstractable tool so new projects can choose between peer and expert annotation workflows at creation time | 1.5 |
| Late-night iteration sessions with Nikil: test export outputs against his experiment pipeline, fix column ordering, verify comment_id linkage matches original spreadsheet for reproducibility | 2.0 |
| **Week Total** | **9.5** |

---

## Week 10: Oct 3--9 | Dataset Sourcing (OVIS + Dartmouth) + Abstractable Tool Users

| Task | Est. Hours |
|---|---|
| Source and prepare OVIS / college admissions dataset: scrape Reddit threads (r/f1visa, r/dartmouth), filter to top-level comments, combine datasets | 4.0 |
| Upload OVIS dataset to abstractable tool; seed admin and annotator users (Anusha) | 1.5 |
| Add PostgreSQL schema isolation for shared database support | 2.0 |
| Run date-range analytics on all datasets (earliest/latest post dates per dataset) | 1.0 |
| Discuss domain expansion strategy with Nikil (peer advice generalizability beyond healthcare) | 1.0 |
| Debug login issues on abstractable tool (admin/anu credentials not persisting without paid DB) | 1.0 |
| **Week Total** | **10.5** |

---

## Week 11: Oct 10--16 | Export Standardization + Self-Hosting Features

| Task | Est. Hours |
|---|---|
| Standardize export format across all 4 apps (methadone, suboxone, annotation_generator, annotation_tool) to consistent 4-sheet XLSX: posts/comments, spans with comment_id, comment-level codes, and summary -- required adapting each app's different DB schema to a unified output | 2.5 |
| Add dataset source (r/suboxone vs r/methadone), comment_id, and raw comment body columns to expert annotations export so Nikil can join expert spans back to peer annotations without manual ID mapping | 1.0 |
| Fix critical data-loss bug: CSV data uploaded to projects was stored only in memory and lost on every Render redeploy -- added PostgreSQL persistence layer with serialization/deserialization | 2.0 |
| Build /setup page with step-by-step PostgreSQL configuration guide and SQLite warning banner for self-hosted deployments; redirect project owners to /setup when no database is configured | 1.5 |
| Add delete-project button with confirmation flow on My Projects page; write and test DB migration to add csv_data column on existing project tables without data loss | 1.5 |
| Team call with Nikil: verify exported XLSX files load correctly into his Python experiment pipeline, cross-check comment_id linkage and split labels against ground-truth spreadsheet | 1.5 |
| **Week Total** | **10.0** |

---

## Week 12: Oct 17--23 | r/LawSchoolAdmissions Dataset + Expert Coordination + Analytics

| Task | Est. Hours |
|---|---|
| Source and prepare r/lawschooladmissions dataset (~75 comments, 10 posts): research Character & Fitness topics on Reddit, scrape threads, clean data, apply L1 taxonomy (CLAIM, HEDGE, EXPER, SUPPORT, ADVICE) | 4.0 |
| Deploy dedicated r/lawschooladmissions expert review tool on Render (free tier): configure app, load dataset, set up expert login for the Law School Admissions Ambassador (Cole) | 1.0 |
| Export and deliver r/lawschooladmissions expert annotations CSV after Cole completed initial batch; add comment_id column to export | 0.5 |
| Write and run date-range analytics script across all datasets (r/suboxone, r/methadone, OVIS/dartmouth, r/lawschooladmissions) to report earliest and latest post dates for the paper's dataset description section | 1.5 |
| Audit Render infrastructure costs ($30/month across 3 paid DBs); review usage with Prof. Preum and Nikil, identify databases eligible for wind-down | 1.0 |
| Shared Suboxone metadata access with Nikil; verified data integrity across exports for experiment reproducibility | 1.0 |
| **Week Total** | **9.0** |

---

## Week 13: Oct 24--30 | Admin Settings + Rich-Text Editor + Demo Videos

| Task | Est. Hours |
|---|---|
| Build admin project settings editor so project owners can update project name, annotation instructions, and link template from the UI without requiring code changes | 2.0 |
| Replace instructions textarea with rich-text editor (bold, italic, lists) | 2.0 |
| Fix line-break rendering in project instructions display | 0.5 |
| Add comment_id field to non-peer project CSV export | 1.0 |
| Record demo walkthrough videos of the annotation tool (peer advice + expert advice setup) | 2.5 |
| Export and back up all annotation data from Render databases | 1.0 |
| Prepare paper support materials: capture tool screenshots, generate export samples, compile dataset statistics for Nikil's draft | 1.0 |
| **Week Total** | **10.0** |

---

## Week 14: Oct 31 -- Nov 6 | LLM Failure Modes Analysis Tool + Paper Support

| Task | Est. Hours |
|---|---|
| Build top-50 review app: Flask dashboard to browse top-50 Reddit posts per taxonomy class (by upvotes), with search, sort, and class filtering | 3.0 |
| Write LLM pipeline script (run_llm.py): send each post + comments to Claude Opus and GPT 5.5 via OpenRouter API, extract advice units, divergences, and clinically relevant notes as structured JSON | 3.0 |
| Design prompt engineering for qualitative analysis: advice extraction, agreement labeling (high/mixed/low), misinformation flagging, and data quality assessment | 1.5 |
| Build post detail view: side-by-side comparison of Claude Opus vs GPT 5.5 outputs with prev/next navigation across class-sorted posts | 1.5 |
| Deploy top-50 review app on Railway for team to browse and review LLM outputs | 1.0 |
| Database cost optimization and wind-down planning for unused Render services for Original Project | 1.0 |
| **Week Total** | **11.0** |

---

## Week 15: Dec 10--11 | Infrastructure Migration + Codebase Cleanup

| Task | Est. Hours |
|---|---|
| Migrate all PostgreSQL data from paid Render DB to free Neon serverless PostgreSQL (13 tables, zero data loss verified) | 2.0 |
| Delete paid Render PostgreSQL instances and downgrade web services to free tier -- total hosting cost now $0/month | 1.0 |
| Flatten repo directory structure: collapse `annotation/annotation_generator/app_template/` into `annotation_tool/` | 1.5 |
| Remove ~5,000 lines of duplicate/unused code and redundant dataset copies | 1.0 |
| Add database setup wizard to project creation flow (hosted/own/local options with platform-specific guides) | 2.0 |
| Fix export: peer stays XLSX (4 sheets, renamed "expert" column to "annotator"); expert export now includes unannotated comments with post_title/post_body | 1.5 |
| Remove Filter dropdown from annotator peer view; add admin redirect to read-only review | 0.5 |
| Update Render deployment configs (root directories, render.yaml) for new folder structure | 0.5 |
| **Week Total** | **10.0** |

---

## Summary

| Week | Dates | Focus | Hours |
|---|---|---|---|
| 1 | Aug 1--7 | Expert Review App v1 + Clinician Onboarding | 11.5 |
| 2 | Aug 8--14 | Annotation UX Overhaul + Methadone App + Speech-to-Text | 14.5 |
| 3 | Aug 15--21 | HEDGED Spans + UI Polish + Clinician Coordination | 9.0 |
| 4 | Aug 22--28 | r/Suboxone Peer Tool + Pre-Annotation Seeding | 8.5 |
| 5 | Aug 29--Sep 4 | Speech-to-Text Bug Fix + Train Data Fix + Filters | 10.0 |
| 6 | Sep 5--11 | Database Infrastructure + Clinician Support | 11.0 |
| 7 | Sep 12--18 | Admin Filters + r/Methadone Expert Setup | 10.5 |
| 8 | Sep 19--25 | Abstractable Multi-Tenant Annotation Platform | 10.0 |
| 9 | Sep 26--Oct 2 | Export System Overhaul + Render Deployment Fixes | 9.5 |
| 10 | Oct 3--9 | Dataset Sourcing (OVIS + Dartmouth) | 10.5 |
| 11 | Oct 10--16 | Export Standardization + Self-Hosting | 10.0 |
| 12 | Oct 17--23 | r/LawSchoolAdmissions Dataset + Expert Coordination | 9.0 |
| 13 | Oct 24--30 | Admin Settings + Rich-Text Editor + Demos | 10.0 |
| 14 | Oct 31--Nov 6 | LLM Failure Modes Analysis Tool | 11.0 |
| 15 | Dec 10--11 | Infrastructure Migration + Codebase Cleanup | 10.0 |
| | | **Total** | **155.0** |

---

## Cumulative Deliverables

| Deliverable | Status |
|---|---|
| Expert Review App (r/Suboxone) | Deployed, active use by 4+ clinicians |
| Expert Review App (r/Methadone) | Deployed, active use |
| Expert Review App (r/LawSchool) | Deployed, 1 expert annotating |
| Peer Advice Tool (r/Suboxone) | Deployed, 134 posts / 1,446 comments |
| Peer Advice Tool (r/Methadone) | Deployed, active use |
| Abstractable Annotation Tool | Deployed, multi-tenant, CSV-configurable |
| OVIS / College Admissions Dataset | Sourced, scraped, filtered, uploaded |
| r/LawSchoolAdmissions Dataset | Sourced and prepared (~75 comments) |
| Multi-sheet Excel Export System | Standardized across all 4 apps |
| Infrastructure | Render free-tier web services + Neon free-tier PostgreSQL ($0/mo) |
| LLM Failure Modes Review App (top-50) | Deployed on Railway, Claude Opus + GPT 5.5 comparison |
| Demo Videos | Recorded for paper submission |
