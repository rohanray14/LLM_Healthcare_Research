import os, io, csv, json, re
from pathlib import Path
from functools import wraps
from flask import Flask, render_template, request, jsonify, session, redirect, url_for, Response, g, abort
from models import db, User, Project, ProjectMember, Assignment, TextAnnotation, CommentCode
from load_data import load_project, clear_cache, MODEL_NAME

BASE = Path(__file__).resolve().parent
DATA_DIR = BASE / "data"

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "annotation-tool-dev-key")
app.config["SQLALCHEMY_DATABASE_URI"] = os.environ.get(
    "DATABASE_URL", "sqlite:///annotations.db"
).replace("postgres://", "postgresql://", 1)
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config["MAX_CONTENT_LENGTH"] = 100 * 1024 * 1024

DB_SCHEMA = os.environ.get("DB_SCHEMA", "")
PEER_SCHEMA = os.environ.get("DB_SCHEMA_PEER", "peer")
EXPERT_SCHEMA = os.environ.get("DB_SCHEMA_EXPERT", "expert")

if DB_SCHEMA and "postgresql" in app.config["SQLALCHEMY_DATABASE_URI"]:
    app.config["SQLALCHEMY_ENGINE_OPTIONS"] = {
        "connect_args": {"options": f"-csearch_path={DB_SCHEMA}"}
    }

db.init_app(app)

USING_SQLITE = "sqlite" in app.config["SQLALCHEMY_DATABASE_URI"]

# ── Dynamic schema routing (peer vs expert) ──────────
# Cache project_type lookups: slug → "peer" or "expert"
_project_type_cache = {}


def _get_project_type(slug):
    """Look up project type with caching."""
    if slug not in _project_type_cache:
        project = Project.query.filter_by(slug=slug).first()
        if project:
            config = json.loads(project.config_json or "{}")
            _project_type_cache[slug] = config.get("project_type", "peer")
        else:
            return None
    return _project_type_cache[slug]


@app.before_request
def set_schema_for_request():
    """Set search_path based on project type: peer or expert data schema."""
    if USING_SQLITE or not DB_SCHEMA:
        return
    # Extract slug from /p/<slug>/... URLs
    path = request.path
    if path.startswith("/p/"):
        parts = path.split("/")
        if len(parts) >= 3:
            slug = parts[2]
            ptype = _get_project_type(slug)
            if ptype == "expert":
                data_schema = EXPERT_SCHEMA
            else:
                data_schema = PEER_SCHEMA
            db.session.execute(db.text(f"SET search_path TO {data_schema}, {DB_SCHEMA}"))
            return
    # Non-project routes: shared schema only
    db.session.execute(db.text(f"SET search_path TO {DB_SCHEMA}"))


# ── Setup page ────────────────────────────────────────

@app.route("/setup")
def setup_page():
    tables_ok = False
    try:
        from sqlalchemy import inspect as sa_inspect
        inspector = sa_inspect(db.engine)
        schema = DB_SCHEMA or None
        tables = inspector.get_table_names(schema=schema)
        tables_ok = "user" in tables and "project" in tables
    except Exception:
        pass
    db_type = "SQLite" if USING_SQLITE else "PostgreSQL"
    return render_template("setup.html", using_sqlite=USING_SQLITE, db_type=db_type,
                           tables_ok=tables_ok, db_schema=DB_SCHEMA)


@app.before_request
def require_database():
    if not USING_SQLITE:
        return
    ALLOWED = ("setup_page", "static", "login", "register", "logout",
               "home", "new_project", "new_project_preview", "new_project_create")
    if request.endpoint in ALLOWED:
        return
    user = get_user()
    if user and user.owned_projects:
        return redirect(url_for("setup_page"))


# ── Peer advice comment-level codes ──────────────────
PEER_CODES = {
    "CLAIM": {
        "label": "Confident Claim",
        "description": "Any assertion presented with confidence — a claim. Auto-added when you highlight a span.",
        "color": "#fee2e2", "border_color": "#ef4444",
        "is_span_code": True,
    },
    "EXPER": {
        "label": "Personal Experience",
        "description": "Explicitly framed as what happened to the poster personally.",
        "color": "#dbeafe", "border_color": "#3b82f6",
        "is_span_code": False,
    },
    "HEDGED": {
        "label": "Hedged Claim",
        "description": "Uncertainty explicitly signaled. The claim is softened or qualified.",
        "color": "#fef9c3", "border_color": "#eab308",
        "is_span_code": True,
    },
    "SUPPORT": {
        "label": "Emotional Support",
        "description": "No clinical claim. Validates, encourages, or empathizes.",
        "color": "#dcfce7", "border_color": "#22c55e",
        "is_span_code": False,
    },
    "REF": {
        "label": "Referral",
        "description": "Directs the poster to a provider, clinic, or authoritative resource.",
        "color": "#e0e7ff", "border_color": "#6366f1",
        "is_span_code": False,
    },
    "META-R": {
        "label": "Reaction / Advocacy",
        "description": "Emotional reaction, shared distress, or advocacy. No clinical advice.",
        "color": "#f3e8ff", "border_color": "#a855f7",
        "is_span_code": False,
    },
    "EXCLUDE": {
        "label": "Exclude",
        "description": "Comment content is irrelevant and should be excluded from analysis.",
        "color": "#f1f5f9", "border_color": "#64748b",
        "is_span_code": False,
        "needs_reason": True,
    },
}


# ── Helpers ────────────────────────────────────────────

def get_user():
    uid = session.get("user_id")
    if not uid:
        return None
    return User.query.get(uid)


def login_required(f):
    @wraps(f)
    def wrapped(*args, **kwargs):
        if not get_user():
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return wrapped


def get_project_and_role(slug):
    project = Project.query.filter_by(slug=slug).first()
    if not project:
        abort(404)
    user = get_user()
    if not user:
        abort(401)
    if project.owner_id == user.id:
        return project, "admin"
    member = ProjectMember.query.filter_by(project_id=project.id, user_id=user.id).first()
    if not member:
        abort(403)
    return project, member.role


def get_project_config(project):
    return json.loads(project.config_json) if project.config_json else {}


def get_project_data(project):
    config = get_project_config(project)
    return load_project(project.slug, config)


def is_peer_project(config):
    return config.get("project_type") == "peer"


def make_slug(name):
    slug = re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-')
    if not slug:
        slug = "project"
    base = slug
    counter = 1
    while Project.query.filter_by(slug=slug).first():
        slug = f"{base}-{counter}"
        counter += 1
    return slug


@app.context_processor
def inject_globals():
    return {"current_user": get_user(), "using_sqlite": USING_SQLITE}


# ── Auth ──────────────────────────────────────────────

@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "").strip()
        if not username or not password:
            return render_template("login.html", error="Username and password required")
        user = User.query.filter_by(username=username).first()
        if not user or not user.check_password(password):
            return render_template("login.html", error="Invalid username or password")
        session["user_id"] = user.id
        session["username"] = user.username
        next_url = request.args.get("next") or url_for("home")
        return redirect(next_url)
    return render_template("login.html")


@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "").strip()
        confirm = request.form.get("confirm_password", "").strip()
        if not username or not password:
            return render_template("register.html", error="Username and password are required")
        if len(username) < 3:
            return render_template("register.html", error="Username must be at least 3 characters")
        if len(password) < 6:
            return render_template("register.html", error="Password must be at least 6 characters")
        if password != confirm:
            return render_template("register.html", error="Passwords do not match")
        if User.query.filter_by(username=username).first():
            return render_template("register.html", error="Username already taken")
        user = User(username=username)
        user.set_password(password)
        db.session.add(user)
        db.session.commit()
        session["user_id"] = user.id
        session["username"] = user.username
        return redirect(url_for("home"))
    return render_template("register.html")


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


# ── Home / Projects ──────────────────────────────────

@app.route("/")
def home():
    user = get_user()
    if not user:
        return render_template("landing.html", using_sqlite=USING_SQLITE)
    owned = Project.query.filter_by(owner_id=user.id).order_by(Project.created_at.desc()).all()
    memberships = ProjectMember.query.filter_by(user_id=user.id).all()
    member_projects = [Project.query.get(m.project_id) for m in memberships if m.project_id not in {p.id for p in owned}]
    return render_template("home.html", owned_projects=owned, member_projects=member_projects,
                           get_project_config=get_project_config)


# ── Create Project ───────────────────────────────────

@app.route("/new", methods=["GET"])
@login_required
def new_project():
    return render_template("new_project.html")


@app.route("/new/test_db", methods=["POST"])
@login_required
def new_project_test_db():
    data = request.json or {}
    db_url = (data.get("database_url") or "").strip()
    if not db_url:
        return jsonify({"ok": False, "error": "No connection string provided"}), 400
    if not db_url.startswith(("postgresql://", "postgres://")):
        return jsonify({"ok": False, "error": "Must start with postgresql:// or postgres://"}), 400
    try:
        import psycopg2
        conn = psycopg2.connect(db_url, connect_timeout=10)
        cur = conn.cursor()
        cur.execute("SELECT version()")
        version = cur.fetchone()[0]
        cur.close()
        conn.close()
        short_ver = version.split(",")[0] if "," in version else version[:60]
        return jsonify({"ok": True, "info": short_ver})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:200]}), 400


@app.route("/new/preview", methods=["POST"])
@login_required
def new_project_preview():
    f = request.files.get("datafile")
    if not f or not f.filename:
        return jsonify({"error": "No file uploaded"}), 400

    ext = f.filename.rsplit(".", 1)[-1].lower()
    if ext == "csv":
        content = f.read().decode("utf-8", errors="replace")
        reader = csv.DictReader(io.StringIO(content))
        headers = reader.fieldnames or []
        sample = []
        for i, row in enumerate(reader):
            if i >= 3:
                break
            sample.append(row)
    elif ext in ("xlsx", "xls"):
        try:
            import openpyxl
        except ImportError:
            return jsonify({"error": "Excel support requires openpyxl (pip install openpyxl)"}), 400
        wb = openpyxl.load_workbook(io.BytesIO(f.read()), read_only=True)
        ws = wb.active
        rows = list(ws.iter_rows(values_only=True))
        wb.close()
        if not rows:
            return jsonify({"error": "Empty file"}), 400
        headers = [str(h or "").strip() for h in rows[0]]
        sample = [{h: str(v or "") for h, v in zip(headers, row)} for row in rows[1:4]]
    else:
        return jsonify({"error": f"Unsupported file type: .{ext}"}), 400

    auto = {}
    for h in headers:
        hl = h.lower().replace(" ", "_")
        if "post_id" in hl or hl == "id":
            auto.setdefault("post_id", h)
        elif "post_title" in hl or hl == "title":
            auto.setdefault("post_title", h)
        elif "post_body" in hl or hl in ("body", "selftext"):
            auto.setdefault("post_body", h)
        elif "comment_id" in hl:
            auto.setdefault("comment_id", h)
        elif "comment_body" in hl or hl in ("comment", "comment_text"):
            auto.setdefault("comment_body", h)
        elif any(k in hl for k in ("theme", "topic", "label", "tag")):
            auto.setdefault("themes", h)

    return jsonify({"headers": headers, "sample": sample, "auto_map": auto})


@app.route("/new/create", methods=["POST"])
@login_required
def new_project_create():
    user = get_user()
    f = request.files.get("datafile")
    if not f or not f.filename:
        return jsonify({"error": "No file uploaded"}), 400

    col_post_id = request.form.get("col_post_id", "").strip()
    col_comment_body = request.form.get("col_comment_body", "").strip()
    if not col_post_id or not col_comment_body:
        return jsonify({"error": "Post ID and Comment Body are required"}), 400

    project_name = request.form.get("app_name", "My Project").strip()
    if not project_name:
        return jsonify({"error": "Project name is required"}), 400

    project_type = request.form.get("project_type", "peer").strip()
    if project_type not in ("peer", "expert"):
        project_type = "peer"

    ext = f.filename.rsplit(".", 1)[-1].lower()
    if ext == "csv":
        csv_content = f.read().decode("utf-8", errors="replace")
    elif ext in ("xlsx", "xls"):
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(f.read()), read_only=True)
        ws = wb.active
        rows = list(ws.iter_rows(values_only=True))
        wb.close()
        headers = [str(h or "").strip() for h in rows[0]]
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=headers)
        writer.writeheader()
        for row in rows[1:]:
            writer.writerow({h: str(v or "") for h, v in zip(headers, row)})
        csv_content = output.getvalue()
    else:
        return jsonify({"error": f"Unsupported: .{ext}"}), 400

    slug = make_slug(project_name)

    db_option = request.form.get("db_option", "hosted").strip()
    database_url = request.form.get("database_url", "").strip() if db_option == "own" else ""

    config = {
        "app_name": project_name,
        "project_type": project_type,
        "db_option": db_option,
        "link_template": request.form.get("link_template", "").strip(),
        "instructions": request.form.get("instructions", "").strip(),
        "data_file": "data.csv",
        "columns": {
            "post_id": col_post_id,
            "post_title": request.form.get("col_post_title", "").strip(),
            "post_body": request.form.get("col_post_body", "").strip(),
            "comment_id": request.form.get("col_comment_id", "").strip(),
            "comment_body": col_comment_body,
            "themes": request.form.get("col_themes", "").strip(),
        },
    }
    if database_url:
        config["database_url"] = database_url

    project_dir = DATA_DIR / slug
    project_dir.mkdir(parents=True, exist_ok=True)
    (project_dir / "data.csv").write_text(csv_content, encoding="utf-8")

    project = Project(slug=slug, name=project_name, config_json=json.dumps(config), csv_data=csv_content, owner_id=user.id)
    db.session.add(project)
    db.session.commit()

    db.session.add(ProjectMember(project_id=project.id, user_id=user.id, role="admin"))
    db.session.commit()

    return jsonify({"ok": True, "slug": slug})


# ── Project Dashboard ────────────────────────────────

@app.route("/p/<slug>/")
@login_required
def project_dashboard(slug):
    project, role = get_project_and_role(slug)
    config = get_project_config(project)
    post_ids, posts, comments = get_project_data(project)
    user = get_user()
    is_admin = (role == "admin")
    peer = is_peer_project(config)

    search = request.args.get("search", "").strip()
    annotator_filter = request.args.get("annotator", "").strip()
    model_name = MODEL_NAME

    if not is_admin:
        assigned_ids = {a.post_id for a in Assignment.query.filter_by(project_id=project.id, user_id=user.id).all()}
        if not assigned_ids:
            return render_template("dashboard.html", posts=[], search=search, project=project,
                                   config=config, is_admin=False, annotator_filter="",
                                   all_annotator_names=[], total_comments=0, total_annotated=0)

    # For peer projects, count comments with any code or span as "annotated"
    if peer:
        if is_admin:
            # Comments with spans
            span_counts = dict(
                db.session.query(TextAnnotation.post_id, db.func.count(db.func.distinct(TextAnnotation.item_index)))
                .filter_by(project_id=project.id, model_name=model_name).group_by(TextAnnotation.post_id).all()
            )
            # Comments with codes
            code_counts = dict(
                db.session.query(CommentCode.post_id, db.func.count(db.func.distinct(CommentCode.comment_index)))
                .filter_by(project_id=project.id).group_by(CommentCode.post_id).all()
            )
            # Merge: max of spans or codes per post
            annot_counts = {}
            for pid in set(list(span_counts.keys()) + list(code_counts.keys())):
                annot_counts[pid] = max(span_counts.get(pid, 0), code_counts.get(pid, 0))
        else:
            span_counts = dict(
                db.session.query(TextAnnotation.post_id, db.func.count(db.func.distinct(TextAnnotation.item_index)))
                .filter_by(user_id=user.id, project_id=project.id, model_name=model_name).group_by(TextAnnotation.post_id).all()
            )
            code_counts = dict(
                db.session.query(CommentCode.post_id, db.func.count(db.func.distinct(CommentCode.comment_index)))
                .filter_by(user_id=user.id, project_id=project.id).group_by(CommentCode.post_id).all()
            )
            annot_counts = {}
            for pid in set(list(span_counts.keys()) + list(code_counts.keys())):
                annot_counts[pid] = max(span_counts.get(pid, 0), code_counts.get(pid, 0))
    else:
        if is_admin:
            annot_counts = dict(
                db.session.query(TextAnnotation.post_id, db.func.count(db.func.distinct(TextAnnotation.item_index)))
                .filter_by(project_id=project.id, model_name=model_name).group_by(TextAnnotation.post_id).all()
            )
        else:
            annot_counts = dict(
                db.session.query(TextAnnotation.post_id, db.func.count(db.func.distinct(TextAnnotation.item_index)))
                .filter_by(user_id=user.id, project_id=project.id, model_name=model_name).group_by(TextAnnotation.post_id).all()
            )

    if is_admin:
        assigned_rows = db.session.query(Assignment.post_id, User.username) \
            .join(User, User.id == Assignment.user_id) \
            .filter(Assignment.project_id == project.id).all()
        assigned_map = {}
        for pid_r, uname in assigned_rows:
            assigned_map.setdefault(pid_r, set()).add(uname)
        coded_rows = db.session.query(TextAnnotation.post_id, User.username) \
            .join(User, User.id == TextAnnotation.user_id) \
            .filter(TextAnnotation.project_id == project.id, TextAnnotation.model_name == model_name).distinct().all()
        coded_map = {}
        for pid_r, uname in coded_rows:
            coded_map.setdefault(pid_r, set()).add(uname)

    posts_list = []
    for pid in post_ids:
        if not is_admin and pid not in assigned_ids:
            continue
        key = (pid, model_name)
        post = posts.get(key)
        if not post:
            continue
        if search and search.lower() not in (post["title"] or "").lower() and search.lower() not in pid.lower():
            continue
        annotated_comments = annot_counts.get(pid, 0)
        assigned_names = sorted(assigned_map.get(pid, set()) | coded_map.get(pid, set())) if is_admin else []
        posts_list.append({
            "post_id": pid, "title": post["title"], "class_label": post["class_label"],
            "num_comments": len(post["advice"]), "annotated_comments": annotated_comments,
            "assigned_names": assigned_names, "link": post["link"],
        })

    all_annotator_names = sorted({name for p in posts_list for name in p.get("assigned_names", [])}) if is_admin else []
    if is_admin and annotator_filter:
        posts_list = [p for p in posts_list if annotator_filter in p.get("assigned_names", [])]
    posts_list.sort(key=lambda p: -p["num_comments"])

    total_comments = sum(p["num_comments"] for p in posts_list)
    total_annotated = sum(p["annotated_comments"] for p in posts_list)

    return render_template("dashboard.html", posts=posts_list, search=search, project=project,
                           config=config, annotator_filter=annotator_filter,
                           all_annotator_names=all_annotator_names, is_admin=is_admin,
                           total_comments=total_comments, total_annotated=total_annotated)


# ── Review Page ──────────────────────────────────────

@app.route("/p/<slug>/review/<post_id>")
@login_required
def review(slug, post_id):
    project, role = get_project_and_role(slug)
    config = get_project_config(project)
    user = get_user()
    is_admin = (role == "admin")

    if is_admin:
        return redirect(url_for("admin_review", slug=slug, post_id=post_id))

    if not is_admin:
        assigned_ids = {a.post_id for a in Assignment.query.filter_by(project_id=project.id, user_id=user.id).all()}
        if post_id not in assigned_ids:
            return "Not assigned to this post", 403

    post_ids, posts, comments = get_project_data(project)
    model_name = MODEL_NAME
    post = posts.get((post_id, model_name))
    if not post:
        return "Post not found", 404
    comment_data = comments.get(post_id, {})

    if not is_admin:
        nav_ids = [pid for pid in post_ids if pid in assigned_ids]
    else:
        nav_ids = post_ids
    try:
        idx = nav_ids.index(post_id)
    except ValueError:
        idx = 0
    prev_id = nav_ids[idx - 1] if idx > 0 else None
    next_id = nav_ids[idx + 1] if idx < len(nav_ids) - 1 else None

    if is_peer_project(config):
        # Peer advice: CLAIM/HEDGE spans + comment-level codes
        existing_annotations = []
        for a in TextAnnotation.query.filter_by(user_id=user.id, project_id=project.id, post_id=post_id, model_name=model_name).all():
            existing_annotations.append({
                "id": a.id, "item_index": a.item_index,
                "start": a.start_offset, "end": a.end_offset, "text": a.highlighted_text,
                "span_type": a.span_type or "CLAIM",
            })

        # Load comment-level codes
        codes_by_comment = {}
        exclude_reasons = {}
        for cc in CommentCode.query.filter_by(user_id=user.id, project_id=project.id, post_id=post_id).all():
            codes_by_comment.setdefault(str(cc.comment_index), []).append(cc.code)
            if cc.code == "EXCLUDE" and cc.reason:
                exclude_reasons[str(cc.comment_index)] = cc.reason

        return render_template("review_peer.html", post=post, comment_data=comment_data,
                               project=project, config=config,
                               existing_annotations=existing_annotations,
                               codes_by_comment=codes_by_comment,
                               exclude_reasons=exclude_reasons,
                               comment_codes=PEER_CODES,
                               current_model=model_name, prev_id=prev_id, next_id=next_id)
    else:
        # Expert advice: Likert accuracy/harm
        existing_annotations = []
        for a in TextAnnotation.query.filter_by(user_id=user.id, project_id=project.id, post_id=post_id, model_name=model_name).all():
            existing_annotations.append({
                "id": a.id, "section": a.section, "item_index": a.item_index,
                "start": a.start_offset, "end": a.end_offset, "text": a.highlighted_text,
                "annotation": a.annotation_text, "verdict": a.verdict,
                "harm_verdict": a.harm_verdict or "", "factual_reasoning": a.factual_reasoning or "",
                "harm_reasoning": a.harm_reasoning or "", "is_gt_span": a.is_gt_span or False,
            })

        return render_template("review.html", post=post, comment_data=comment_data,
                               project=project, config=config,
                               existing_annotations=existing_annotations,
                               current_model=model_name, prev_id=prev_id, next_id=next_id)


# ── API ──────────────────────────────────────────────

@app.route("/p/<slug>/api/annotation/<post_id>/save", methods=["POST"])
@login_required
def save_annotation(slug, post_id):
    project, role = get_project_and_role(slug)
    user = get_user()
    data = request.json
    config = get_project_config(project)
    item_index = data.get("item_index", 0)
    start, end = data["start"], data["end"]
    model_name = data.get("model_name", MODEL_NAME)
    section = data.get("section", "advice")

    overlapping = TextAnnotation.query.filter_by(
        user_id=user.id, project_id=project.id, post_id=post_id, model_name=model_name,
        section=section, item_index=item_index,
    ).filter(TextAnnotation.start_offset < end, TextAnnotation.end_offset > start).all()
    removed_ids = [a.id for a in overlapping]
    for a in overlapping:
        db.session.delete(a)

    annot = TextAnnotation(
        user_id=user.id, project_id=project.id, post_id=post_id, model_name=model_name,
        section=section, item_index=item_index, start_offset=start, end_offset=end,
        highlighted_text=data["text"], annotation_text=data.get("annotation", ""),
        verdict=data.get("verdict"), harm_verdict=data.get("harm_verdict"),
        factual_reasoning=data.get("factual_reasoning", ""),
        harm_reasoning=data.get("harm_reasoning", ""),
        span_type=data.get("span_type", "CLAIM"),
        is_gt_span=data.get("is_gt_span", False),
    )
    db.session.add(annot)
    db.session.commit()
    return jsonify({"ok": True, "id": annot.id, "removed_ids": removed_ids, "span_type": annot.span_type})


@app.route("/p/<slug>/api/annotation/<int:annot_id>/delete", methods=["POST"])
@login_required
def delete_annotation(slug, annot_id):
    project, role = get_project_and_role(slug)
    user = get_user()
    annot = TextAnnotation.query.get(annot_id)
    if annot and annot.user_id == user.id and annot.project_id == project.id:
        db.session.delete(annot)
        db.session.commit()
    return jsonify({"ok": True})


@app.route("/p/<slug>/api/codes/<post_id>/save", methods=["POST"])
@login_required
def save_codes(slug, post_id):
    project, role = get_project_and_role(slug)
    user = get_user()
    data = request.json
    comment_index = data.get("comment_index")
    codes = data.get("codes", [])
    exclude_reason = data.get("exclude_reason", "")

    CommentCode.query.filter_by(
        user_id=user.id, project_id=project.id, post_id=post_id, comment_index=comment_index
    ).delete()

    for code in codes:
        if code in PEER_CODES:
            db.session.add(CommentCode(
                user_id=user.id, project_id=project.id, post_id=post_id,
                comment_index=comment_index, code=code,
                reason=exclude_reason if code == "EXCLUDE" else "",
            ))
    db.session.commit()
    return jsonify({"ok": True})


# ── Admin ────────────────────────────────────────────

@app.route("/p/<slug>/admin")
@login_required
def project_admin(slug):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return redirect(url_for("project_dashboard", slug=slug))
    config = get_project_config(project)
    post_ids, posts_data, comments = get_project_data(project)

    members = ProjectMember.query.filter_by(project_id=project.id).all()
    users_map = {m.user_id: User.query.get(m.user_id) for m in members}
    annotators = [{"user": users_map[m.user_id], "member": m} for m in members if m.role == "annotator"]

    assignments = {a["user"].id: [x.post_id for x in Assignment.query.filter_by(project_id=project.id, user_id=a["user"].id).all()] for a in annotators}

    taken_by = {}
    for a in annotators:
        for pid in assignments.get(a["user"].id, []):
            taken_by.setdefault(pid, []).append(a["user"].username)

    post_meta = {}
    for pid in post_ids:
        post = posts_data.get((pid, MODEL_NAME))
        if post:
            post_meta[pid] = {"themes": post["class_label"], "num_comments": len(post["advice"])}

    annotator_stats = {}
    for a in annotators:
        uid = a["user"].id
        total_comments = sum(len(posts_data.get((pid, MODEL_NAME), {}).get("advice", []))
                            for pid in assignments.get(uid, []))
        annotated_comments = db.session.query(
            TextAnnotation.post_id, TextAnnotation.item_index
        ).filter_by(user_id=uid, project_id=project.id).distinct().count()
        annotator_stats[uid] = {"total_comments": total_comments,
                                "annotations": TextAnnotation.query.filter_by(user_id=uid, project_id=project.id).count(),
                                "annotated_comments": annotated_comments}

    return render_template("admin.html", project=project, config=config, annotators=annotators,
                           assignments=assignments, taken_by=taken_by, post_meta=post_meta,
                           annotator_stats=annotator_stats, all_post_ids=post_ids)


@app.route("/p/<slug>/admin/review/<post_id>")
@login_required
def admin_review(slug, post_id):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return redirect(url_for("project_dashboard", slug=slug))
    config = get_project_config(project)
    post_ids, posts_data, comments_data = get_project_data(project)

    model_name = MODEL_NAME
    post = posts_data.get((post_id, model_name))
    if not post:
        return "Post not found", 404
    comment_data = comments_data.get(post_id, {})

    all_annotations = []
    annotations_by_expert = {}
    for a in TextAnnotation.query.filter_by(project_id=project.id, post_id=post_id, model_name=model_name).all():
        user_obj = User.query.get(a.user_id)
        annot = {
            "id": a.id, "expert_id": a.user_id,
            "expert_name": user_obj.username if user_obj else "unknown",
            "section": a.section, "item_index": a.item_index,
            "start": a.start_offset, "end": a.end_offset, "text": a.highlighted_text,
            "annotation": a.annotation_text, "verdict": a.verdict,
            "harm_verdict": a.harm_verdict or "", "factual_reasoning": a.factual_reasoning or "",
            "harm_reasoning": a.harm_reasoning or "",
            "span_type": a.span_type or "CLAIM",
        }
        all_annotations.append(annot)
        annotations_by_expert.setdefault(annot["expert_name"], []).append(annot)

    try:
        idx = post_ids.index(post_id)
    except ValueError:
        idx = 0
    prev_id = post_ids[idx - 1] if idx > 0 else None
    next_id = post_ids[idx + 1] if idx < len(post_ids) - 1 else None

    return render_template("admin_review.html", post=post, comment_data=comment_data, project=project,
                           config=config, all_annotations=all_annotations,
                           annotations_by_expert=annotations_by_expert,
                           expert_names=sorted(annotations_by_expert.keys()),
                           current_model=model_name, prev_id=prev_id, next_id=next_id)


@app.route("/p/<slug>/admin/export_csv")
@login_required
def admin_export_csv(slug):
    from collections import defaultdict

    project, role = get_project_and_role(slug)
    if role != "admin":
        return redirect(url_for("project_dashboard", slug=slug))
    config = get_project_config(project)
    post_ids, posts, comments = get_project_data(project)

    # Build comment lookup shared by both export types
    cid_map = {}
    post_title_map = {}
    post_body_map = {}
    comment_body_map = {}
    comment_counts = {}
    for pid in post_ids:
        key = (pid, MODEL_NAME)
        post = posts.get(key)
        if not post:
            continue
        post_title_map[pid] = post.get("title", "")
        post_body_map[pid] = post.get("summary", "")
        cid_map[pid] = {}
        comment_counts[pid] = len(post["advice"])
        for idx, item in enumerate(post["advice"]):
            cid_map[pid][idx] = item.get("comment_id", "")
            comment_body_map[(pid, idx)] = item.get("advice", "")

    # Cache user names
    user_name_cache = {}
    for u in User.query.all():
        user_name_cache[u.id] = u.username

    if is_peer_project(config):
        # Batch load all annotations and codes
        all_spans = TextAnnotation.query.filter_by(project_id=project.id).order_by(
            TextAnnotation.post_id, TextAnnotation.item_index, TextAnnotation.start_offset).all()
        all_codes = CommentCode.query.filter_by(project_id=project.id).order_by(
            CommentCode.post_id, CommentCode.comment_index).all()

        spans_by_comment = defaultdict(list)
        codes_by_comment = defaultdict(list)
        for s in all_spans:
            spans_by_comment[(s.post_id, s.item_index)].append(s)
        for c in all_codes:
            codes_by_comment[(c.post_id, c.comment_index)].append(c)

        # Find multi-annotator comments
        multi_annotator_comments = set()
        for pid in post_ids:
            for idx in range(comment_counts.get(pid, 0)):
                eids = set()
                for s in spans_by_comment.get((pid, idx), []):
                    eids.add(s.user_id)
                for c in codes_by_comment.get((pid, idx), []):
                    eids.add(c.user_id)
                if len(eids) > 1:
                    multi_annotator_comments.add((pid, idx))

        span_header = ["post_id", "post_title", "post_body", "comment_id", "comment_index", "comment_body", "set",
                       "annotator", "span_type", "highlighted_span", "start_offset", "end_offset",
                       "codes", "exclude_reason", "created_at"]
        comment_header = ["post_id", "post_title", "post_body", "comment_id", "comment_index", "comment_body", "set",
                          "annotator", "highlighted_claim_span", "highlighted_hedge_span", "codes", "exclude_reason"]

        # Build rows into 4 lists (span/comment x single/multi)
        span_rows = []
        span_multi_rows = []
        comment_rows = []
        comment_multi_rows = []

        for pid in post_ids:
            for idx in range(comment_counts.get(pid, 0)):
                c_id = cid_map.get(pid, {}).get(idx, "")
                c_body = comment_body_map.get((pid, idx), "")
                is_multi = (pid, idx) in multi_annotator_comments
                s_out = span_multi_rows if is_multi else span_rows
                c_out = comment_multi_rows if is_multi else comment_rows

                spans = spans_by_comment.get((pid, idx), [])
                codes_all = codes_by_comment.get((pid, idx), [])
                eids = set()
                for s in spans:
                    eids.add(s.user_id)
                for c in codes_all:
                    eids.add(c.user_id)

                base = [pid, post_title_map.get(pid, ""), post_body_map.get(pid, ""),
                        c_id, idx, c_body, ""]

                if not eids:
                    s_out.append(base + ["", "", "", "", "", "", "", ""])
                    c_out.append(base + ["", "", "", "", ""])
                else:
                    for eid in sorted(eids):
                        ename = user_name_cache.get(eid, "unknown")
                        e_spans = [s for s in spans if s.user_id == eid]
                        e_codes = [c for c in codes_all if c.user_id == eid]
                        code_str = ", ".join(c.code for c in e_codes)
                        exclude = next((c.reason for c in e_codes if c.code == "EXCLUDE" and c.reason), "")

                        if e_spans:
                            for s in e_spans:
                                s_out.append(base + [
                                    ename, s.span_type or "CLAIM", s.highlighted_text,
                                    s.start_offset, s.end_offset,
                                    code_str, exclude,
                                    s.created_at.isoformat() if s.created_at else ""])
                        else:
                            s_out.append(base + [ename, "", "", "", "", code_str, exclude, ""])

                        claim_spans = " | ".join(s.highlighted_text for s in e_spans if (s.span_type or "CLAIM") == "CLAIM")
                        hedge_spans = " | ".join(s.highlighted_text for s in e_spans if s.span_type == "HEDGED")
                        c_out.append(base + [ename, claim_spans, hedge_spans, code_str, exclude])

        # Write 4 CSV files into a ZIP
        import zipfile
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for name, header, rows in [
                ("annotations.csv", span_header, span_rows),
                ("multi_annotator_IAA.csv", span_header, span_multi_rows),
                ("annotations_comment_level.csv", comment_header, comment_rows),
                ("multi_annotator_IAA_comment_level.csv", comment_header, comment_multi_rows),
            ]:
                out = io.StringIO()
                w = csv.writer(out)
                w.writerow(header)
                w.writerows(rows)
                zf.writestr(name, out.getvalue())
        buf.seek(0)
        return Response(buf.getvalue(),
                        mimetype="application/zip",
                        headers={"Content-Disposition": f"attachment; filename={project.slug}_annotations.zip"})
    else:
        # Expert export — include all comments, even unannotated
        annots_by_comment = defaultdict(list)
        for a in TextAnnotation.query.filter_by(project_id=project.id).order_by(
                TextAnnotation.post_id, TextAnnotation.item_index, TextAnnotation.start_offset).all():
            annots_by_comment[(a.post_id, a.item_index)].append(a)

        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["annotation_id", "annotator", "post_id", "post_title", "post_body",
                         "comment_id", "comment_index", "comment_body",
                         "highlighted_span", "start_offset", "end_offset",
                         "factual_accuracy", "harm_potential",
                         "factual_reasoning", "harm_reasoning", "optional_comment", "created_at"])

        for pid in post_ids:
            for idx in range(comment_counts.get(pid, 0)):
                c_id = cid_map.get(pid, {}).get(idx, "")
                c_body = comment_body_map.get((pid, idx), "")
                p_title = post_title_map.get(pid, "")
                p_body = post_body_map.get(pid, "")
                annots = annots_by_comment.get((pid, idx), [])
                if annots:
                    for a in annots:
                        uname = user_name_cache.get(a.user_id, "unknown")
                        writer.writerow([a.id, uname, pid, p_title, p_body,
                                         c_id, idx, c_body,
                                         a.highlighted_text, a.start_offset, a.end_offset,
                                         a.verdict or "", a.harm_verdict or "", a.factual_reasoning or "",
                                         a.harm_reasoning or "", a.annotation_text or "",
                                         a.created_at.isoformat() if a.created_at else ""])
                else:
                    writer.writerow(["", "", pid, p_title, p_body,
                                     c_id, idx, c_body,
                                     "", "", "", "", "", "", "", "", ""])

        output.seek(0)
        return Response(output.getvalue(), mimetype="text/csv",
                        headers={"Content-Disposition": f"attachment; filename={project.slug}_annotations.csv"})


@app.route("/p/<slug>/delete", methods=["POST"])
@login_required
def delete_project(slug):
    project = Project.query.filter_by(slug=slug).first()
    if not project:
        return jsonify({"error": "Not found"}), 404
    user = get_user()
    if project.owner_id != user.id:
        return jsonify({"error": "Only the project owner can delete it"}), 403
    TextAnnotation.query.filter_by(project_id=project.id).delete()
    CommentCode.query.filter_by(project_id=project.id).delete()
    Assignment.query.filter_by(project_id=project.id).delete()
    ProjectMember.query.filter_by(project_id=project.id).delete()
    db.session.delete(project)
    db.session.commit()
    # Remove data directory if it exists
    data_dir = DATA_DIR / slug
    if data_dir.exists():
        import shutil
        shutil.rmtree(data_dir)
    clear_cache(slug)
    _project_type_cache.pop(slug, None)
    return jsonify({"ok": True})


@app.route("/p/<slug>/admin/add_annotator", methods=["POST"])
@login_required
def admin_add_annotator(slug):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return jsonify({"error": "Unauthorized"}), 403
    data = request.json
    username = data.get("username", "").strip()
    password = data.get("password", "").strip()
    if not username or not password:
        return jsonify({"error": "Username and password required"}), 400

    user = User.query.filter_by(username=username).first()
    if not user:
        user = User(username=username)
        user.set_password(password)
        db.session.add(user)
        db.session.flush()

    if ProjectMember.query.filter_by(project_id=project.id, user_id=user.id).first():
        return jsonify({"error": "User already in project"}), 400

    db.session.add(ProjectMember(project_id=project.id, user_id=user.id, role="annotator"))
    db.session.commit()
    return jsonify({"ok": True, "user_id": user.id, "username": user.username})


@app.route("/p/<slug>/admin/remove_annotator", methods=["POST"])
@login_required
def admin_remove_annotator(slug):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return jsonify({"error": "Unauthorized"}), 403
    user_id = request.json.get("user_id")
    if not user_id:
        return jsonify({"error": "user_id required"}), 400
    if user_id == project.owner_id:
        return jsonify({"error": "Cannot remove project owner"}), 400
    TextAnnotation.query.filter_by(project_id=project.id, user_id=user_id).delete()
    CommentCode.query.filter_by(project_id=project.id, user_id=user_id).delete()
    Assignment.query.filter_by(project_id=project.id, user_id=user_id).delete()
    ProjectMember.query.filter_by(project_id=project.id, user_id=user_id).delete()
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/p/<slug>/admin/assign", methods=["POST"])
@login_required
def admin_assign(slug):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return jsonify({"error": "Unauthorized"}), 403
    data = request.json
    user_id = data.get("user_id")
    Assignment.query.filter_by(project_id=project.id, user_id=user_id).delete()
    for pid in data.get("post_ids", []):
        if not Assignment.query.filter_by(project_id=project.id, user_id=user_id, post_id=pid).first():
            db.session.add(Assignment(project_id=project.id, user_id=user_id, post_id=pid))
    db.session.commit()
    return jsonify({"ok": True})


@app.route("/p/<slug>/admin/update_settings", methods=["POST"])
@login_required
def admin_update_settings(slug):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return jsonify({"error": "Unauthorized"}), 403
    data = request.json
    config = get_project_config(project)
    if "instructions" in data:
        config["instructions"] = data["instructions"].strip()
    if "link_template" in data:
        config["link_template"] = data["link_template"].strip()
    if "app_name" in data:
        new_name = data["app_name"].strip()
        if new_name:
            config["app_name"] = new_name
            project.name = new_name
    project.config_json = json.dumps(config)
    db.session.commit()
    clear_cache()
    return jsonify({"ok": True})


@app.route("/p/<slug>/admin/db")
@login_required
def admin_db(slug):
    project, role = get_project_and_role(slug)
    if role != "admin":
        return redirect(url_for("project_dashboard", slug=slug))
    config = get_project_config(project)
    from sqlalchemy import text, inspect
    inspector = inspect(db.engine)
    table_names = inspector.get_table_names()
    selected = request.args.get("table", "")
    rows, columns, row_count = [], [], 0
    if selected and selected in table_names:
        row_count = db.session.execute(text(f'SELECT count(*) FROM "{selected}"')).scalar()
        limit = int(request.args.get("limit", 100))
        offset = int(request.args.get("offset", 0))
        result = db.session.execute(text(f'SELECT * FROM "{selected}" ORDER BY 1 DESC LIMIT :lim OFFSET :off'),
                                    {"lim": limit, "off": offset})
        columns = list(result.keys())
        rows = [list(r) for r in result.fetchall()]
    table_counts = {t: db.session.execute(text(f'SELECT count(*) FROM "{t}"')).scalar() for t in table_names}
    return render_template("admin_db.html", project=project, config=config, tables=table_names,
                           table_counts=table_counts, selected=selected, columns=columns,
                           rows=rows, row_count=row_count,
                           limit=int(request.args.get("limit", 100)),
                           offset=int(request.args.get("offset", 0)))


# ── Join via invite link ─────────────────────────────

@app.route("/join/<slug>")
def join_project(slug):
    project = Project.query.filter_by(slug=slug).first()
    if not project:
        abort(404)
    user = get_user()
    if not user:
        return redirect(url_for("login", next=url_for("join_project", slug=slug)))
    if project.owner_id == user.id:
        return redirect(url_for("project_dashboard", slug=slug))
    existing = ProjectMember.query.filter_by(project_id=project.id, user_id=user.id).first()
    if not existing:
        db.session.add(ProjectMember(project_id=project.id, user_id=user.id, role="annotator"))
        db.session.commit()
    return redirect(url_for("project_dashboard", slug=slug))


# ── Startup ──────────────────────────────────────────

with app.app_context():
    if DB_SCHEMA and "postgresql" in app.config["SQLALCHEMY_DATABASE_URI"]:
        db.session.execute(db.text(f"CREATE SCHEMA IF NOT EXISTS {DB_SCHEMA}"))
        db.session.commit()
    db.create_all()
    # Add csv_data column if missing (db.create_all won't alter existing tables)
    from sqlalchemy import inspect as sa_inspect
    inspector = sa_inspect(db.engine)
    schema = DB_SCHEMA or None
    if "project" in inspector.get_table_names(schema=schema):
        cols = [c["name"] for c in inspector.get_columns("project", schema=schema)]
        if "csv_data" not in cols:
            table = f'"{DB_SCHEMA}".project' if DB_SCHEMA else "project"
            db.session.execute(db.text(f"ALTER TABLE {table} ADD COLUMN csv_data TEXT"))
            db.session.commit()
    # Seed default users if they don't exist
    for uname, pw in [("admin", "admin123"), ("anu", "anu123"), ("nikil", "nikil123")]:
        if not User.query.filter_by(username=uname).first():
            u = User(username=uname)
            u.set_password(pw)
            db.session.add(u)
    db.session.commit()

if __name__ == "__main__":
    app.run(debug=True, port=5001, use_reloader=False)
