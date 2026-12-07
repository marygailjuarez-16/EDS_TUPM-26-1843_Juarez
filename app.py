import csv
import json
import os
import random
import sqlite3
from datetime import datetime, timezone
from functools import wraps
from pathlib import Path

from flask import (
    Flask,
    flash,
    g,
    redirect,
    render_template_string,
    request,
    send_from_directory,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
DATA_DIR = BASE_DIR / "data"
OUTPUTS_DIR = BASE_DIR / "outputs"
STATIC_OUT_DIR = OUTPUTS_DIR / "static"
ANIM_OUT_DIR = OUTPUTS_DIR / "animations"
TABLES_OUT_DIR = OUTPUTS_DIR / "tables"

for folder in [
    INSTANCE_DIR,
    DATA_DIR,
    STATIC_OUT_DIR,
    ANIM_OUT_DIR,
    TABLES_OUT_DIR,
]:
    folder.mkdir(parents=True, exist_ok=True)

DB_PATH = INSTANCE_DIR / "aqu02_research.db"
RAW_CSV_PATH = DATA_DIR / "aquaculture_nitrogen_telemetry_raw.csv"
CLEAN_CSV_PATH = DATA_DIR / "aquaculture_nitrogen_telemetry_clean.csv"
SUMMARY_JSON_PATH = TABLES_OUT_DIR / "pipeline_results.json"
SUMMARY_CSV_PATH = TABLES_OUT_DIR / "statistical_summary.csv"

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("FLASK_SECRET_KEY") or os.urandom(24).hex()

TOPIC_ID = "AQU-02"
TOPIC_TITLE = "Nitrogen Cycle Stability in Aquaculture Systems"
STUDENT_NAME = "Mary Gail Juarez"
STUDENT_ID = "TUPM-26-1843"
REPO_NAME = "EDS_TUPM-26-1843_Juarez"


class PipelineError(Exception):
    """Custom exception for demonstrating structured pipeline error handling."""


def get_db() -> sqlite3.Connection:
    if "db" not in g:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        g.db = conn
    return g.db


@app.teardown_appcontext
def close_db(exception=None) -> None:
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db() -> None:
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                full_name TEXT NOT NULL,
                email TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def ensure_sample_dataset() -> None:
    if RAW_CSV_PATH.exists():
        return

    rng = random.Random(20261843)
    rows = []
    start_day = 1
    for day in range(start_day, 61):
        for reading in range(2):
            hour = 8 if reading == 0 else 20
            temp_c = round(27.5 + rng.uniform(-1.4, 1.8), 2)
            ph = round(7.4 + rng.uniform(-0.45, 0.45), 2)
            ammonia_nh3 = round(max(0.005, 0.035 + rng.uniform(-0.02, 0.045)), 4)
            nitrite_no2 = round(max(0.01, 0.09 + rng.uniform(-0.04, 0.11)), 4)
            nitrate_no3 = round(max(1.0, 14.5 + rng.uniform(-4.5, 6.0)), 2)

            # Inject a few realistic missing or out-of-range anomalies for cleaning stage
            if day in (12, 37) and reading == 1:
                ammonia_nh3 = ""
            if day == 24 and reading == 0:
                nitrite_no2 = 9.99

            rows.append(
                {
                    "day": day,
                    "hour": hour,
                    "temperature_c": temp_c,
                    "ph": ph,
                    "ammonia_nh3_mg_l": ammonia_nh3,
                    "nitrite_no2_mg_l": nitrite_no2,
                    "nitrate_no3_mg_l": nitrate_no3,
                }
            )

    with RAW_CSV_PATH.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "day",
                "hour",
                "temperature_c",
                "ph",
                "ammonia_nh3_mg_l",
                "nitrite_no2_mg_l",
                "nitrate_no3_mg_l",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)


def run_analysis_pipeline(simulate_error: bool = False) -> dict:
    if simulate_error:
        raise PipelineError(
            "Simulated AQU-02 validation fault: telemetry sensor stream check failed during test trigger."
        )

    ensure_sample_dataset()
    if not RAW_CSV_PATH.exists():
        raise PipelineError("Raw telemetry dataset is missing.")

    raw_rows = []
    with RAW_CSV_PATH.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for r in reader:
            raw_rows.append(r)

    if not raw_rows:
        raise PipelineError("Raw telemetry dataset contains no records.")

    cleaned_rows = []
    removed_or_fixed = 0

    nh3_vals = []
    no2_vals = []
    no3_vals = []

    for r in raw_rows:
        try:
            day = int(float(r["day"]))
            hour = int(float(r["hour"]))
            temp = float(r["temperature_c"])
            ph = float(r["ph"])
            nh3_raw = r["ammonia_nh3_mg_l"]
            no2_raw = r["nitrite_no2_mg_l"]
            no3_raw = r["nitrate_no3_mg_l"]

            nh3 = 0.035 if nh3_raw in ("", None) else float(nh3_raw)
            no2 = float(no2_raw)
            no3 = float(no3_raw)

            # Cap extreme sensor spikes for stability analysis
            if nh3 > 0.5 or no2 > 1.5 or no3 > 120.0:
                removed_or_fixed += 1
                nh3 = min(nh3, 0.12)
                no2 = min(no2, 0.25)
                no3 = min(no3, 35.0)
            elif nh3_raw in ("", None):
                removed_or_fixed += 1

            cleaned_record = {
                "day": day,
                "hour": hour,
                "temperature_c": round(temp, 2),
                "ph": round(ph, 2),
                "ammonia_nh3_mg_l": round(nh3, 4),
                "nitrite_no2_mg_l": round(no2, 4),
                "nitrate_no3_mg_l": round(no3, 2),
            }
            cleaned_rows.append(cleaned_record)
            nh3_vals.append(cleaned_record["ammonia_nh3_mg_l"])
            no2_vals.append(cleaned_record["nitrite_no2_mg_l"])
            no3_vals.append(cleaned_record["nitrate_no3_mg_l"])
        except (ValueError, TypeError, KeyError) as exc:
            removed_or_fixed += 1
            continue

    with CLEAN_CSV_PATH.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "day",
                "hour",
                "temperature_c",
                "ph",
                "ammonia_nh3_mg_l",
                "nitrite_no2_mg_l",
                "nitrate_no3_mg_l",
            ],
        )
        writer.writeheader()
        writer.writerows(cleaned_rows)

    def stats(values: list[float]) -> dict:
        if not values:
            return {"mean": 0.0, "min": 0.0, "max": 0.0}
        return {
            "mean": round(sum(values) / len(values), 4),
            "min": round(min(values), 4),
            "max": round(max(values), 4),
        }

    summary = {
        "topic_id": TOPIC_ID,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "raw_records": len(raw_rows),
        "clean_records": len(cleaned_rows),
        "anomalies_addressed": removed_or_fixed,
        "ammonia_nh3": stats(nh3_vals),
        "nitrite_no2": stats(no2_vals),
        "nitrate_no3": stats(no3_vals),
    }

    with SUMMARY_JSON_PATH.open("w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    with SUMMARY_CSV_PATH.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["metric", "mean", "min", "max"])
        writer.writerow(["ammonia_nh3_mg_l", summary["ammonia_nh3"]["mean"], summary["ammonia_nh3"]["min"], summary["ammonia_nh3"]["max"]])
        writer.writerow(["nitrite_no2_mg_l", summary["nitrite_no2"]["mean"], summary["nitrite_no2"]["min"], summary["nitrite_no2"]["max"]])
        writer.writerow(["nitrate_no3_mg_l", summary["nitrate_no3"]["mean"], summary["nitrate_no3"]["min"], summary["nitrate_no3"]["max"]])

    # Generate placeholder HTML animations if not yet present
    anim1_path = ANIM_OUT_DIR / "anim1_daily_nitrite_plotly.html"
    if not anim1_path.exists():
        anim1_path.write_text(
            "<html><body style='font-family:sans-serif;padding:16px;'>"
            "<h3>AQU-02: Daily Nitrite (NO2-) Trajectory</h3>"
            "<p>Interactive animation artifact placeholder. Replace with your exported Plotly HTML animation.</p>"
            "</body></html>",
            encoding="utf-8",
        )

    anim2_path = ANIM_OUT_DIR / "anim2_rolling_window_matplotlib.html"
    if not anim2_path.exists():
        anim2_path.write_text(
            "<html><body style='font-family:sans-serif;padding:16px;'>"
            "<h3>AQU-02: Rolling Window Nitrogen Stability</h3>"
            "<p>Interactive animation artifact placeholder. Replace with your exported Matplotlib HTML animation.</p>"
            "</body></html>",
            encoding="utf-8",
        )

    return summary


def load_summary() -> dict:
    if SUMMARY_JSON_PATH.exists():
        with SUMMARY_JSON_PATH.open("r", encoding="utf-8") as f:
            return json.load(f)
    return run_analysis_pipeline()


def login_required(view_func):
    @wraps(view_func)
    def wrapped_view(*args, **kwargs):
        if not session.get("user_id"):
            flash("Please sign in first to access that page.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped_view


@app.before_request
def load_current_user():
    init_db()
    user_id = session.get("user_id")
    g.user = None
    if user_id:
        row = get_db().execute(
            "SELECT id, full_name, email, created_at FROM users WHERE id = ?",
            (user_id,),
        ).fetchone()
        g.user = row


BASE_TEMPLATE = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ title }} | {{ topic_id }} - {{ student_id }}</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 0; background: #f4f7fa; color: #1e293b; }
    nav { background: #0f172a; color: #fff; padding: 12px 24px; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; }
    nav a { color: #e2e8f0; text-decoration: none; margin-right: 14px; font-weight: 500; }
    nav a:hover { color: #38bdf8; }
    .container { max-width: 1040px; margin: 24px auto; padding: 0 18px; }
    .card { background: #fff; border-radius: 8px; padding: 20px; margin-bottom: 18px; box-shadow: 0 1px 4px rgba(0,0,0,0.08); }
    .btn { display: inline-block; padding: 9px 15px; border-radius: 6px; border: none; background: #0284c7; color: #fff; text-decoration: none; cursor: pointer; font-size: 14px; }
    .btn:hover { background: #0369a1; }
    .btn-danger { background: #dc2626; }
    .btn-danger:hover { background: #b91c1c; }
    .btn-secondary { background: #475569; }
    .flash { padding: 10px 14px; border-radius: 6px; margin-bottom: 14px; }
    .flash.success { background: #dcfce7; color: #166534; }
    .flash.error, .flash.danger { background: #fee2e2; color: #991b1b; }
    .flash.warning { background: #fef3c7; color: #92400e; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 14px; }
    .metric { background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 8px; padding: 14px; }
    input { width: 100%; max-width: 420px; padding: 8px 10px; margin: 6px 0 14px; border: 1px solid #cbd5e1; border-radius: 6px; box-sizing: border-box; }
    table { width: 100%; border-collapse: collapse; margin-top: 10px; }
    th, td { border: 1px solid #e2e8f0; padding: 8px 10px; text-align: left; font-size: 14px; }
    th { background: #f1f5f9; }
  </style>
</head>
<body>
  <nav>
    <div>
      <strong>{{ topic_id }}</strong> · <a href="{{ url_for('home') }}">Home</a>
      <a href="{{ url_for('about') }}">Methodology</a>
      {% if g.user %}
        <a href="{{ url_for('dashboard') }}">Dashboard</a>
        <a href="{{ url_for('dataset') }}">Dataset & Cleaning</a>
      {% endif %}
    </div>
    <div>
      {% if g.user %}
        <span style="margin-right: 12px; color: #bae6fd;">{{ g.user['full_name'] }}</span>
        <a href="{{ url_for('logout') }}">Sign Out</a>
      {% else %}
        <a href="{{ url_for('login') }}">Sign In</a>
        <a href="{{ url_for('signup') }}">Sign Up</a>
      {% endif %}
    </div>
  </nav>
  <div class="container">
    {% with messages = get_flashed_messages(with_categories=true) %}
      {% if messages %}
        {% for category, message in messages %}
          <div class="flash {{ category }}">{{ message }}</div>
        {% endfor %}
      {% endif %}
    {% endwith %}
    {{ content|safe }}
  </div>
</body>
</html>
"""


def render_page(title: str, body_html: str) -> str:
    full_html = BASE_TEMPLATE.replace("{{ content|safe }}", body_html)
    return render_template_string(
        full_html,
        title=title,
        topic_id=TOPIC_ID,
        topic_title=TOPIC_TITLE,
        student_name=STUDENT_NAME,
        student_id=STUDENT_ID,
        repo_name=REPO_NAME,
    )


@app.route("/")
def home():
    body = """
    <div class="card">
      <h1>{{ topic_id }}: {{ topic_title }}</h1>
      <p><strong>Researcher:</strong> {{ student_name }} ({{ student_id }}) | <strong>Repository:</strong> {{ repo_name }}</p>
      <p>This Flask web application supports exploratory data analysis, automated data cleaning, statistical summarization, and interactive/static visualization inspection for aquaculture nitrogen cycle stability (NH<sub>3</sub>, NO<sub>2</sub><sup>-</sup>, and NO<sub>3</sub><sup>-</sup>).</p>
      <div style="margin-top: 16px;">
        {% if g.user %}
          <a class="btn" href="{{ url_for('dashboard') }}">Open Research Dashboard</a>
          <a class="btn btn-secondary" href="{{ url_for('dataset') }}">Inspect Dataset</a>
        {% else %}
          <a class="btn" href="{{ url_for('signup') }}">Create Researcher Account (Sign Up)</a>
          <a class="btn btn-secondary" href="{{ url_for('login') }}">Sign In</a>
        {% endif %}
      </div>
    </div>
    """
    return render_page("Home", body)


@app.route("/about")
def about():
    body = """
    <div class="card">
      <h2>Methodology & Architecture ({{ topic_id }})</h2>
      <p><strong>Author:</strong> {{ student_name }} ({{ student_id }})</p>
      <ol>
        <li><strong>Ingestion:</strong> Reads raw aquaculture water-quality telemetry (<code>data/aquaculture_nitrogen_telemetry_raw.csv</code>).</li>
        <li><strong>Cleaning & Validation:</strong> Handles missing values, type parsing, and extreme sensor spikes, exporting <code>data/aquaculture_nitrogen_telemetry_clean.csv</code>.</li>
        <li><strong>Statistical & Temporal Analysis:</strong> Computes summary statistics for Ammonia (NH<sub>3</sub>), Nitrite (NO<sub>2</sub><sup>-</sup>), and Nitrate (NO<sub>3</sub><sup>-</sup>) and updates <code>outputs/tables/</code>.</li>
        <li><strong>Visualization & Reporting:</strong> Exposes static figures, HTML animations, and error-handling verification for the IEEE research paper.</li>
      </ol>
    </div>
    """
    return render_page("Methodology", body)


@app.route("/signup", methods=["GET", "POST"])
def signup():
    if g.user:
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        full_name = (request.form.get("full_name") or "").strip()
        email = (request.form.get("email") or "").strip().lower()
        password = request.form.get("password") or ""

        if not full_name or not email or len(password) < 6:
            flash("Please provide your name, a valid email, and a password (at least 6 characters).", "error")
            return redirect(url_for("signup"))

        db = get_db()
        existing = db.execute("SELECT id FROM users WHERE email = ?", (email,)).fetchone()
        if existing:
            flash("An account with that email already exists. Please sign in instead.", "warning")
            return redirect(url_for("login"))

        db.execute(
            "INSERT INTO users (full_name, email, password_hash, created_at) VALUES (?, ?, ?, ?)",
            (
                full_name,
                email,
                generate_password_hash(password),
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        db.commit()
        flash("Account created successfully! Please sign in.", "success")
        return redirect(url_for("login"))

    body = """
    <div class="card">
      <h2>Sign Up</h2>
      <form method="post">
        <label>Full Name</label><br>
        <input type="text" name="full_name" required placeholder="e.g., Mary Gail Juarez"><br>
        <label>Email Address</label><br>
        <input type="email" name="email" required placeholder="name@example.com"><br>
        <label>Password (min. 6 characters)</label><br>
        <input type="password" name="password" required minlength="6"><br>
        <button class="btn" type="submit">Create Account</button>
      </form>
    </div>
    """
    return render_page("Sign Up", body)


@app.route("/login", methods=["GET", "POST"])
def login():
    if g.user:
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        email = (request.form.get("email") or "").strip().lower()
        password = request.form.get("password") or ""

        user = get_db().execute(
            "SELECT id, full_name, email, password_hash FROM users WHERE email = ?",
            (email,),
        ).fetchone()

        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password.", "error")
            return redirect(url_for("login"))

        session.clear()
        session["user_id"] = user["id"]
        flash(f"Welcome back, {user['full_name']}!", "success")
        next_url = request.args.get("next") or url_for("dashboard")
        return redirect(next_url)

    body = """
    <div class="card">
      <h2>Sign In</h2>
      <form method="post">
        <label>Email Address</label><br>
        <input type="email" name="email" required><br>
        <label>Password</label><br>
        <input type="password" name="password" required><br>
        <button class="btn" type="submit">Sign In</button>
      </form>
    </div>
    """
    return render_page("Sign In", body)


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("signed_out"))


@app.route("/signed-out")
def signed_out():
    body = """
    <div class="card">
      <h2>You Have Signed Out</h2>
      <p>Your session has been cleared. Protected routes such as <code>/dashboard</code> and <code>/dataset</code> now require authentication.</p>
      <a class="btn" href="{{ url_for('login') }}">Sign In Again</a>
      <a class="btn btn-secondary" href="{{ url_for('home') }}">Return Home</a>
    </div>
    """
    return render_page("Signed Out", body)


@app.route("/dashboard")
@login_required
def dashboard():
    summary = load_summary()
    static_files = sorted([p.name for p in STATIC_OUT_DIR.glob("*.png")])
    anim_files = sorted([p.name for p in ANIM_OUT_DIR.glob("*.html")])

    body = """
    <div class="card">
      <h2>Research Dashboard — {{ topic_id }}</h2>
      <p><strong>Last Pipeline Run:</strong> {{ summary['updated_at'] }}</p>
      <form method="post" action="{{ url_for('refresh_pipeline') }}" style="display:inline-block; margin-right:8px;">
        <button class="btn" type="submit">Run / Refresh Analysis Pipeline</button>
      </form>
      <form method="post" action="{{ url_for('test_pipeline_error') }}" style="display:inline-block;">
        <button class="btn btn-danger" type="submit">Test Error Handling</button>
      </form>
    </div>

    <div class="card">
      <h3>Key Telemetry Summary</h3>
      <div class="grid">
        <div class="metric">
          <strong>Raw vs. Clean Records</strong><br>
          {{ summary['raw_records'] }} raw / {{ summary['clean_records'] }} clean<br>
          <small>Anomalies handled: {{ summary['anomalies_addressed'] }}</small>
        </div>
        <div class="metric">
          <strong>Ammonia (NH<sub>3</sub>, mg/L)</strong><br>
          Mean: {{ summary['ammonia_nh3']['mean'] }}<br>
          Range: {{ summary['ammonia_nh3']['min'] }} – {{ summary['ammonia_nh3']['max'] }}
        </div>
        <div class="metric">
          <strong>Nitrite (NO<sub>2</sub><sup>-</sup>, mg/L)</strong><br>
          Mean: {{ summary['nitrite_no2']['mean'] }}<br>
          Range: {{ summary['nitrite_no2']['min'] }} – {{ summary['nitrite_no2']['max'] }}
        </div>
        <div class="metric">
          <strong>Nitrate (NO<sub>3</sub><sup>-</sup>, mg/L)</strong><br>
          Mean: {{ summary['nitrate_no3']['mean'] }}<br>
          Range: {{ summary['nitrate_no3']['min'] }} – {{ summary['nitrate_no3']['max'] }}
        </div>
      </div>
    </div>

    <div class="card">
      <h3>Static Figures (<code>outputs/static/</code>)</h3>
      {% if static_files %}
        {% for fname in static_files %}
          <div style="margin-bottom: 16px;">
            <p><strong>{{ fname }}</strong></p>
            <img src="{{ url_for('serve_static_output', filename=fname) }}" alt="{{ fname }}" style="max-width: 100%; border: 1px solid #e2e8f0; border-radius: 6px;">
          </div>
        {% endfor %}
      {% else %}
        <p>No PNG static plots found yet in <code>outputs/static/</code>. Place your exported static plots there to preview them here.</p>
      {% endif %}
    </div>

    <div class="card">
      <h3>Interactive Animations (<code>outputs/animations/</code>)</h3>
      {% for fname in anim_files %}
        <div style="margin-bottom: 18px;">
          <p><strong>{{ fname }}</strong> — <a href="{{ url_for('serve_animation_output', filename=fname) }}" target="_blank">Open in new tab</a></p>
          <iframe src="{{ url_for('serve_animation_output', filename=fname) }}" style="width: 100%; height: 280px; border: 1px solid #cbd5e1; border-radius: 6px;"></iframe>
        </div>
      {% endfor %}
    </div>
    """
    full_body = body.replace("{{ summary", "{{ s")
    full_html = BASE_TEMPLATE.replace("{{ content|safe }}", full_body)
    return render_template_string(
        full_html,
        title="Dashboard",
        topic_id=TOPIC_ID,
        topic_title=TOPIC_TITLE,
        student_name=STUDENT_NAME,
        student_id=STUDENT_ID,
        repo_name=REPO_NAME,
        s=summary,
        static_files=static_files,
        anim_files=anim_files,
    )


@app.post("/pipeline/refresh")
@login_required
def refresh_pipeline():
    try:
        summary = run_analysis_pipeline(simulate_error=False)
        flash(
            f"Pipeline completed successfully ({summary['clean_records']} clean records).",
            "success",
        )
    except PipelineError as exc:
        flash(f"PipelineError caught cleanly: {exc}", "error")
    return redirect(url_for("dashboard"))


@app.post("/pipeline/test-error")
@login_required
def test_pipeline_error():
    try:
        run_analysis_pipeline(simulate_error=True)
    except PipelineError as exc:
        flash(f"Controlled Error Handling Test Passed — {exc}", "warning")
    return redirect(url_for("dashboard"))


@app.route("/dataset")
@login_required
def dataset():
    ensure_sample_dataset()
    if not CLEAN_CSV_PATH.exists():
        run_analysis_pipeline()

    preview_rows = []
    with CLEAN_CSV_PATH.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader):
            if idx >= 20:
                break
            preview_rows.append(row)

    body = """
    <div class="card">
      <h2>Dataset & Cleaning Preview</h2>
      <p>Showing first 20 cleaned rows from <code>data/aquaculture_nitrogen_telemetry_clean.csv</code>.</p>
      <table>
        <thead>
          <tr>
            <th>Day</th>
            <th>Hour</th>
            <th>Temp (°C)</th>
            <th>pH</th>
            <th>NH<sub>3</sub> (mg/L)</th>
            <th>NO<sub>2</sub><sup>-</sup> (mg/L)</th>
            <th>NO<sub>3</sub><sup>-</sup> (mg/L)</th>
          </tr>
        </thead>
        <tbody>
          {% for r in rows %}
          <tr>
            <td>{{ r['day'] }}</td>
            <td>{{ r['hour'] }}</td>
            <td>{{ r['temperature_c'] }}</td>
            <td>{{ r['ph'] }}</td>
            <td>{{ r['ammonia_nh3_mg_l'] }}</td>
            <td>{{ r['nitrite_no2_mg_l'] }}</td>
            <td>{{ r['nitrate_no3_mg_l'] }}</td>
          </tr>
          {% endfor %}
        </tbody>
      </table>
    </div>
    """
    full_html = BASE_TEMPLATE.replace("{{ content|safe }}", body)
    return render_template_string(
        full_html,
        title="Dataset & Cleaning",
        topic_id=TOPIC_ID,
        topic_title=TOPIC_TITLE,
        student_name=STUDENT_NAME,
        student_id=STUDENT_ID,
        repo_name=REPO_NAME,
        rows=preview_rows,
    )


@app.route("/outputs/static/<path:filename>")
@login_required
def serve_static_output(filename: str):
    return send_from_directory(STATIC_OUT_DIR, filename)


@app.route("/outputs/animations/<path:filename>")
@login_required
def serve_animation_output(filename: str):
    return send_from_directory(ANIM_OUT_DIR, filename)


if __name__ == "__main__":
    init_db()
    ensure_sample_dataset()
    app.run(host="127.0.0.1", port=5000, debug=True)