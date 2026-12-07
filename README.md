# EDS_TUPM-26-1843_Juarez — IoT Telemetry Analytics of Nitrogen Cycle Stability in Recirculating Aquaculture Systems (Topic ID: AQU-02)

- **Student:** Mary Gail Juarez (`TUPM-26-1843`)
- **Course:** Computer Programming 1 (AY 2026–2027), Electronics Engineering Department, TUP Manila
- **Assigned Topic ID:** `AQU-02` (Pillar 3: Aquaculture and Hydrobiology — Concept 02: Nitrogen Cycle Stability)
- **Dataset Source & License:** Aquaculture IoT Water Quality Telemetry Benchmark (`data/aquaculture_nitrogen_telemetry_raw.csv`, CC BY 4.0)
- **Unique Subset Filter:** `system_id IN ('RAS_Tank_A', 'RAS_Tank_B')` ($n = 940$ cleaned observations)

## Features Retained from Laboratory Activity 10 & New Extensions
- **Retained Foundation:** Modular Flask architecture (`app.py`, `models.py`, `forms.py`), SQLite persistence via Flask-SQLAlchemy, Werkzeug password hashing, Flask-WTF CSRF validation, and `@login_required` route protection via Flask-Login.
- **New Extensions:** Animated hydrobiology-themed Sign In, Sign Up, and Sign Out pages; decoupled NumPy/Pandas analytics pipeline (`analysis/pipeline.py`); protected visualization/download endpoints; three static Matplotlib plots; and two interactive playable HTML data animations (Plotly and Matplotlib JSHTML).

## Setup & Execution Instructions
1. Create and activate a Python virtual environment:
   ```bash
   python -m venv .venv
   # Windows PowerShell:
   .venv\Scripts\Activate.ps1
   # Linux/macOS/Git Bash:
   source .venv/bin/activate