import asyncio
import csv
import io
import json
import os
import sqlite3
import subprocess
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import psutil
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "jfpwrtrack.db"
SAMPLE_INTERVAL = int(os.getenv("SAMPLE_INTERVAL_SEC", "15"))

DEFAULT_CONFIG = {
    "rate_per_kwh": 0.145,          # USD / kWh (adjust for PNM / local tariff)
    "currency": "USD",
    "base_idle_watts": 42.0,        # Chassis/PSU/drives idle offset when using estimation
    "cpu_max_watts": 65.0,          # Approximate package headroom for estimation
    "use_estimated_system": True,   # Fallback when wall meter isn't feeding override
    "external_override_ttl_sec": 120,
    "peak_multiplier": 1.0,
}


class ConfigUpdate(BaseModel):
    rate_per_kwh: float = Field(gt=0, le=5.0)
    currency: str = Field(default="USD", min_length=1, max_length=6)
    base_idle_watts: float = Field(ge=0, le=2000)
    cpu_max_watts: float = Field(ge=0, le=1500)
    use_estimated_system: bool = True
    external_override_ttl_sec: int = Field(ge=15, le=3600)
    peak_multiplier: float = Field(ge=0.5, le=5.0)


class MeterIngest(BaseModel):
    source: str = Field(default="smart_plug", min_length=1, max_length=64)
    watts: float = Field(ge=0, le=10000)


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_conn()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                gpu_watts REAL NOT NULL,
                cpu_est_watts REAL NOT NULL,
                sys_est_watts REAL NOT NULL,
                external_watts REAL,
                total_watts REAL NOT NULL,
                source_mode TEXT NOT NULL
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_samples_ts ON samples(ts)")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        for k, v in DEFAULT_CONFIG.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings(key, value) VALUES (?, ?)",
                (k, json.dumps(v)),
            )
        conn.commit()
    finally:
        conn.close()


def load_config() -> dict:
    conn = get_conn()
    try:
        rows = conn.execute("SELECT key, value FROM settings").fetchall()
        cfg = dict(DEFAULT_CONFIG)
        for r in rows:
            cfg[r["key"]] = json.loads(r["value"])
        return cfg
    finally:
        conn.close()


def save_config(cfg: dict) -> None:
    conn = get_conn()
    try:
        for k, v in cfg.items():
            conn.execute(
                "INSERT INTO settings(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (k, json.dumps(v)),
            )
        conn.commit()
    finally:
        conn.close()


def read_gpu_watts() -> Optional[float]:
    try:
        out = subprocess.check_output(
            [
                "nvidia-smi",
                "--query-gpu=power.draw",
                "--format=csv,noheader,nounits",
            ],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=3,
        )
        vals = []
        for line in out.strip().splitlines():
            line = line.strip()
            if line and line.upper() not in {"N/A", "[N/A]"}:
                vals.append(float(line))
        if vals:
            return round(sum(vals), 2)
    except Exception:
        return None
    return None


def read_rapl_watts() -> Optional[float]:
    base = Path("/sys/class/powercap")
    if not base.exists():
        return None
    energy_files = list(base.glob("intel-rapl:*/energy_uj"))
    if not energy_files:
        return None
    try:
        t0 = time.monotonic()
        e0 = sum(int(p.read_text().strip()) for p in energy_files if p.exists())
        time.sleep(0.15)
        t1 = time.monotonic()
        e1 = sum(int(p.read_text().strip()) for p in energy_files if p.exists())
        if e1 >= e0 and t1 > t0:
            # microjoules / seconds = microwatts -> watts
            return round(((e1 - e0) / (t1 - t0)) / 1_000_000.0, 2)
    except Exception:
        return None
    return None


LATEST_EXTERNAL: Optional[dict] = None


def sample_once() -> dict:
    global LATEST_EXTERNAL
    cfg = load_config()
    now_ts = int(time.time())

    cpu_pct = psutil.cpu_percent(interval=0.2)
    gpu_w = read_gpu_watts()
    rapl_w = read_rapl_watts()

    cpu_est_w = (
        rapl_w
        if rapl_w is not None
        else round((cpu_pct / 100.0) * float(cfg["cpu_max_watts"]), 2)
    )
    sys_est_w = round(float(cfg["base_idle_watts"]), 2) if cfg["use_estimated_system"] else 0.0

    ext_w: Optional[float] = None
    if LATEST_EXTERNAL is not None:
        age = now_ts - LATEST_EXTERNAL["ts"]
        if age <= int(cfg["external_override_ttl_sec"]):
            ext_w = float(LATEST_EXTERNAL["watts"])
        else:
            LATEST_EXTERNAL = None

    gpu_val = gpu_w if gpu_w is not None else 0.0
    if ext_w is not None:
        total_w = round(ext_w, 2)
        mode = f"external:{LATEST_EXTERNAL['source']}"
    else:
        total_w = round(gpu_val + cpu_est_w + sys_est_w, 2)
        gpu_label = "nvml" if gpu_w is not None else "no-gpu"
        cpu_label = "rapl" if rapl_w is not None else "est"
        mode = f"{gpu_label}+{cpu_label}"

    conn = get_conn()
    try:
        conn.execute(
            """
            INSERT INTO samples(ts, gpu_watts, cpu_est_watts, sys_est_watts, external_watts, total_watts, source_mode)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (now_ts, gpu_val, cpu_est_w, sys_est_w, ext_w, total_w, mode),
        )
        conn.commit()
    finally:
        conn.close()

    return {
        "ts": now_ts,
        "cpu_pct": cpu_pct,
        "gpu_watts": gpu_w,
        "cpu_est_watts": cpu_est_w,
        "sys_est_watts": sys_est_w,
        "external_watts": ext_w,
        "total_watts": total_w,
        "source_mode": mode,
    }


async def sampler_loop() -> None:
    while True:
        try:
            await asyncio.to_thread(sample_once)
        except Exception as exc:
            print(f"[JFPwrTrack] sampler error: {exc}")
        await asyncio.sleep(SAMPLE_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    task = asyncio.create_task(sampler_loop())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(title="JFPwrTrack", version="0.1.0", lifespan=lifespan)

STATIC_DIR = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health():
    return {"status": "ok", "service": "JFPwrTrack"}


@app.post("/api/ingest")
def ingest_meter(payload: MeterIngest):
    global LATEST_EXTERNAL
    now_ts = int(time.time())
    LATEST_EXTERNAL = {
        "source": payload.source.strip(),
        "watts": round(payload.watts, 2),
        "ts": now_ts,
    }
    return {"ok": True, "received": LATEST_EXTERNAL}


@app.get("/api/config")
def get_config():
    return load_config()


@app.put("/api/config")
def update_config(update: ConfigUpdate):
    cfg = update.model_dump()
    save_config(cfg)
    return cfg


def integrate_kwh(rows: list[sqlite3.Row]) -> float:
    if len(rows) < 2:
        return 0.0
    wh = 0.0
    for prev, curr in zip(rows, rows[1:]):
        dt_hours = max(0.0, min(curr["ts"] - prev["ts"], 300)) / 3600.0
        avg_w = (prev["total_watts"] + curr["total_watts"]) / 2.0
        wh += avg_w * dt_hours
    return wh / 1000.0


@app.get("/api/summary")
def summary(hours: int = 24):
    if hours < 1 or hours > 8760:
        raise HTTPException(status_code=400, detail="hours must be between 1 and 8760")

    cfg = load_config()
    rate = float(cfg["rate_per_kwh"]) * float(cfg["peak_multiplier"])
    now_ts = int(time.time())
    cutoff = now_ts - hours * 3600

    conn = get_conn()
    try:
        latest = conn.execute(
            "SELECT * FROM samples ORDER BY ts DESC, id DESC LIMIT 1"
        ).fetchone()
        rows = conn.execute(
            "SELECT * FROM samples WHERE ts >= ? ORDER BY ts ASC, id ASC",
            (cutoff,),
        ).fetchall()
    finally:
        conn.close()

    kwh_window = integrate_kwh(rows)
    avg_watts = (
        round(sum(r["total_watts"] for r in rows) / len(rows), 2)
        if rows
        else (latest["total_watts"] if latest else 0.0)
    )
    peak_watts = max((r["total_watts"] for r in rows), default=0.0)

    projected_monthly_kwh = round((avg_watts * 24.0 * 30.4375) / 1000.0, 3)
    projected_annual_kwh = round((avg_watts * 24.0 * 365.0) / 1000.0, 3)

    return {
        "currency": cfg["currency"],
        "effective_rate_per_kwh": round(rate, 4),
        "window_hours": hours,
        "latest": dict(latest) if latest else None,
        "avg_watts": avg_watts,
        "peak_watts": round(peak_watts, 2),
        "window_kwh": round(kwh_window, 4),
        "window_cost": round(kwh_window * rate, 2),
        "projected_monthly_kwh": projected_monthly_kwh,
        "projected_monthly_cost": round(projected_monthly_kwh * rate, 2),
        "projected_annual_kwh": projected_annual_kwh,
        "projected_annual_cost": round(projected_annual_kwh * rate, 2),
        "external_active": LATEST_EXTERNAL is not None
        and (now_ts - LATEST_EXTERNAL["ts"]) <= int(cfg["external_override_ttl_sec"]),
        "external_meta": LATEST_EXTERNAL,
        "series": [
            {
                "ts": r["ts"],
                "iso": datetime.fromtimestamp(r["ts"], tz=timezone.utc).isoformat(),
                "total_watts": r["total_watts"],
                "gpu_watts": r["gpu_watts"],
                "cpu_est_watts": r["cpu_est_watts"],
                "sys_est_watts": r["sys_est_watts"],
                "source_mode": r["source_mode"],
            }
            for r in rows[-400:]
        ],
    }


@app.get("/api/export.csv")
def export_csv(hours: int = 168):
    cutoff = int(time.time()) - hours * 3600
    conn = get_conn()
    try:
        rows = conn.execute(
            "SELECT ts, gpu_watts, cpu_est_watts, sys_est_watts, external_watts, total_watts, source_mode "
            "FROM samples WHERE ts >= ? ORDER BY ts ASC",
            (cutoff,),
        ).fetchall()
    finally:
        conn.close()

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "timestamp_utc",
            "gpu_watts",
            "cpu_est_watts",
            "sys_est_watts",
            "external_watts",
            "total_watts",
            "source_mode",
        ]
    )
    for r in rows:
        iso = datetime.fromtimestamp(r["ts"], tz=timezone.utc).isoformat()
        writer.writerow(
            [
                iso,
                r["gpu_watts"],
                r["cpu_est_watts"],
                r["sys_est_watts"],
                r["external_watts"],
                r["total_watts"],
                r["source_mode"],
            ]
        )
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="jfpwrtrack_{hours}h.csv"'},
    )
