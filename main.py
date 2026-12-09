import json
import math
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, field_validator, model_validator

BUFFER = 200  # how many recent docs per collection are kept in memory
EPISODE_GAP_NS = 60 * 1_000_000_000  # after 60 s of silence, a repeated alert counts as new
_lock = threading.Lock()


# ---------- storage ----------
class MemoryStore:
    """For local testing only (STORE=memory). Data is lost on restart."""

    def __init__(self):
        self.data = {}

    def add(self, col, doc):
        rows = self.data.setdefault(col, [])
        doc_id = str(len(rows) + 1)
        rows.append({**doc, "id": doc_id})
        return doc_id

    def load_recent(self, col, n):
        return list(reversed(self.data.get(col, [])))[:n]


class FirestoreStore:
    def __init__(self):
        import firebase_admin
        from firebase_admin import credentials, firestore

        raw = os.getenv("FIREBASE_CREDENTIALS_JSON")
        if raw:
            cred = credentials.Certificate(json.loads(raw))
        elif os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
            cred = credentials.ApplicationDefault()
        else:
            raise RuntimeError(
                "Set FIREBASE_CREDENTIALS_JSON (the whole key JSON) or "
                "GOOGLE_APPLICATION_CREDENTIALS (path to the key file)."
            )
        firebase_admin.initialize_app(cred)
        self.db = firestore.client()
        self._desc = firestore.Query.DESCENDING

    def add(self, col, doc):
        _, ref = self.db.collection(col).add(doc)
        return ref.id

    def load_recent(self, col, n):
        q = self.db.collection(col).order_by("ts_ns", direction=self._desc).limit(n)
        out = []
        for d in q.stream():
            x = d.to_dict()
            x["id"] = d.id
            out.append(x)
        return out


store = MemoryStore() if os.getenv("STORE") == "memory" else FirestoreStore()
COLLECTIONS = ("measurements", "analysis_results", "alerts")
# newest first; loaded once at startup, then updated on every write
cache = {c: deque(store.load_recent(c, BUFFER), maxlen=BUFFER) for c in COLLECTIONS}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def save(col, doc):
    """Write to Firestore first, then to the in-memory cache."""
    doc = {**doc, "ts_ns": time.time_ns()}
    try:
        doc["id"] = store.add(col, doc)
    except Exception as e:  # network / permission problem
        raise HTTPException(503, f"database unavailable: {e}")
    cache[col].appendleft(doc)
    return doc


def public(doc):
    return {k: v for k, v in doc.items() if k != "ts_ns"}


def newest(col):
    return cache[col][0] if cache[col] else None


def recent(doc):
    """True if doc exists and was saved less than EPISODE_GAP_NS ago."""
    return doc is not None and time.time_ns() - doc["ts_ns"] < EPISODE_GAP_NS


# ---------- app ----------
app = FastAPI(title="Vitals API (simulated data, Firestore)")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

Status = Literal["NORMAL", "HR_HIGH", "HR_LOW", "SPO2_LOW", "NO_SIGNAL"]


class Reading(BaseModel):
    device_id: str = Field(min_length=1, max_length=64)
    uptime_ms: int = Field(ge=0)
    hr: Optional[int] = None
    spo2: Optional[int] = None
    finger_detected: bool
    signal_valid: bool
    alert: bool
    status: Status
    source: str = Field(min_length=1, max_length=64)

    @field_validator("hr", "spo2", mode="before")
    @classmethod
    def round_floats(cls, v):
        # the ESP32 may send 72.4 instead of 72: round it instead of rejecting it
        if isinstance(v, float) and math.isfinite(v):
            return round(v)
        return v

    @model_validator(mode="after")
    def check_values(self):
        no_signal = self.status == "NO_SIGNAL" or not self.signal_valid
        if no_signal:
            if self.hr is not None or self.spo2 is not None:
                raise ValueError("hr and spo2 must be null when there is no signal")
        else:
            if self.hr is None or self.spo2 is None:
                raise ValueError("hr and spo2 are required when there is a signal")
            if not 30 <= self.hr <= 220:
                raise ValueError("hr out of range (30-220)")
            if not 50 <= self.spo2 <= 100:
                raise ValueError("spo2 out of range (50-100)")
        return self


class Analysis(BaseModel):
    risk_level: Literal["normal", "warning", "critical"]
    trend: Literal["stable", "rising", "falling"]
    message: str = Field(min_length=1, max_length=300)


@app.get("/")
def root():
    return {"name": "Vitals API", "data": "SIMULATED", "docs": "/docs", "health": "/api/health"}


@app.get("/api/health")
def health():
    return {"status": "ok", "time": now()}


@app.post("/api/measurements", status_code=201)
def post_measurement(m: Reading):
    ts = now()
    with _lock:
        prev = newest("measurements")
        saved = save("measurements", {**m.model_dump(), "created_at": ts})
        # One alert per episode: when the alert starts or its status changes,
        # not a new one every 5 seconds while the same alert goes on.
        same_alert_going_on = recent(prev) and prev.get("alert") and prev.get("status") == m.status
        if m.alert and not same_alert_going_on:
            save("alerts", {
                "source": "sensor",
                "level": "alert",
                "message": f"Sensor alert: {m.status} (HR={m.hr}, SpO2={m.spo2})",
                "measurement_id": saved["id"],
                "created_at": ts,
            })
    return {"id": saved["id"], "created_at": ts}


@app.get("/api/measurements/latest")
def latest_measurement():
    with _lock:
        doc = newest("measurements")
        return public(doc) if doc else None


@app.get("/api/measurements")
def list_measurements(limit: int = 60):
    limit = max(1, min(limit, BUFFER))
    with _lock:
        return [public(d) for d in list(cache["measurements"])[:limit]]  # newest first


@app.post("/api/analysis", status_code=201)
def post_analysis(a: Analysis):
    ts = now()
    with _lock:
        prev = newest("analysis_results")
        saved = save("analysis_results", {**a.model_dump(), "created_at": ts})
        # Same idea: alert when the risk level becomes warning/critical, not every 5 s.
        same_level_going_on = recent(prev) and prev.get("risk_level") == a.risk_level
        if a.risk_level in ("warning", "critical") and not same_level_going_on:
            save("alerts", {
                "source": "ai",
                "level": a.risk_level,
                "message": a.message,
                "measurement_id": None,
                "created_at": ts,
            })
    return {"id": saved["id"], "created_at": ts}


@app.get("/api/analysis/latest")
def latest_analysis():
    with _lock:
        doc = newest("analysis_results")
        return public(doc) if doc else None


@app.get("/api/alerts")
def list_alerts(limit: int = 50):
    limit = max(1, min(limit, BUFFER))
    with _lock:
        return [public(d) for d in list(cache["alerts"])[:limit]]  # newest first


    