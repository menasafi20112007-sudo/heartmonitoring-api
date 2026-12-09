"""Checks every API address once.

    python smoke_test.py                      # local server (http://localhost:8000)
    python smoke_test.py https://xxx.onrender.com

Note: it saves a few test readings (device_id "smoke-test") and one AI warning,
so run it on the online server only when nobody is in the middle of a demo.
"""
import json
import sys
import urllib.error
import urllib.request

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000").rstrip("/")
passed = failed = 0


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def check(name, ok):
    global passed, failed
    print(("PASS  " if ok else "FAIL  ") + name)
    passed, failed = passed + ok, failed + (not ok)


def reading(**changes):
    r = {"device_id": "smoke-test", "uptime_ms": 1000, "hr": 72, "spo2": 98,
         "finger_detected": True, "signal_valid": True, "alert": False,
         "status": "NORMAL", "source": "simulated-max30102"}
    r.update(changes)
    return r


print(f"Testing {BASE}\n")

s, b = call("GET", "/api/health")
check("GET /api/health is up", s == 200 and b["status"] == "ok")

s, b = call("POST", "/api/measurements", reading())
check("POST a normal reading -> 201", s == 201 and "id" in b)

s, _ = call("POST", "/api/measurements", reading(hr=999))
check("HR 999 is rejected (422)", s == 422)

s, _ = call("POST", "/api/measurements", reading(hr=None))
check("missing HR with a signal is rejected (422)", s == 422)

s, _ = call("POST", "/api/measurements", reading(status="RUNNING"))
check("unknown status is rejected (422)", s == 422)

s, _ = call("POST", "/api/measurements", reading(
    hr=None, spo2=None, finger_detected=False, signal_valid=False, status="NO_SIGNAL"))
check("no-finger reading with null HR/SpO2 -> 201", s == 201)

s, b = call("GET", "/api/measurements/latest")
check("latest reading is the no-finger one", s == 200 and b and b["status"] == "NO_SIGNAL")

s, b = call("POST", "/api/measurements", reading(hr=120, alert=True, status="HR_HIGH"))
alert_reading_id = b.get("id") if s == 201 else None
check("HR 120 alert reading -> 201", alert_reading_id is not None)

s, b = call("GET", "/api/alerts")
check("sensor alert was created for it",
      s == 200 and any(a["measurement_id"] == alert_reading_id for a in b))

s, b = call("GET", "/api/measurements?limit=60")
check("history list, newest first", s == 200 and isinstance(b, list) and b[0]["id"] == alert_reading_id)

s, _ = call("POST", "/api/analysis", {"risk_level": "normal", "trend": "stable", "message": "All good"})
check("POST normal AI result -> 201", s == 201)

s, _ = call("POST", "/api/analysis", {"risk_level": "high", "trend": "stable", "message": "x"})
check("unknown risk_level is rejected (422)", s == 422)

msg = "smoke test: HR above 100 for 3 readings in a row"
s, _ = call("POST", "/api/analysis", {"risk_level": "warning", "trend": "rising", "message": msg})
check("POST warning AI result -> 201", s == 201)

s, b = call("GET", "/api/analysis/latest")
check("latest AI result is the warning", s == 200 and b and b["risk_level"] == "warning")

s, b = call("GET", "/api/alerts")
check("AI alert was created", s == 200 and b and b[0]["source"] == "ai" and b[0]["message"] == msg)

print(f"\n{passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
