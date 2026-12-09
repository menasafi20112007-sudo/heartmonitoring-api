"""Stand-in for Mina's ESP32: sends a reading every 5 seconds.

Lets Laila and Zeina work with real API data before the Wokwi sensor is ready.

    python fake_sensor.py https://xxx.onrender.com            # cycle: normal, high HR, low SpO2, no finger
    python fake_sensor.py https://xxx.onrender.com hr_high    # one mode only
Modes: cycle, normal, hr_high, hr_low, spo2_low, no_signal. Stop with Ctrl+C.
"""
import json
import random
import sys
import time
import urllib.error
import urllib.request

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000").rstrip("/")
MODE = sys.argv[2] if len(sys.argv) > 2 else "cycle"
INTERVAL = 5

# mode -> (HR, SpO2), or None for no finger
MODES = {"normal": (75, 98), "hr_high": (115, 97), "hr_low": (52, 97),
         "spo2_low": (80, 91), "no_signal": None}
# cycle: (mode, how many readings)
CYCLE = [("normal", 12), ("hr_high", 6), ("normal", 6), ("spo2_low", 6), ("no_signal", 3)]


def make_reading(mode, start):
    base = MODES[mode]
    r = {"device_id": "fake-sensor", "uptime_ms": int((time.time() - start) * 1000),
         "source": "simulated-max30102"}
    if base is None:
        return {**r, "hr": None, "spo2": None, "finger_detected": False,
                "signal_valid": False, "alert": False, "status": "NO_SIGNAL"}
    hr = base[0] + random.randint(-3, 3)
    spo2 = min(100, base[1] + random.randint(-1, 1))
    # demo thresholds from the contract
    if hr > 100:
        status = "HR_HIGH"
    elif hr < 60:
        status = "HR_LOW"
    elif spo2 < 95:
        status = "SPO2_LOW"
    else:
        status = "NORMAL"
    return {**r, "hr": hr, "spo2": spo2, "finger_detected": True, "signal_valid": True,
            "alert": status != "NORMAL", "status": status}


def modes():
    if MODE == "cycle":
        while True:
            for mode, count in CYCLE:
                for _ in range(count):
                    yield mode
    elif MODE in MODES:
        while True:
            yield MODE
    else:
        sys.exit(f"Unknown mode {MODE!r}. Use: cycle, {', '.join(MODES)}")


start = time.time()
sent = ok = 0
print(f"Sending to {BASE} every {INTERVAL}s, mode={MODE}. Ctrl+C to stop.")
try:
    for mode in modes():
        r = make_reading(mode, start)
        req = urllib.request.Request(BASE + "/api/measurements", data=json.dumps(r).encode(),
                                     method="POST", headers={"Content-Type": "application/json"})
        sent += 1
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                ok += resp.status == 201
                result = resp.status
        except urllib.error.HTTPError as e:
            result = f"{e.code} {e.read().decode()[:120]}"
        except Exception as e:
            result = f"ERROR {e}"
        print(f"{r['status']:9} HR={r['hr']} SpO2={r['spo2']} -> {result}   ({ok}/{sent} saved)",
              flush=True)
        time.sleep(INTERVAL)
except KeyboardInterrupt:
    print(f"\nStopped. {ok} of {sent} readings saved.")
