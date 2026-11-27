"""Provision the local Metabase instance and the three native SQL charts."""
import json
import os
import time
import urllib.error
import urllib.request

BASE = os.getenv("MB_URL", "http://localhost:3000").rstrip("/")
TITLE = "NYC taxi trip activity"
CHARTS = [
    ("Trip count over time", "line",
     "SELECT pickup_hour, sum(trip_count)::bigint AS trips FROM trip_summary GROUP BY 1 ORDER BY 1",
     "pickup_hour", "trips", 0, 0, 24),
    ("Average fare by vendor", "bar",
     "SELECT 'Vendor ' || vendor AS vendor, round(sum(fare_cents)/(100.0*sum(trip_count)),2) AS fare_usd "
     "FROM hourly_vendor GROUP BY 1 ORDER BY 1", "vendor", "fare_usd", 0, 5, 12),
    ("Trip distance distribution", "bar",
     "SELECT CASE WHEN bin=10 THEN '10+' ELSE bin::text || '–' || (bin+1)::text END AS miles, "
     "coalesce(h.trip_count,0) AS trips FROM generate_series(0,10) AS bin LEFT JOIN distance_histogram h "
     "ON h.miles_from=bin ORDER BY bin", "miles", "trips", 12, 5, 12),
]


def api(method, path, body=None, session=None):
    headers = {"Content-Type": "application/json"}
    if session:
        headers["X-Metabase-Session"] = session
    req = urllib.request.Request(BASE + "/api/" + path, method=method, headers=headers,
                                 data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"{method} {path}: {exc.code} {exc.read().decode()[:600]}") from None


def provision():
    for _ in range(150):
        try:
            if api("GET", "health").get("status") == "ok":
                break
        except (OSError, RuntimeError):
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Metabase did not become ready")
    email = os.getenv("MB_EMAIL", "analyst@example.org")
    password = os.getenv("MB_PASSWORD", "Local-Demo-2026!")
    token = api("GET", "session/properties").get("setup-token")
    if token:
        api("POST", "setup", {"token": token, "user": {"email": email, "password": password,
            "first_name": "Taxi", "last_name": "Analyst", "site_name": "Taxi analytics"},
            "prefs": {"site_name": "Taxi analytics", "allow_tracking": False}})
    session = api("POST", "session", {"username": email, "password": password})["id"]

    def call(method, path, body=None):
        return api(method, path, body, session)

    databases = call("GET", "database")["data"]
    db = next((d for d in databases if d["name"] == "Taxi analytics"), None)
    if not db:
        db = call("POST", "database", {"name": "Taxi analytics", "engine": "postgres",
            "details": {"host": "db", "port": 5432, "dbname": "taxi", "user": "taxi_reader",
                        "password": os.getenv("MB_READER_PASSWORD", "local-readonly-demo"), "ssl": False}})
    results = call("GET", "search?q=NYC%20taxi%20trip%20activity&models=dashboard")["data"]
    dashboard = next((d for d in results if d["name"] == TITLE), None)
    if not dashboard:
        dashboard = call("POST", "dashboard", {"name": TITLE, "parameters": []})
    dash_id = dashboard["id"]
    current = call("GET", f"dashboard/{dash_id}")["dashcards"]
    layout = []
    for i, (name, display, sql, dimension, measure, col, row, width) in enumerate(CHARTS, 1):
        existing = next((c for c in current if c.get("card", {}).get("name") == name), None)
        definition = {"name": name, "display": display, "dataset_query": {"type": "native",
                      "database": db["id"], "native": {"query": sql, "template-tags": {}}},
                      "visualization_settings": {"graph.dimensions": [dimension], "graph.metrics": [measure]}}
        if existing:
            card = call("PUT", f"card/{existing['card_id']}", definition)
        else:
            card = call("POST", "card", definition)
        layout.append({"id": existing["id"] if existing else -i, "card_id": card["id"],
                       "row": row, "col": col, "size_x": width, "size_y": 5,
                       "parameter_mappings": [], "visualization_settings": {}})
    call("PUT", f"dashboard/{dash_id}", {"dashcards": layout})
    return dash_id, session


if __name__ == "__main__":
    dashboard, _ = provision()
    print(f"{BASE}/dashboard/{dashboard}#refresh=60")
