"""Checks a running metrics profile from outside: targets, access and every panel of the dashboard.

    python3 monitoring/check.py            # fails if anything is missing
    python3 monitoring/check.py --values   # also prints what every panel shows

It uses only the standard library, so it runs in CI without the project.
"""

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

API, PROMETHEUS, GRAFANA = (f"http://127.0.0.1:{port}" for port in (8000, 9090, 3000))
DASHBOARD = Path(__file__).parent / "grafana" / "dashboards" / "webhook-relay.json"
LOGIN = {"Authorization": "Basic " + base64.b64encode(b"admin:admin").decode()}


def call(url: str, body: object = None, headers: dict[str, str] | None = None) -> tuple[int, str]:
    request = urllib.request.Request(
        url,
        None if body is None else json.dumps(body).encode(),
        {"Content-Type": "application/json", **(headers or {})},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def check_targets() -> list[str]:
    """Every job must have a target, and every target must be up."""
    targets = json.loads(call(f"{PROMETHEUS}/api/v1/targets")[1])["data"]["activeTargets"]
    found = sorted((target["labels"]["job"], target["health"]) for target in targets)
    print("targets:", ", ".join(f"{job} {health}" for job, health in found))
    missing = {"api", "worker", "queue"} - {job for job, _ in found}
    return [f"no target for {job}" for job in missing] + [
        f"{job} is {health}" for job, health in found if health != "up"
    ]


def check_access() -> list[str]:
    form = {"user": "admin", "password": "admin"}
    checks = (
        ("metrics on the public API", 404, call(f"{API}/metrics")),
        ("visitor: dashboard", 200, call(f"{GRAFANA}/api/dashboards/uid/webhook-relay")),
        ("visitor: change a dashboard", 403, call(f"{GRAFANA}/api/dashboards/db", {})),
        ("visitor: list the users", 403, call(f"{GRAFANA}/api/org/users")),
        # 400 means that this way to log in is turned off.
        ("admin/admin, login form", 400, call(f"{GRAFANA}/login", form)),
        # Grafana ignores the header and sees a visitor. Only a real login has a user.
        ("admin/admin, basic auth: who am I", 401, call(f"{GRAFANA}/api/user", headers=LOGIN)),
        ("admin/admin, basic auth: users", 403, call(f"{GRAFANA}/api/org/users", headers=LOGIN)),
    )
    problems = []
    for name, expected, (status, _) in checks:
        print(f"{name}: {status}")
        if status != expected:
            problems.append(f"{name}: {status} instead of {expected}")
    return problems


# Any, because this is the JSON of Grafana.
def ask(panel: dict[str, Any]) -> dict[str, float | None]:
    """The newest value of every line of a panel, asked through Grafana as a visitor does."""
    now = int(time.time() * 1000)
    queries = [
        {**target, "intervalMs": 5000, "maxDataPoints": 100, "range": True}
        for target in panel["targets"]
    ]
    body = {"queries": queries, "from": str(now - 300_000), "to": str(now)}
    status, text = call(f"{GRAFANA}/api/ds/query", body)
    if status != 200:
        raise RuntimeError(f"{panel['title']}: Grafana answered {status}")
    found: dict[str, float | None] = {}
    for result in json.loads(text)["results"].values():
        for frame in result.get("frames", []):
            for field, values in zip(
                frame["schema"]["fields"][1:], frame["data"]["values"][1:], strict=True
            ):
                name = field.get("config", {}).get("displayNameFromDS") or frame["schema"].get(
                    "name", ""
                )
                known = [value for value in values if value is not None]
                found[name] = known[-1] if known else None
    return found


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--values", action="store_true")
    arguments = parser.parse_args()
    problems = check_targets() + check_access()
    for panel in json.loads(DASHBOARD.read_text())["panels"]:
        if panel["type"] == "row":
            continue
        values = ask(panel)
        if not any(value is not None for value in values.values()):
            problems.append(f"no data in {panel['title']}")
        if arguments.values:
            print(f"\n{panel['title']} ({panel['fieldConfig']['defaults']['unit']})")
            for name, value in values.items():
                print(f"  {name}: {'no value' if value is None else format(value, '.4g')}")
    print("\n" + ("\n".join(problems) if problems else "everything is there"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
