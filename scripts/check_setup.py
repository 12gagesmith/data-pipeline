"""Phase 0 setup check: can this machine talk to Open-Meteo and BigQuery?

Run from the repo root:

    python -m scripts.check_setup

Each check prints PASS, WARN, FAIL, or SKIP with a hint for fixing it. The
script exits 1 if any required check fails, so re-run it until it's clean.

Cost: one Open-Meteo API call and one `SELECT 1` BigQuery query, which
processes 0 bytes. Free.
"""

from __future__ import annotations

import importlib
import shutil
import sys

failures = 0


def report(status: str, name: str, detail: str = "") -> None:
    global failures
    if status == "FAIL":
        failures += 1
    print(f"[{status:4}] {name}" + (f": {detail}" if detail else ""))


def check_python() -> None:
    v = sys.version_info
    version = f"{v.major}.{v.minor}.{v.micro}"
    if v >= (3, 12):
        report("PASS", "Python version", version)
    else:
        report("FAIL", "Python version", f"{version}; need 3.12+")


def check_packages() -> bool:
    missing = []
    for module in ("google.cloud.bigquery", "requests", "dotenv"):
        try:
            importlib.import_module(module)
        except ImportError:
            missing.append(module)
    if missing:
        report(
            "FAIL",
            "Python packages",
            f"missing {', '.join(missing)}; activate .venv and run "
            "`pip install -r requirements.txt`",
        )
        return False
    report("PASS", "Python packages", "google-cloud-bigquery, requests, python-dotenv")
    return True


def check_gcloud() -> None:
    path = shutil.which("gcloud")
    if path:
        report("PASS", "gcloud CLI", path)
    else:
        # Not needed by the Python code itself, but needed to log in (ADC)
        # and to create the service account in Phase 1.
        report("WARN", "gcloud CLI", "not on PATH; install with `brew install --cask gcloud-cli`")


def check_project(project: str) -> bool:
    if project and project != "your-project-id":
        report("PASS", "GCP_PROJECT", project)
        return True
    report("FAIL", "GCP_PROJECT", "not set; copy .env.example to .env and fill in your project ID")
    return False


def check_credentials() -> bool:
    """Application Default Credentials: what the BigQuery client logs in with."""
    import google.auth
    from google.auth.exceptions import DefaultCredentialsError

    try:
        creds, _ = google.auth.default()
    except DefaultCredentialsError:
        report(
            "FAIL",
            "Google credentials (ADC)",
            "none found; run `gcloud auth application-default login`",
        )
        return False
    who = getattr(creds, "service_account_email", None) or "your user account"
    report("PASS", "Google credentials (ADC)", f"found ({who})")
    return True


def check_bigquery(project: str, location: str, dataset: str) -> None:
    from google.cloud import bigquery

    try:
        client = bigquery.Client(project=project, location=location)
        client.query("SELECT 1").result()
    except Exception as exc:  # show the API's own message; it's the useful part
        first_line = str(exc).strip().splitlines()[0][:300]
        report("FAIL", "BigQuery query", first_line)
        return
    report("PASS", "BigQuery query", f"ran SELECT 1 in project {project} ({location})")

    datasets = sorted(d.dataset_id for d in client.list_datasets())
    if dataset in datasets:
        report("PASS", "BigQuery dataset", f"`{dataset}` exists")
    else:
        # Expected during Phase 0. Phase 1 creates it.
        report("INFO", "BigQuery dataset", f"`{dataset}` not created yet (Phase 1 does this)")


def check_open_meteo() -> None:
    import requests

    from common.settings import load_cities

    city = load_cities()[0]
    try:
        resp = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": city.latitude,
                "longitude": city.longitude,
                "current": "temperature_2m",
                "timezone": "GMT",
            },
            timeout=30,
        )
        resp.raise_for_status()
        current = resp.json()["current"]
    except Exception as exc:
        report("FAIL", "Open-Meteo API", str(exc)[:300])
        return
    report(
        "PASS",
        "Open-Meteo API",
        f"{city.name} is {current['temperature_2m']} °C at {current['time']} UTC",
    )


def main() -> int:
    print("Checking local setup...\n")
    check_python()
    packages_ok = check_packages()
    check_gcloud()

    if not packages_ok:
        report("SKIP", "remaining checks", "install packages first")
        return 1

    from common import settings

    project_ok = check_project(settings.GCP_PROJECT)
    creds_ok = check_credentials()
    if project_ok and creds_ok:
        check_bigquery(settings.GCP_PROJECT, settings.BQ_LOCATION, settings.BQ_DATASET)
    else:
        report("SKIP", "BigQuery query", "needs GCP_PROJECT and credentials")
    check_open_meteo()

    print()
    print(
        "Reminder: this script can't see billing status. In the console, open\n"
        "Billing for this project and confirm it says the project has no\n"
        "billing account. That's what makes it a BigQuery sandbox."
    )
    if failures:
        print(f"\n{failures} check(s) failed.")
        return 1
    print("\nAll required checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
