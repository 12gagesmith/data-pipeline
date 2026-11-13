"""Create the BigQuery dataset, tables, and views, and load the city list.

Run from the repo root. Safe to re-run: everything is create-if-missing, and
the cities table is simply replaced with the current config/cities.csv.

    python -m scripts.setup_bigquery
    python -m scripts.setup_bigquery --grant-writer SA_EMAIL

--grant-writer gives a service account Data Editor on this dataset only, not
the whole project. infra/setup_gcp.sh calls it that way.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict

from google.cloud import bigquery

from common import bq, settings


def ensure_dataset(client: bigquery.Client) -> bigquery.Dataset:
    dataset = bigquery.Dataset(f"{settings.GCP_PROJECT}.{settings.BQ_DATASET}")
    dataset.location = settings.BQ_LOCATION
    dataset.description = "CS 452 weather pipeline: Open-Meteo hourly weather"
    dataset = client.create_dataset(dataset, exists_ok=True)
    expiration_days = (dataset.default_table_expiration_ms or 0) / 86_400_000
    print(f"Dataset {dataset.dataset_id} (location {dataset.location})")
    if expiration_days:
        # The sandbox forces this; seeing 60 here confirms the project has no billing.
        print(f"    default table expiration: {expiration_days:g} days")
    else:
        print("    default table expiration: none (this project may have billing enabled)")
    return dataset


def load_cities(client: bigquery.Client) -> None:
    rows = [asdict(city) for city in settings.load_cities()]
    written = bq.load_rows(client, bq.table_id("cities"), rows, replace=True)
    print(f"Loaded {written} cities into cities (replaced)")


def grant_writer(client: bigquery.Client, email: str) -> None:
    dataset = client.get_dataset(f"{settings.GCP_PROJECT}.{settings.BQ_DATASET}")
    entries = list(dataset.access_entries)
    if any(e.entity_id == email and e.role in ("WRITER", "roles/bigquery.dataEditor") for e in entries):
        print(f"{email} already has Data Editor on {dataset.dataset_id}")
        return
    # Dataset-level "WRITER" is the legacy name for roles/bigquery.dataEditor.
    entries.append(bigquery.AccessEntry(role="WRITER", entity_type="userByEmail", entity_id=email))
    dataset.access_entries = entries
    client.update_dataset(dataset, ["access_entries"])
    print(f"Granted {email} Data Editor on {dataset.dataset_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--grant-writer", metavar="EMAIL", help="service account to give Data Editor on the dataset")
    args = parser.parse_args()

    client = bq.get_client()
    ensure_dataset(client)
    for path in sorted(bq.SQL_DIR.glob("*.sql")):
        print(f"Applying {path.relative_to(settings.REPO_ROOT)}")
        bq.run_sql_file(client, path)
    load_cities(client)
    if args.grant_writer:
        grant_writer(client, args.grant_writer)


if __name__ == "__main__":
    main()
