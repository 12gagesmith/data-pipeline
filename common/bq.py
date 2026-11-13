"""BigQuery helpers shared by setup, the seed, the smoke test, and the hourly job.

Every write goes through a load job. The BigQuery sandbox rejects streaming
inserts (insert_rows_json) and DML (INSERT, MERGE, UPDATE, DELETE), but load
jobs are allowed and free.
"""

from __future__ import annotations

from pathlib import Path

from google.cloud import bigquery

from common import settings

SQL_DIR = settings.REPO_ROOT / "sql"


def get_client() -> bigquery.Client:
    if not settings.GCP_PROJECT:
        raise SystemExit("GCP_PROJECT is not set. Copy .env.example to .env and fill it in.")
    return bigquery.Client(project=settings.GCP_PROJECT, location=settings.BQ_LOCATION)


def table_id(name: str, prefix: str = "") -> str:
    """Fully qualified ID, e.g. wx-pipeline-514522.weather.hourly_raw."""
    return f"{settings.GCP_PROJECT}.{settings.BQ_DATASET}.{prefix}{name}"


def render_sql(path: Path, prefix: str = "") -> list[str]:
    """Fill in {project}/{dataset}/{prefix} and split a .sql file into statements.

    Full-line `--` comments are dropped, then the text is split on semicolons.
    That's safe because our SQL files keep semicolons out of strings.
    """
    text = path.read_text(encoding="utf-8")
    for key, value in {
        "{project}": settings.GCP_PROJECT,
        "{dataset}": settings.BQ_DATASET,
        "{prefix}": prefix,
    }.items():
        text = text.replace(key, value)
    code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in code.split(";") if stmt.strip()]


def run_sql_file(client: bigquery.Client, path: Path, prefix: str = "") -> None:
    for stmt in render_sql(path, prefix):
        client.query(stmt).result()
        print(f"    ok: {stmt.splitlines()[0].rstrip(' (')}")


def load_rows(
    client: bigquery.Client, table: str, rows: list[dict], *, replace: bool = False
) -> int:
    """Write rows to an existing table with a load job. Returns rows written.

    The schema comes from the table itself (defined in sql/01_tables.sql), so
    the DDL is the single source of truth and nothing is auto-detected.
    replace=True swaps the table's contents (WRITE_TRUNCATE); the default
    appends (WRITE_APPEND).
    """
    if not rows:
        return 0
    job_config = bigquery.LoadJobConfig(
        schema=client.get_table(table).schema,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
            if replace
            else bigquery.WriteDisposition.WRITE_APPEND
        ),
    )
    job = client.load_table_from_json(rows, table, job_config=job_config)
    job.result()  # raises if the load failed
    return job.output_rows or 0
