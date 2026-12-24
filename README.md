# GitHub Events ELT Pipeline

An end-to-end ELT project that ingests public GitHub event data from [GH Archive](https://www.gharchive.org/), stores it in Amazon S3, loads it into Snowflake, and builds a repository-level reporting table with dbt. Prefect orchestrates the workflow, and Docker Compose provides the local Prefect server and worker.

The design is intentionally resource-conscious: on my 8 GB PC, each scheduled run requests three hourly archives, not an entire week of data. I stage the compressed downloads and combined NDJSON on disk and use Polars' streaming Parquet writer to reduce memory pressure. This is a trade-off for a manageable personal workload, not a hard memory limit or a claim of complete weekly coverage.

The Prefect deployment is scheduled for Mondays at 08:00 in `America/Toronto`. It uses a window ending one hour before the flow starts. A direct `python main.py` run starts the flow immediately; it does not wait for that schedule.

## Architecture

```text
GH Archive hourly JSON.GZ files
        │  HTTP download; skip missing-hour 404s
        ▼
Python + Polars ── combined NDJSON staged on disk
        │  streaming Snappy Parquet output
        ▼
Amazon S3: elt/raw/date=<window-end-date>/github.parquet
        │  Snowflake external stage: @my_s3_stage
        ▼
Snowflake: RAW_GITHUB_EVENTS ── MERGE on event ID
        │
        ▼
dbt: CLEANED_GITHUB_EVENT_TABLE
```

### Data flow

1. **Choose the window** — `main.py` sets the end to one hour before the current local time and the start to three hours before that end. `extract_data.py` walks the interval in one-hour increments and builds a GH Archive URL from each timestamp's date and hour. The normal scheduled run therefore requests three hourly archive files.
2. **Download and stage** — `extract_data.py` streams each compressed response to a temporary file, decompresses it in 64 KiB chunks, and appends the records to a temporary NDJSON file. It adds a newline between archives when needed so adjacent JSON records remain separate. The compressed temporary file is removed after each archive; the combined NDJSON is removed when extraction exits.
3. **Write Parquet** — If the combined NDJSON has data, Polars scans it and writes Snappy-compressed Parquet with the streaming engine. The Parquet file is returned to the flow for upload; if conversion fails, that incomplete output is removed.
4. **Upload to S3** — `dump_in_aws_s3_bucket.py` uploads the Parquet file to the configured bucket at `elt/raw/date=YYYY-MM-DD/github.parquet`, where the date comes from the window end. Multipart transfer is used for larger files. The local Parquet copy is deleted after a successful upload; a failed upload leaves it available for a retry.
5. **Load into Snowflake** — `set_up_snowflake.py` reads the `elt_project` profile from `~/.dbt/profiles.yml`, creates `RAW_GITHUB_EVENTS` if needed, copies the matching object through the preconfigured `@my_s3_stage` into a temporary staging table, and merges by event ID. Duplicate IDs in the incoming staging data are reduced to one row; the merge inserts IDs not already in the target and does not update existing rows.
6. **Transform and test** — The dbt model in `elt_project/models/example/unnested_table.sql` filters for public events with a repository ID and name, extracts repository ID/name/URL, and keeps the most recent captured event per repository. `dbt build` builds `CLEANED_GITHUB_EVENT_TABLE` and runs the declared data tests for a unique, non-null repository ID and a non-null name.

## What happens when something goes wrong

| Situation | Pipeline behavior |
| --- | --- |
| An hourly GH Archive file returns HTTP 404 | That hour is logged and skipped. If other hours contain data, the partial window continues through the pipeline. |
| All requested hours are missing or produce no records | Extraction returns `None`; the flow logs a warning and skips S3, Snowflake, and dbt. |
| A non-404 HTTP error, network problem, decompression error, or invalid NDJSON occurs | The error is logged and raised. Prefect retries the extraction task up to three times, with a 10-second delay; failed temporary extraction files are cleaned up. |
| S3 upload fails | The error is raised so Prefect can retry the upload task (up to three retries, 10 seconds apart). The local Parquet file is not deleted on a failed upload. |
| Snowflake load or dbt build fails | The failure propagates to Prefect, and the corresponding task is retried. The dbt task uses three retries with a 30-second delay. Later pipeline stages do not run after an earlier stage fails. |
| Upload succeeds but local Parquet cleanup fails | A warning is logged; the upload itself is still treated as successful, so the temporary file may remain on disk. |

The retry settings live in `main.py`. They help with transient failures; they do not fill gaps automatically or make a partial window complete.

## Window, schedule, and recovery boundaries

- The deployment is named `EXTRACTING-LOADING-FLOW/elt-flow`, uses the `elt-pool` process work pool, and has the Monday 08:00 Toronto cron schedule in `prefect.yaml`.
- `main.py` uses `datetime.now()` and does not explicitly convert the window to UTC. GH Archive filenames are UTC-hour based, while the Compose worker sets `TZ=America/Toronto`; the date/hour values used in the URL are therefore local wall-clock values formatted as archive labels. Treat this timezone mapping as an assumption when interpreting which event hours were collected.
- The schedule is weekly but the flow requests only three hourly files per run. It is intentionally a bounded sample and does not process intervening hours or catch up after a missed run.
- The S3 key is date-based, not window-based. A later run for the same date writes to the same key and can replace the earlier object. Snowflake's merge helps avoid inserting event IDs already present in the raw table, but the object key is not an immutable run archive or a recovery manifest.
- The Snowflake loader uses the database/schema selected by the `elt_project` profile. The dbt source in `elt_project/models/example/schema.yml` separately points to `GIT_DATABASE.CUR.RAW_GITHUB_EVENTS`. For an integrated run, configure both to refer to the same raw table.
- Snowflake must already have an external stage named `@my_s3_stage` that can access the expected S3 prefix. The Python loader does not create the stage or its storage integration/permissions.

## Prerequisites

- Python 3.14 for local execution, or Docker Engine with the Compose plugin.
- AWS credentials with permission to write to the configured S3 bucket. The container configuration uses the `samson-elt` AWS profile and `ca-central-1` region.
- A Snowflake account, role, warehouse, and the required database/schema permissions.
- A configured Snowflake external stage named `my_s3_stage` pointing at the expected bucket/prefix.
- A dbt profile named `elt_project` in `~/.dbt/profiles.yml`.

## Configuration

Create `~/.dbt/profiles.yml` with the account-specific values for your Snowflake environment. Keep credentials out of the repository.

```yaml
elt_project:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: <SNOWFLAKE_ACCOUNT>
      user: <SNOWFLAKE_USER>
      password: <SNOWFLAKE_PASSWORD>
      role: <SNOWFLAKE_ROLE>
      database: <RAW_DATABASE>
      warehouse: <WAREHOUSE>
      schema: <RAW_SCHEMA>
      threads: 4
```

Set the dbt source in `elt_project/models/example/schema.yml` to the database and schema in which `RAW_GITHUB_EVENTS` is available. If your Snowflake account uses key-pair or another supported authentication method, configure the corresponding dbt profile fields rather than storing a password.

For AWS, configure the `samson-elt` profile locally (or use another credential provider and set `AWS_PROFILE` accordingly). `S3_BUCKET_NAME` is optional; when omitted, the code uses its default bucket.

## Run locally

Create an isolated Python environment and install the pinned dependencies:

```shell
python3.14 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Configure the AWS profile and start a one-off flow run:

```shell
export AWS_PROFILE=samson-elt
export AWS_DEFAULT_REGION=ca-central-1
# Optional: export S3_BUCKET_NAME=your-bucket
python main.py
```

Running `python main.py` starts the flow immediately; it does not wait for the Monday schedule. The schedule is applied through the Prefect deployment.

## Run with Docker Compose

The Compose stack starts Prefect Server, the ELT worker, and Metabase. Prefect UI and Metabase are bound to localhost (`127.0.0.1`) on ports `4200` and `3000` respectively.

Ensure `~/.aws` contains the `samson-elt` profile and `~/.dbt/profiles.yml` contains the profile described above. Compose mounts both directories read-only into the worker. Set `S3_BUCKET_NAME` in the shell or a Compose `.env` file to override the default bucket, then start the services:

```shell
docker compose up --build -d
```

The worker creates the `elt-pool` process work pool, deploys the flow from `prefect.yaml`, and starts polling for scheduled work. Open `http://localhost:4200/deployments` to inspect the deployment or trigger a manual run. Metabase is an auxiliary service, not a pipeline step; it is available at `http://localhost:3000` for you to configure through its UI.

View worker output and stop the stack with:

```shell
docker compose logs -f elt
docker compose down
```

Stopping with `docker compose down` preserves the named Prefect and Metabase data volumes. Add `-v` only if you explicitly intend to delete those volumes and their data.

## Tests and CI

Run the local checks with:

```shell
ruff check .
python -m pytest
```

The extraction tests mock GH Archive responses; they do not contact AWS or Snowflake. The GitHub Actions workflow runs Ruff and pytest for pushes and pull requests targeting `main`. A separate dbt build runs only on pushes to `main`: it assumes an AWS IAM role using GitHub OIDC (`AWS_ROLE_ARN` repository variable) and uses Snowflake credentials stored as repository secrets. Branch protection and required status checks must be configured separately in GitHub settings.

## Repository layout

```text
.
├── .github/workflows/gitact.yml       # Lint, unit tests, and main-branch dbt build
├── main.py                            # Prefect tasks, flows, and direct entry point
├── extract_data.py                    # GH Archive download and Parquet creation
├── test_extract_data.py               # Extraction unit tests
├── dump_in_aws_s3_bucket.py            # S3 upload
├── set_up_snowflake.py                 # Snowflake staging and event merge
├── prefect.yaml                       # Deployment and schedule
├── docker-compose.yaml                # Prefect, worker, and Metabase services
├── Dockerfile                         # Python worker image
├── requirements.txt                   # Pinned Python dependencies
└── elt_project/
    ├── dbt_project.yml
    └── models/example/
        ├── unnested_table.sql          # Repository-level transformation
        └── schema.yml                  # Source definition and data tests
```

## Security and operations

- Use least-privilege AWS and Snowflake identities. The Compose worker mounts `~/.aws` and `~/.dbt` read-only, but the worker can still read those credentials.
- Keep `profiles.yml`, AWS credentials, and GitHub secrets out of source control. The local-only port bindings reduce network exposure but do not replace authentication or host security controls.
- The pipeline depends on GH Archive availability, S3 access, Snowflake connectivity, and a correctly configured external stage and dbt source. Use the Prefect UI to inspect run state. The application's file logger writes to `app.log` beside `main.py` (inside the container at `/home/ubuntu/ELT/app.log` when using Compose); the file is not mounted to the host.
- The extraction stages compressed files and NDJSON on disk before writing Parquet. Ensure the temporary filesystem has enough free space for the selected window.

## License

This project is distributed under the MIT License; see [`LICENSE`](LICENSE).