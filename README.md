GitHub Events ELT Pipeline

An end-to-end ELT pipeline that extracts GitHub public events from GH Archive, loads them into AWS S3 then in Snowflake, and transforms them with dbt — orchestrated by Prefect, containerized with Docker Compose, and validated automatically via GitHub Actions CI/CD with keyless AWS OIDC authentication.
Built to run automatically every Monday at 8:00 AM (America/Toronto).

Architecture

GH Archive (JSON.gz)
→ Python + Polars (Extract)
→ AWS S3 (Raw Parquet)
→ Snowflake (RAW_GITHUB_EVENTS)
→ dbt (Transform & Test)
→ Snowflake (CLEANED_GITHUB_EVENT_TABLE)• Orchestration: Prefect 3.9.5 (EXTRACTING-LOADING-FLOW → DBT-TRANSFORMATION-FLOW as subflow)
• CI/CD & Security: GitHub Actions + Keyless AWS IAM OIDC + Branch Protection Rules (main)

Pipeline Steps

1. Extract (extract_data.py)
	• Downloads hourly GH Archive files for a given date range via httpx
	• Streams and decompresses .json.gz files in memory
	• Parses with Polars read_ndjson and concatenates all hours into one DataFrame
	• Writes to Parquet (Snappy compression) in an in-memory BytesIO buffer
2. Load to S3 (dump_in_aws_s3_bucket.py)
	• Uploads Parquet buffer to S3 using boto3 multipart upload
	• Bucket: elt-github-623955527676-ca-central-1-an
	• Key: elt/raw/github.parquet
	• TransferConfig: 1 MB chunk size, 16 MB multipart threshold, 5 concurrent threads
3. Load to Snowflake (set_up_snowflake.py)
	• Connects to Snowflake using credentials from ~/.dbt/profiles.yml
	• Uses database TEST_DATABASE, schema RAW
	• Creates table RAW_GITHUB_EVENTS if it doesn't exist
	• Executes COPY INTO from S3 Stage @S3_STAGE/raw/github.parquet using MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
4. Transform with dbt (elt_project/)
	• Model: unnested_table → CLEANED_GITHUB_EVENT_TABLE (materialized as a table)
	• Unnests the repo VARIANT column into repo_id (NUMBER(38,0)), name (STRING), and url (STRING) alongside created_at and public
	• Filters to WHERE public = TRUE and deduplicates to 1 row per repository using ROW_NUMBER() OVER (PARTITION BY repo_id ORDER BY created_at DESC) keeping rn = 1
	• Enforces unique and not_null data tests via schema.yml

Tech Stack


Layer	Tool
Orchestration
	Prefect 3
Extraction
	Python 3.14, httpx, Polars
Storage
	AWS S3, Parquet
Warehouse
	Snowflake
Transformation
	dbt (dbt-snowflake)
Containerization
	Docker, Docker Compose
CI/CD & Quality
	GitHub Actions, AWS IAM OIDC, Ruff


Project Structure

ELT/
├── .github/
│   └── workflows/
│       └── ci.yml                 # GitHub Actions CI (Ruff, AWS OIDC, isolated dbt build)
├── main.py                        # Prefect flows + tasks (entrypoint)
├── extract_data.py                # GH Archive → Parquet
├── dump_in_aws_s3_bucket.py       # Parquet → S3
├── set_up_snowflake.py            # S3 → Snowflake COPY INTO
├── prefect.yaml                   # Deployment + cron schedule
├── Dockerfile                     # Hardened non-root Python 3.14 image
├── docker-compose.yml             # Multi-container Prefect Server + Worker stack
├── requirements.txt               # Pinned dependencies (including dbt-snowflake & ruff)
├── elt_project/
│   ├── dbt_project.yml
│   └── models/
│       ├── unnested_table.sql
│       └── schema.yml
├── .dockerignore
├── .gitignore
├── .prefectignore
└── README.md
CI/CD, Testing & Branch Protection

Every push and Pull Request targeting main triggers .github/workflows/ci.yml (lint-and-dbt-build):
1. Automated Linting (Ruff): Runs ruff check . as a strict read-only gatekeeper enforcing PEP 8 import ordering, logging hygiene, and code quality.
2. Keyless AWS OIDC Authentication: Mints a short-lived OIDC JWT token (id-token: write) locked strictly to this repository's immutable GitHub ID—assuming a least-privilege AWS IAM Role with zero static AWS keys stored in GitHub.
3. Isolated Snowflake CI Schema (dbt build --target ci): Dynamically generates ~/.dbt/profiles.yml inside the runner from encrypted GitHub Secrets (SNOWFLAKE_*) and executes dbt deps, dbt debug, and dbt build inside a dedicated temp schema so production/dev tables remain untouched.
4. Protected main Branch: Branch protection rules require all changes to go through a Pull Request and pass lint-and-dbt-build before merging into main.

Running with Docker (Recommended)

The entire stack (Prefect Server + Prefect Worker + dbt + Snowflake connectors) is containerized with Docker Compose for reproducible, one-command execution.

Prerequisites

• Docker & Docker Compose installed
• Host credentials configured at ~/.aws (profile samson-etl) and ~/.dbt/profiles.yml

Start the Stack

docker compose up --build -dThis automatically:
1. Starts the Prefect 3 Server with health checks and persistent volume storage (prefect_data)
2. Creates the elt-pool process work pool and deploys EXTRACTING-LOADING-FLOW/elt-flow from prefect.yaml
3. Starts the Prefect Worker (elt) running as a non-root user (uid=1000) with read-only credential mounts (~/.aws and ~/.dbt)

Monitor & Trigger Runs

• Prefect UI: Open http://localhost:4200/deployments → select EXTRACTING-LOADING-FLOW/elt-flow → click Quick Run
• Inspect Pipeline Logs:docker compose exec elt cat /home/ubuntu/ELT/app.log
• Stop the Stack:docker compose down

Running Locally (Without Docker)


1. Install Dependencies

pip install -r requirements.txt
2. Configure dbt Profile (~/.dbt/profiles.yml)

elt_project:
target: dev
outputs:
dev:
type: snowflake
account: <YOUR_ACCOUNT>
user: <YOUR_USER>
password: <YOUR_PASSWORD>
role: <YOUR_ROLE>
database: TEST_DATABASE
warehouse: <YOUR_WAREHOUSE>
schema: RAW
threads: 4
3. Configure AWS CLI & Run

aws configure --profile samson-elt
python main.py
Error Handling & Reliability

• All Prefect tasks use retries=3 with backoff
• logger.exception() + raise pattern logs full tracebacks AND propagates failures to Prefect
• Graceful early exit if no data is retrieved from GH Archive
• CREATE TABLE IF NOT EXISTS prevents data loss on re-runs
• dbt executes as a subflow, ensuring transformations never run on stale data if Extract/Load fails

Author

Samson — Data Engineering & Cloud ELT Project
