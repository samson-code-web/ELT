import logging
from argparse import Namespace
from pathlib import Path

import snowflake.connector as sf
from dbt.clients.yaml_helper import load_yaml_text
from dbt.config.profile import Profile
from dbt.config.renderer import ProfileRenderer
from dbt.flags import set_from_args

logger = logging.getLogger(f'elt.{__name__}')

def setting_up_snowflake(key: str | None):
    set_from_args(Namespace(), None)

    profiles_path = Path.home() / ".dbt" / "profiles.yml"

    raw_profiles = load_yaml_text(profiles_path.read_text(encoding="utf-8"))

    profile = Profile.from_raw_profiles(
        raw_profiles=raw_profiles,
        profile_name="elt_project",
        renderer=ProfileRenderer()
    )

    creds = profile.credentials

    with (
        sf.connect(
            user=creds.user,
            password=creds.password,
            account=creds.account,
            warehouse=creds.warehouse,
            database=creds.database,
            schema=creds.schema,
            role=creds.role,
            authenticator=creds.authenticator,
            enable_server_session_keep_alive_auto_detection=False,
        ) as conn, conn.cursor() as cursor,):
        cursor.execute(f"USE DATABASE {creds.database};")
        cursor.execute(f"USE SCHEMA {creds.schema};")

        logger.info("Creating RAW_GITHUB_EVENTS if it does not exist...")
        cursor.execute("""
                    CREATE TABLE IF NOT EXISTS RAW_GITHUB_EVENTS (
                        id VARCHAR,
                        type VARCHAR,
                        actor VARIANT,
                        repo VARIANT,
                        payload VARIANT,
                        public BOOLEAN,
                        created_at TIMESTAMP_NTZ,
                        org VARIANT
                    );
                """)

        logger.info("Loading Parquet into temporary staging table...")
        cursor.execute("CREATE TEMPORARY TABLE STG_RAW_GITHUB_EVENTS LIKE RAW_GITHUB_EVENTS;")
        cursor.execute(f"""
                    COPY INTO STG_RAW_GITHUB_EVENTS
                    FROM @my_s3_stage/date={key}/github.parquet
                    FILE_FORMAT = (TYPE = 'PARQUET')
                    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
                """)

        logger.info("Merging new events into RAW_GITHUB_EVENTS...")
        cursor.execute("""
                    MERGE INTO RAW_GITHUB_EVENTS AS target
                    USING (
                        SELECT *
                        FROM STG_RAW_GITHUB_EVENTS
                        QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY created_at DESC) = 1
                    ) AS source
                    ON target.id = source.id
                    WHEN NOT MATCHED THEN
                        INSERT (id, type, actor, repo, payload, public, created_at, org)
                        VALUES (source.id, source.type, source.actor, source.repo, source.payload, source.public, source.created_at, source.org);
                """)
        logger.info("Merge into RAW_GITHUB_EVENTS completed successfully")