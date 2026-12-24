import logging
from datetime import datetime, timedelta
from pathlib import Path

from prefect import flow, task
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

from dump_in_aws_s3_bucket import send_to_bucket
from extract_data import retrieve_data
from set_up_snowflake import setting_up_snowflake

logger = logging.getLogger("elt")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    file_path = Path(__file__).resolve().parent / "app.log"

    file_handler = logging.FileHandler(str(file_path), mode="a", encoding="utf-8")

    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    file_handler.setFormatter(formatter)

    logger.addHandler(file_handler)

@task(retries=3, retry_delay_seconds=10)
def get_file(initial_date , final_date):
    logger.info("extraction step has started")
    return retrieve_data(start_date=initial_date, end_date=final_date)

@task(retries=3, retry_delay_seconds=10)
def uploading_file(parquet_file_path, bucket_key):
    logger.info("uploading step has started")
    return send_to_bucket(file=parquet_file_path, key=bucket_key)

@task(retries=3, retry_delay_seconds=10)
def snow_set_up(date):
    logger.info("snow set up step has started")
    return setting_up_snowflake(key=date)

@task(retries=3, retry_delay_seconds=30)
def execute_dbt_pipeline(project_dir: Path, profiles_dir: Path) -> None:
    settings = PrefectDbtSettings(
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )
    runner = PrefectDbtRunner(settings=settings, raise_on_failure=True)
    runner.invoke(["deps"])
    runner.invoke(["build"])

@flow(name="DBT-TRANSFORMATION-FLOW", log_prints=True)
def dbt_orchestration_flow( project_dir: Path | None = None, profiles_dir: Path | None = None, )-> None:
    project_dir = project_dir or (Path(__file__).resolve().parent / "elt_project")
    profiles_dir = profiles_dir or (Path.home() / ".dbt")
    logger.info(f"Starting dbt build for project at {project_dir}...")
    execute_dbt_pipeline(project_dir=project_dir, profiles_dir=profiles_dir)
    logger.info("dbt build completed successfully.")

@flow(name='EXTRACTING-LOADING-FLOW')
def main_flow() -> None:
    f_date = datetime.now() - timedelta(hours=1)
    i_date = f_date - timedelta(hours=3)
    str_date = f_date.strftime("%Y-%m-%d")

    path = get_file(initial_date=i_date, final_date=f_date)
    if path is None:
        logger.warning("No GH Archive data was available; skipping upload and downstream steps")
        return

    uploading_file(path, bucket_key=f"elt/raw/date={str_date}/github.parquet")

    snow_set_up(date=str_date)

    dbt_orchestration_flow(project_dir= Path(__file__).resolve().parent / 'elt_project', profiles_dir= Path.home() / ".dbt")


if __name__ == "__main__":
    main_flow()
