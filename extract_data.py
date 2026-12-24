import gzip
import logging
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import polars as pl

logger = logging.getLogger(f"elt.{__name__}")


def retrieve_data(start_date: datetime, end_date: datetime) -> Path | None:
    delta = timedelta(hours=1)

    ndjson_path = None
    parquet_path = None

    try:
        with tempfile.NamedTemporaryFile(mode="wb", suffix=".ndjson", delete=False) as ndjson_file:
            ndjson_path = Path(ndjson_file.name)
            with httpx.Client(timeout=15.0) as client:
                current_date = start_date

                while current_date < end_date:
                    date_part = current_date.strftime("%Y-%m-%d")
                    hour_part = current_date.hour
                    url = f"https://data.gharchive.org/{date_part}-{hour_part}.json.gz"
                    logger.info("Downloading: %s", url)

                    with tempfile.NamedTemporaryFile(suffix=".json.gz", delete=False) as compressed_file:
                        compressed_path = Path(compressed_file.name)

                    try:
                        with client.stream("GET", url) as response:
                            response.raise_for_status()
                            with compressed_path.open("wb") as downloaded_file:
                                for chunk in response.iter_raw(chunk_size=64 * 1024):
                                    downloaded_file.write(chunk)

                        with gzip.open(compressed_path, "rb") as gz:
                            last_byte = None
                            while chunk := gz.read(64 * 1024):
                                ndjson_file.write(chunk)
                                last_byte = chunk[-1]
                            if last_byte is not None and last_byte != ord("\n"):
                                ndjson_file.write(b"\n")

                    except httpx.HTTPStatusError as e:
                        if e.response.status_code != 404:
                            logger.exception("HTTP error downloading %s-%s:", date_part, hour_part)
                            raise
                        logger.warning("Skipping missing hour %s-%s: %s", date_part, hour_part, e)
                    except Exception:
                        logger.exception("Failed downloading or decompressing %s-%s:", date_part, hour_part)
                        raise
                    finally:
                        compressed_path.unlink(missing_ok=True)

                    current_date += delta

        if ndjson_path.stat().st_size == 0:
            logger.warning("No data retrieved between %s and %s", start_date, end_date)
            return None

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as parquet_file:
            parquet_path = Path(parquet_file.name)

        logger.info("Writing streamed Parquet output")
        pl.scan_ndjson(ndjson_path, infer_schema_length=None).sink_parquet(
            parquet_path,
            compression="snappy",
            engine="streaming",
        )
        logger.info("Parquet written to %s", parquet_path)
        return parquet_path

    except Exception:
        if parquet_path is not None:
            parquet_path.unlink(missing_ok=True)
        raise
    finally:
        if ndjson_path is not None:
            ndjson_path.unlink(missing_ok=True)
