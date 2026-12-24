import logging
import os
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    EndpointConnectionError,
    NoCredentialsError,
    ParamValidationError,
    PartialCredentialsError,
    ProfileNotFound,
)

logger = logging.getLogger(f"elt.{__name__}")
config = TransferConfig(
    multipart_chunksize=8 * 1024 * 1024,
    multipart_threshold=16 * 1024 * 1024,
    max_concurrency=2,
    use_threads=True,
)


def send_to_bucket(file: Path | None, key: str):
    if file is not None:
        try:
            client = boto3.client("s3")
            logger.info("Sending file to bucket")
            client.upload_file(
                Filename=str(file),
                Bucket=os.getenv("S3_BUCKET_NAME", "elt-github-623955527676-ca-central-1-an"),
                Key=key,
                Config=config,
            )
            logger.info("Done uploading file to bucket")
            try:
                file.unlink(missing_ok=True)
            except OSError:
                logger.warning("Uploaded file but could not remove temporary file %s", file, exc_info=True)

        except ProfileNotFound:
            logger.exception("AWS profile not found:")
            raise

        except NoCredentialsError:
            logger.exception("No AWS credentials found:")
            raise

        except PartialCredentialsError:
            logger.exception("Incomplete credentials:")
            raise

        except EndpointConnectionError:
            logger.exception("Cannot connect to S3 endpoint:")
            raise

        except ParamValidationError:
            logger.exception("Bad parameters to S3:")
            raise

        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.exception(f"S3 ClientError [{error_code}]")
            raise

        except (ConnectionError, ConnectionClosedError, TimeoutError):
            logger.exception("Network failed during upload:")
            raise
    else:
        raise ValueError("Cannot upload None - no data retrieved")
