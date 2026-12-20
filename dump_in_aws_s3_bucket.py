import io
import logging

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
    multipart_chunksize= 1 * 1024 * 1024,
    multipart_threshold= 16 * 1024 * 1024,
    max_concurrency=5,
    use_threads=True
    )

def send_to_bucket(file: io.BytesIO | None):

    if file is not None:
        try:
            client = boto3.client("s3")
            logger.info("Sending file to bucket")
            client.upload_fileobj(Fileobj=file, Bucket="elt-github-623955527676-ca-central-1-an", Key="elt/raw/github.parquet", Config=config)
            logger.info('done uploading file to bucket')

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
