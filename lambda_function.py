import boto3
import logging
import os
import urllib.parse

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client('s3')

# Set this as an environment variable on the Lambda, e.g. "my-data-bucket"
RAW_PREFIX = "raw/"
ALLOWED_EXTENSIONS = (".csv", ".parquet")
MANDATORY_COLUMNS = ["order_id", "product", "quantity", "unit_price"]


def validate_file(bucket, key):
    """Basic validation: correct extension, and for CSV, mandatory header columns present."""
    if not key.lower().endswith(ALLOWED_EXTENSIONS):
        logger.error(f"Rejected file {key}: invalid extension")
        return False

    if key.lower().endswith(".csv"):
        try:
            obj = s3.get_object(Bucket=bucket, Key=key)
            raw_bytes = obj['Body'].read(4096)

            # Try common encodings in order - handles BOM (utf-8-sig) and
            # files that got re-saved by Excel/Sheets/mobile apps as
            # UTF-16 or Windows-1252 instead of plain UTF-8.
            first_line = None
            for encoding in ("utf-8-sig", "utf-8", "utf-16", "cp1252", "latin-1"):
                try:
                    first_line = raw_bytes.decode(encoding).splitlines()[0]
                    break
                except (UnicodeDecodeError, IndexError):
                    continue

            if first_line is None:
                logger.error(f"Rejected file {key}: could not decode header with any known encoding")
                return False

            header_cols = [c.strip().lower() for c in first_line.split(",")]
            missing = [c for c in MANDATORY_COLUMNS if c not in header_cols]
            if missing:
                logger.error(f"Rejected file {key}: missing columns {missing}. Found columns: {header_cols}")
                return False
        except Exception as e:
            logger.error(f"Error reading header for {key}: {e}")
            return False

    return True


def lambda_handler(event, context):
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = urllib.parse.unquote_plus(record['s3']['object']['key'])

        logger.info(f"Processing new upload: s3://{bucket}/{key}")

        if not validate_file(bucket, key):
            logger.warning(f"File {key} failed validation. Skipping copy.")
            continue

        filename = key.split("/")[-1]
        dest_key = f"{RAW_PREFIX}{filename}"

        try:
            s3.copy_object(
                Bucket=bucket,
                CopySource={'Bucket': bucket, 'Key': key},
                Key=dest_key
            )
            logger.info(f"Copied {key} -> {dest_key}")
        except Exception as e:
            logger.error(f"Failed to copy {key} to raw zone: {e}")
            raise e

    return {
        'statusCode': 200,
        'body': 'File(s) validated and copied to Raw zone successfully.'
    }
