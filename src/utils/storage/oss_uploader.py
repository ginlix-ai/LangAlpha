"""Alibaba Cloud OSS storage."""

import logging
import os
from datetime import timedelta

import alibabacloud_oss_v2 as oss
import alibabacloud_oss_v2.exceptions as oss_exceptions

from src.utils.mime import resolve_content_type
from src.utils.storage.key_prefix import full_key

# Configure logging
logger = logging.getLogger(__name__)


class OSSConfig:
    """OSS Configuration - all settings loaded from environment variables."""

    # Alibaba Cloud OSS Settings (from environment variables)
    REGION = os.getenv("OSS_REGION")
    ENDPOINT = os.getenv("OSS_ENDPOINT")
    BUCKET_NAME = os.getenv("OSS_BUCKET_NAME")

    # Upload constraints
    MAX_UPLOAD_SIZE = int(os.getenv("OSS_MAX_UPLOAD_SIZE", str(10 * 1024 * 1024)))  # 10MB default

    @classmethod
    def get_public_url_base(cls) -> str:
        """Get the public URL base for the bucket."""
        return f"https://{cls.BUCKET_NAME}.{cls.ENDPOINT}"


def get_oss_client() -> oss.Client:
    """Create and return a configured OSS client.

    Uses environment variables for authentication:
    - OSS_ACCESS_KEY_ID
    - OSS_ACCESS_KEY_SECRET

    Returns:
        oss.Client: Configured OSS client instance

    Raises:
        oss_exceptions.BaseError: If client creation fails
    """
    cfg = oss.config.load_default()
    # A signature takes the plain region id; OSS's own pages also write it with
    # the endpoint's prefix, and so did .env.example.
    cfg.region = (OSSConfig.REGION or "").removeprefix("oss-") or None
    cfg.endpoint = OSSConfig.ENDPOINT
    cfg.credentials_provider = oss.credentials.EnvironmentVariableCredentialsProvider()

    return oss.Client(cfg)


def _object_missing(error: Exception) -> bool:
    """Whether OSS answered that the object is not there. Any other 404, such
    as a missing bucket or the page of a wrong endpoint, is a fault in the
    settings. The client raises an OperationError around the ServiceError that
    says which."""
    if isinstance(error, oss_exceptions.OperationError):
        error = error.unwrap()
    return isinstance(error, oss_exceptions.ServiceError) and error.code == "NoSuchKey"


def upload_bytes(
    key: str,
    data: bytes,
    content_type: str | None = None,
    max_size: int | None = None,
) -> bool:
    """Upload raw bytes to OSS.

    ``max_size`` overrides ``OSS_MAX_UPLOAD_SIZE`` for this call, for callers
    whose own domain cap is larger than the shared default.
    """
    cap = OSSConfig.MAX_UPLOAD_SIZE if max_size is None else max_size
    if len(data) > cap:
        logger.error(f"Data too large: {len(data)} bytes > {cap} bytes limit")
        return False

    # Auto-detect content type from key extension if not provided
    if not content_type:
        content_type = resolve_content_type(key)

    try:
        client = get_oss_client()

        result = client.put_object(oss.PutObjectRequest(
            bucket=OSSConfig.BUCKET_NAME,
            key=full_key(key),
            body=data,
            content_type=content_type,
        ))

        logger.debug(f"Uploaded bytes to OSS as {key} (ContentType: {content_type}), status: {result.status_code}")
        return True

    except oss_exceptions.BaseError:
        logger.exception(f"OSS upload failed for {key}")
        return False
    except Exception:
        logger.exception(f"Unexpected error uploading {key}")
        return False


def _read(key: str, range_header: str | None = None) -> bytes | None:
    """An object's bytes, or ``None`` when it is missing or the read failed
    (logged)."""
    try:
        result = get_oss_client().get_object(oss.GetObjectRequest(
            bucket=OSSConfig.BUCKET_NAME,
            key=full_key(key),
            range_header=range_header,
        ))
        body = getattr(result, "body", None)
        if body is None:
            return None
        # The OSS SDK returns a streaming body that supports .read().
        data = body.read()
        return data if isinstance(data, bytes) else bytes(data)
    except Exception as e:
        if _object_missing(e):
            logger.debug(f"OSS object not found: {key}")
        else:
            logger.exception(f"OSS download failed for {key}")
        return None


def get_bytes_range(key: str, start: int, length: int) -> bytes | None:
    """Download ``length`` bytes of an object from offset ``start``.

    Same contract as the S3 ``get_bytes_range``: ``None`` on a missing object
    or any failure, ``b""`` for a zero length without a request.
    """
    if length <= 0:
        return b""
    return _read(key, f"bytes={start}-{start + length - 1}")


def get_bytes(key: str) -> bytes | None:
    """Download an object's raw bytes from OSS.

    Mirrors the S3 ``get_bytes`` contract: ``None`` on missing object or any
    failure (logged), bytes on success.
    """
    return _read(key)


def copy_object(src: str, dst: str, size: int) -> bool:
    """Copy ``src`` to ``dst`` inside the bucket, no bytes passing through
    here. One request, which OSS takes up to 1 GB: every object here came
    through the relay, whose ceiling is under that. Blocking; callers run it
    in a thread."""
    try:
        get_oss_client().copy_object(oss.CopyObjectRequest(
            bucket=OSSConfig.BUCKET_NAME,
            key=full_key(dst),
            source_bucket=OSSConfig.BUCKET_NAME,
            source_key=full_key(src),
        ))
        return True
    except Exception:
        logger.exception(f"OSS copy failed for {src} to {dst}")
        return False


def does_object_exist(key: str) -> bool:
    """Check if an object exists in the OSS bucket."""
    try:
        client = get_oss_client()
        client.head_object(oss.HeadObjectRequest(
            bucket=OSSConfig.BUCKET_NAME,
            key=full_key(key),
        ))
        return True

    except oss_exceptions.BaseError as e:
        if _object_missing(e):
            return False
        logger.error(f"Error checking object existence for {key}: {e}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error checking {key}: {e}")
        return False


def delete_object(key: str) -> bool:
    """Delete an object from the OSS bucket."""
    try:
        client = get_oss_client()

        result = client.delete_object(oss.DeleteObjectRequest(
            bucket=OSSConfig.BUCKET_NAME,
            key=full_key(key),
        ))

        logger.debug(f"Deleted {key} from OSS, status: {result.status_code}")
        return True

    except oss_exceptions.BaseError as e:
        logger.error(f"OSS deletion failed for {key}: {e}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error deleting {key}: {e}")
        return False


def get_public_url(key: str) -> str:
    """Get the public URL for an uploaded object.

    Note: This assumes the bucket has public-read ACL.
    For private buckets, use get_signed_url() instead.
    """
    return f"{OSSConfig.get_public_url_base()}/{full_key(key)}"


def get_signed_upload_url(
    key: str,
    *,
    sha256_hex: str,
    content_length: int,
    content_type: str,
    expires_in: int = 900,
) -> tuple[str, dict[str, str]] | None:
    """Unavailable on OSS: its presigner can bind Content-MD5 but not SHA-256.

    An MD5 condition does not tie the key to the bytes under a content-
    addressed key, so a direct upload here could not be trusted. Callers fall
    back to uploading through the server.
    """
    return None


def get_signed_url(
    key: str,
    expires_in: int = 3600,
    *,
    content_disposition: str | None = None,
    content_type: str | None = None,
    for_browser: bool = False,
) -> str | None:
    """Generate a signed URL for temporary access to a private object.

    ``expires_in`` is in seconds. ``None`` if generation fails.
    """
    try:
        client = get_oss_client()

        result = client.presign(oss.GetObjectRequest(
            bucket=OSSConfig.BUCKET_NAME,
            key=full_key(key),
            response_content_disposition=content_disposition,
            response_content_type=content_type,
        ), expires=timedelta(seconds=expires_in))

        return result.url

    except oss_exceptions.BaseError as e:
        logger.error(f"Failed to generate signed URL for {key}: {e}")
        return None
    except Exception as e:
        logger.error(f"Unexpected error generating signed URL for {key}: {e}")
        return None
