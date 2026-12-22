"""Small AWS helpers: sessions per profile, SSM secrets, JSON state in S3."""

from __future__ import annotations

import json
from typing import Any

import boto3
from botocore.exceptions import ClientError


def session(profile: str | None, region: str) -> boto3.Session:
    """A boto3 session for a named profile, or the default credential chain."""
    return boto3.Session(profile_name=profile or None, region_name=region)


def get_ssm_secret(sess: boto3.Session, name: str) -> dict[str, Any] | str:
    """Read a (SecureString) parameter. Returns parsed JSON when the value is JSON."""
    value = sess.client("ssm").get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value  # e.g. a postgres:// URI


def read_json(sess: boto3.Session, bucket: str, key: str, default: Any) -> Any:
    try:
        body = sess.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as err:
        if err.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return default
        raise
    return json.loads(body)


def write_json(sess: boto3.Session, bucket: str, key: str, payload: Any) -> None:
    sess.client("s3").put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=2, default=str).encode(),
        ContentType="application/json",
    )
