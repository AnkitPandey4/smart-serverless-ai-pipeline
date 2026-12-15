import json
import os
import re
import uuid
import boto3

s3 = boto3.client("s3")
RAW_BUCKET = os.environ["RAW_BUCKET"]
MAX_FILE_BYTES = int(os.environ.get("MAX_FILE_BYTES", "10485760"))
ALLOWED_EXTS = {".txt", ".md", ".pdf"}


def _resp(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body),
    }


def lambda_handler(event, context):
    try:
        payload = json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return _resp(400, {"error": "Invalid JSON body"})

    filename = os.path.basename(str(payload.get("filename", "")).strip())
    user_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(payload.get("user_id", "demo"))) or "demo"
    size_bytes = payload.get("size_bytes", 0)

    if not filename:
        return _resp(400, {"error": "filename is required"})

    _, ext = os.path.splitext(filename.lower())
    if ext not in ALLOWED_EXTS:
        return _resp(400, {"error": f"Unsupported file type '{ext}'. Allowed: {sorted(ALLOWED_EXTS)}"})

    if not isinstance(size_bytes, int) or size_bytes <= 0 or size_bytes > MAX_FILE_BYTES:
        return _resp(400, {"error": f"size_bytes must be between 1 and {MAX_FILE_BYTES} bytes"})

    safe_name = re.sub(r"[^a-zA-Z0-9._-]", "_", filename)
    doc_id = uuid.uuid4().hex[:12]
    s3_key = f"uploads/{user_id}/{doc_id}__{safe_name}"

    upload_url = s3.generate_presigned_url(
        ClientMethod="put_object",
        Params={"Bucket": RAW_BUCKET, "Key": s3_key},
        ExpiresIn=60,
    )

    return _resp(200, {
        "doc_id": doc_id,
        "user_id": user_id,
        "s3_key": s3_key,
        "upload_url": upload_url,
        "expires_in_seconds": 60,
    })
