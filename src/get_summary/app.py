import gzip
import json
import os
from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb")
s3 = boto3.client("s3")
TABLE_NAME = os.environ["TABLE_NAME"]
OUTPUT_BUCKET = os.environ["OUTPUT_BUCKET"]


def _json_default(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    return str(obj)


def _resp(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, default=_json_default),
    }


def lambda_handler(event, context):
    params = event.get("queryStringParameters") or {}
    user_id = (params.get("user_id") or "demo").strip()
    doc_id = (params.get("doc_id") or "").strip()
    include_full = (params.get("include_full") or "false").lower() == "true"

    table = dynamodb.Table(TABLE_NAME)
    res = table.query(
        KeyConditionExpression=Key("PK").eq(f"USER#{user_id}") & Key("SK").begins_with("DOC#"),
        ScanIndexForward=False,
        Limit=20,
    )
    items = res.get("Items", [])

    if doc_id:
        items = [i for i in items if i.get("doc_id") == doc_id]
        if not items:
            return _resp(404, {"error": "Document not found"})
        if include_full and items[0].get("s3_output_key"):
            obj = s3.get_object(Bucket=OUTPUT_BUCKET, Key=items[0]["s3_output_key"])
            full_data = json.loads(gzip.decompress(obj["Body"].read()).decode("utf-8"))
            items[0]["full_output"] = full_data

    return _resp(200, {"user_id": user_id, "count": len(items), "items": items})
