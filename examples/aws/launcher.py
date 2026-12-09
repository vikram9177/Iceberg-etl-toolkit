"""Start one Standard Step Functions execution per caller-supplied batch ID."""

import json
import os
import re

import boto3
from botocore.config import Config

sfn = boto3.client(
    "stepfunctions", config=Config(retries={"mode": "standard", "total_max_attempts": 4})
)


def handler(event, _context):
    batch_id = event.get("batch_id") if isinstance(event, dict) else None
    if not isinstance(batch_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", batch_id):
        raise ValueError("batch_id must contain 1–80 letters, digits, hyphens or underscores")
    try:
        response = sfn.start_execution(
            stateMachineArn=os.environ["STATE_MACHINE_ARN"],
            name=batch_id,
            input=json.dumps({"batch_id": batch_id}, separators=(",", ":")),
        )
    except sfn.exceptions.ExecutionAlreadyExists:
        machine = os.environ["STATE_MACHINE_ARN"].split(":")
        machine[5] = "execution"
        return {"executionArn": ":".join([*machine, batch_id]), "alreadyExists": True}
    return {"executionArn": response["executionArn"]}
