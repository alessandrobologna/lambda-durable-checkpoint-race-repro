"""Durable function that triggers the checkpoint race window."""

from __future__ import annotations

import json
import time
import boto3
from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.config import Duration, MapConfig

lambda_client = boto3.client("lambda")


def _wait_item(child_context: DurableContext, item: dict, index: int, _items):
    wait_seconds = int(item["wait_seconds"])
    child_context.wait(duration=Duration.from_seconds(wait_seconds), name=f"wait-{index}")
    return {"index": index, "wait_seconds": wait_seconds}


@durable_execution(boto3_client=lambda_client)  # type: ignore[arg-type]
def handler(event: dict, context: DurableContext):
    print(json.dumps({"durable_execution_arn": context.state.durable_execution_arn}))

    count = int(event.get("count", 200))
    concurrency = int(event.get("concurrency", count))
    wait_seconds = int(event.get("wait_seconds", 1))

    items = [{"wait_seconds": wait_seconds} for _ in range(count)]

    start = time.time()
    result = context.map(
        items,
        _wait_item,
        name="wait-map",
        config=MapConfig(max_concurrency=concurrency),
    )
    elapsed_ms = round((time.time() - start) * 1000, 2)

    summary = {
        "count": count,
        "concurrency": concurrency,
        "wait_seconds": wait_seconds,
        "elapsed_ms": elapsed_ms,
        "map_status": result.status.value,
        "success_count": result.success_count,
        "failure_count": result.failure_count,
        "completion_reason": result.completion_reason.value,
    }

    print(json.dumps({"repro_summary": summary}))
    return summary
