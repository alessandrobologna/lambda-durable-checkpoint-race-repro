# Checkpoint Race Reproduction

## Overview

This repository reproduces a race in Python durable checkpoint batching. The handler uses `context.map` with `context.wait` to generate many synchronous checkpoints under high concurrency. The function memory is set to 128 MB to increase contention.

The expected failure is a duplicate START error in the controller logs, followed by a stuck map and a timeout.

## Technical details

The Python SDK uses a double check pattern for operations that create synchronous checkpoints. The flow is:

1. Check current status
2. Create a START checkpoint
3. Check status again to detect synchronous completion

The checkpoint batching thread signals completion events before it adds new operations to `self.operations`. A waiting thread can resume after the completion event, then immediately run the second status check. If the new operation is not yet in `self.operations`, the second check can conclude that the START did not occur and attempt to create it again. The control plane rejects that duplicate START with an `InvalidParameterValueException`.

When the checkpoint thread throws, it stops processing future batches. Map items remain in STARTED, and the parent map does not complete. The invocation then times out.

## Relevant SDK code (line references)

The double check pattern is implemented in `OperationExecutor.process()`:

[`aws-durable-execution-sdk-python/src/aws_durable_execution_sdk_python/operation/base.py` (lines 167-173)](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/src/aws_durable_execution_sdk_python/operation/base.py#L167-L172)

```python
# Check 1: Entry (handles replay and existing checkpoints)
result = self.check_result_status()

# If checkpoint was created, verify checkpoint response for immediate status change
if not result.is_ready_to_execute and not result.has_checkpointed_result:
    result = self.check_result_status()
```

The checkpoint thread signals completion events before adding operations from the response:

[`aws-durable-execution-sdk-python/src/aws_durable_execution_sdk_python/state.py` (lines 616-629)](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/src/aws_durable_execution_sdk_python/state.py#L616-L629)

```python
# Signal completion for any synchronous operations
for queued_op in batch:
    if queued_op.completion_event is not None:
        queued_op.completion_event.set()

# Update local token for next iteration
current_checkpoint_token = output.checkpoint_token

# Fetch new operations from the API
self.fetch_paginated_operations(
    output.new_execution_state.operations,
    output.checkpoint_token,
    output.new_execution_state.next_marker,
)
```

## SDK usage check

The usage in `src/controller.py` matches the SDK documentation:

- `context.map(inputs, func, name, config)` with `MapConfig(max_concurrency=...)` follows the signature in `docs/core/map.md`.
- `context.wait(duration=Duration.from_seconds(n))` matches the usage in `docs/core/wait.md`.

### Sequence diagram

```mermaid
sequenceDiagram
    participant U as User thread
    participant C as Checkpoint thread
    participant B as Control plane

    U->>C: enqueue START checkpoint
    U->>U: wait on completion_event
    C->>B: checkpoint batch
    B-->>C: response with new operations
    C->>U: completion_event.set()
    Note over C: operations not added yet
    U->>U: double check status
    U->>B: create START again
    B-->>U: error duplicate START
    C->>C: background thread exits on error
```

### Impacted operations

The race can occur with wait operations under high concurrency. The wait implementation uses the same double check path as other synchronous operations.

## Prerequisites

- AWS SAM CLI
- AWS credentials with permission to deploy Lambda and IAM roles
- Python 3.14

## Deploy

```bash
sam build
sam deploy --guided --stack-name lambda-durable-checkpoint-race
```

## Run

Option A, use SAM:

```bash
sam remote invoke \
  --stack-name lambda-durable-checkpoint-race \
  --event-file events/repro.json \
  ReproFunction
```

Option B, use AWS CLI:

```bash
aws lambda invoke \
  --function-name lambda-durable-checkpoint-race-repro \
  --payload file://events/repro.json \
  --cli-binary-format raw-in-base64-out \
  out.json
```

The function name is `${StackName}-repro`. With the default `samconfig.toml`, this resolves to `lambda-durable-checkpoint-race-repro`.

## Observe

Check the controller logs in CloudWatch. A failed run usually shows a message similar to this:

```
InvalidParameterValueException: Cannot start a WAIT operation that already exists.
```

When this error appears, map items can remain in STARTED and the parent map does not complete.

## Example run and findings

This section records one run on 2026-01-04 in us-east-1.

Steps:

1. Build and deploy.
2. Invoke the function with `events/repro.json`.

Commands:

```bash
sam build
sam deploy --stack-name lambda-durable-checkpoint-race
```

```bash
sam remote invoke \
  --stack-name lambda-durable-checkpoint-race \
  --event-file events/repro.json \
  ReproFunction
```

Findings:

- The invoke did not return within 5 minutes.
- CloudWatch logs show `Cannot start a WAIT operation that already exists.`, followed by `Checkpoint batch processing failed`. Logs excerpts (with stack traces removed for brevity):

```json
{
    "timestamp": "2026-01-04T01:04:44Z",
    "level": "ERROR",
    "message": "Failed to checkpoint.",
    "logger": "aws_durable_execution_sdk_python.lambda_service",
    "stackTrace": [],
    "errorType": "InvalidParameterValueException",
    "errorMessage": "An error occurred (InvalidParameterValueException) when calling the CheckpointDurableExecution operation: Cannot start a WAIT operation that already exists.",
    "requestId": "91052c0c-09ad-4c5c-9520-87ab32e8c50f",
    "location": "/var/task/aws_durable_execution_sdk_python/lambda_service.py:checkpoint:977",
    "Error": {
        "Message": "Cannot start a WAIT operation that already exists.",
        "Code": "InvalidParameterValueException"
    },
    "ResponseMetadata": {
        "RequestId": "e8db0d67-c0fd-4dd3-9cd9-fc3bcc2be67a",
        "HTTPStatusCode": 400,
        "HTTPHeaders": {
            "date": "Sun, 04 Jan 2026 01:04:44 GMT",
            "content-type": "application/json",
            "content-length": "78",
            "connection": "keep-alive",
            "x-amzn-requestid": "e8db0d67-c0fd-4dd3-9cd9-fc3bcc2be67a",
            "x-amzn-errortype": "InvalidParameterValueException"
        },
        "RetryAttempts": 0
    }
}

{
    "timestamp": "2026-01-04T01:04:44Z",
    "level": "ERROR",
    "message": "Checkpoint batch processing failed",
    "logger": "aws_durable_execution_sdk_python.state",
    "stackTrace": [],
    "errorType": "CheckpointError",
    "errorMessage": "An error occurred (InvalidParameterValueException) when calling the CheckpointDurableExecution operation: Cannot start a WAIT operation that already exists.",
    "requestId": "91052c0c-09ad-4c5c-9520-87ab32e8c50f",
    "location": "/var/task/aws_durable_execution_sdk_python/state.py:checkpoint_batches_forever:633"
}
```


## Tunables

The input event controls concurrency and timing, can be modified in `events/repro.json` as needed to reproduce the race if these defaults do not work.

- `count`: Number of map items
- `concurrency`: Max concurrency for the map
- `wait_seconds`: Duration for each `context.wait`
