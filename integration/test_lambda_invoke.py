import json

import boto3
import clearskies

from clearskies_aws.contexts import LambdaInvoke


def test_context_with_a_real_event(unique, capture_lambda):
    """Lambda Invoke -> LambdaInvoke."""
    marker = unique("invoke")
    boto3.client("lambda").invoke(FunctionName=capture_lambda.name, Payload=json.dumps({"marker": marker}))
    event = capture_lambda.next_event(lambda event: event.get("marker") == marker)

    application = LambdaInvoke(
        clearskies.endpoints.Callable(
            lambda request_data, invocation_type: {**request_data, "invocation_type": invocation_type},
            return_standard_response=False,
        )
    )
    assert application(event, {}) == {"marker": marker, "invocation_type": "direct"}
