import json

import boto3
import clearskies
import pytest
from clearskies import columns

from clearskies_aws.actions import SNS
from clearskies_aws.contexts import LambdaSns

from . import actions_bug


@pytest.fixture
def topic_to_lambda(unique, capture_lambda):
    sns = boto3.client("sns")
    topic_arn = sns.create_topic(Name=unique("orders"))["TopicArn"]
    boto3.client("lambda").add_permission(
        FunctionName=capture_lambda.name,
        StatementId=unique("sns"),
        Action="lambda:InvokeFunction",
        Principal="sns.amazonaws.com",
        SourceArn=topic_arn,
    )
    sns.subscribe(TopicArn=topic_arn, Protocol="lambda", Endpoint=capture_lambda.arn)
    return topic_arn


@actions_bug
def test_action_publishes(run, topic_to_lambda, capture_lambda):
    class Order(clearskies.Model):
        id_column_name = "id"
        backend = clearskies.backends.MemoryBackend()
        id = columns.Uuid()
        name = columns.String(on_change_save_finished=[SNS(topic=topic_to_lambda)])

    run(lambda orders: orders.create({"name": "bob"}) and None, [Order])

    assert json.loads(capture_lambda.next_event()["Records"][0]["Sns"]["Message"])["name"] == "bob"


def test_context_with_a_real_event(topic_to_lambda, capture_lambda):
    """Topic -> Lambda subscription -> LambdaSns."""
    boto3.client("sns").publish(TopicArn=topic_to_lambda, Message=json.dumps({"name": "bob"}), Subject="Order")
    event = capture_lambda.next_event()

    received = {}

    def handler(request_data, topic_arn, message_id, subject):
        received.update(request_data=request_data, topic_arn=topic_arn, message_id=message_id, subject=subject)

    LambdaSns(clearskies.endpoints.Callable(handler, request_methods=["POST"]))(event, {}, request_method="POST")

    assert received == {
        "request_data": {"name": "bob"},
        "topic_arn": topic_to_lambda,
        "message_id": event["Records"][0]["Sns"]["MessageId"],
        "subject": "Order",
    }
