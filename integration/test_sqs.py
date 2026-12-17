import json
import time

import boto3
import clearskies
from clearskies import columns

import clearskies_aws
from clearskies_aws.actions import SQS
from clearskies_aws.backends import SqsBackend
from clearskies_aws.contexts import LambdaSqsStandard

from . import actions_bug


def create_queue(name: str, **attributes) -> tuple[str, str]:
    sqs = boto3.client("sqs")
    queue_url = sqs.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    return queue_url, queue_arn


def receive_one(queue_url: str, **kwargs) -> dict:
    return boto3.client("sqs").receive_message(QueueUrl=queue_url, WaitTimeSeconds=10, **kwargs)["Messages"][0]


def test_backend_sends_messages(run, unique):
    queue_url, _ = create_queue(unique("messages"))

    class Message(clearskies.Model):
        id_column_name = "id"
        backend = SqsBackend()
        id = columns.Uuid()
        text = columns.String()

        @classmethod
        def destination_name(cls) -> str:
            return queue_url

    run(lambda messages: messages.create({"text": "hello"}) and None, [Message])

    assert json.loads(receive_one(queue_url)["Body"])["text"] == "hello"


@actions_bug
def test_action_sends_messages(run, unique):
    queue_url, _ = create_queue(unique("orders"))

    class Order(clearskies.Model):
        id_column_name = "id"
        backend = clearskies.backends.MemoryBackend()
        id = columns.Uuid()
        name = columns.String(on_change_save_finished=[SQS(queue_url=queue_url)])

    run(lambda orders: orders.create({"name": "alice"}) and None, [Order])

    assert json.loads(receive_one(queue_url)["Body"])["name"] == "alice"


def test_context_retry_with_a_real_event(unique, capture_lambda):
    """Queue -> Lambda event source mapping -> LambdaSqsStandard, which asks SQS to retry the message."""
    lambda_client = boto3.client("lambda")
    # Long enough that the message stays hidden until the context changes its visibility.
    queue_url, queue_arn = create_queue(unique("orders"), VisibilityTimeout="300")
    boto3.client("sqs").send_message(QueueUrl=queue_url, MessageBody=json.dumps({"name": "alice"}))

    mapping = lambda_client.create_event_source_mapping(
        FunctionName=capture_lambda.arn,
        EventSourceArn=queue_arn,
        BatchSize=1,
        FunctionResponseTypes=["ReportBatchItemFailures"],
    )["UUID"]
    event = capture_lambda.next_event()
    lambda_client.delete_event_source_mapping(UUID=mapping)
    for _ in range(50):
        if all(m["UUID"] != mapping for m in lambda_client.list_event_source_mappings()["EventSourceMappings"]):
            break
        time.sleep(0.2)

    received = {}

    def handler(request_data, sqs_retry):
        received.update(request_data)
        sqs_retry.retry_later("not ready", delay=1)

    result = LambdaSqsStandard(clearskies.endpoints.Callable(handler), modules=[clearskies_aws])(event, {})

    record = event["Records"][0]
    assert received == {"name": "alice"}
    assert result == {"batchItemFailures": [{"itemIdentifier": record["messageId"]}]}
    # The context shortened the visibility timeout through the queue URL it derived from the event,
    # so the message comes back long before the queue's own 300 seconds.
    redelivered = receive_one(queue_url, MessageSystemAttributeNames=["ApproximateReceiveCount"])
    assert redelivered["MessageId"] == record["messageId"]
    assert redelivered["Attributes"]["ApproximateReceiveCount"] == "2"
