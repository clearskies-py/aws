import json
import time
import uuid

import boto3
import clearskies
import pytest
from clearskies import columns

from clearskies_aws.actions import AssumeRole
from clearskies_aws.backends import DynamodbBackend, SqsBackend
from clearskies_aws.models import DynamodbModel
from clearskies_aws.secrets import ParameterStore, SecretsManager

# Emulator state lives as long as the process, so names are unique per test run.
RUN_ID = uuid.uuid4().hex[:8]


def run(to_call, classes=()):
    status, response, _ = clearskies.contexts.Context(clearskies.endpoints.Callable(to_call), classes=list(classes))()
    assert status == 200, response
    return response["data"]


class User(DynamodbModel):
    id_column_name = "id"
    backend = DynamodbBackend()
    id = columns.Uuid()
    name = columns.String()
    age = columns.Integer()

    @classmethod
    def destination_name(cls) -> str:
        return f"users-{RUN_ID}"


@pytest.fixture(scope="module")
def users_table():
    dynamodb = boto3.client("dynamodb")
    dynamodb.create_table(
        TableName=User.destination_name(),
        AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    for _ in range(30):
        if dynamodb.describe_table(TableName=User.destination_name())["Table"]["TableStatus"] == "ACTIVE":
            break
        time.sleep(0.2)
    yield
    dynamodb.delete_table(TableName=User.destination_name())


def test_dynamodb_backend_crud(users_table):
    def crud(users: User):
        user = users.create({"name": "alice", "age": 20})
        users.find(f"id={user.id}").save({"name": "bob"})
        reread = users.find(f"id={user.id}")
        result = {"name": reread.name, "age": reread.age, "listed": [u.id for u in users.where("name=bob")]}
        reread.delete()
        result["exists_after_delete"] = bool(users.find(f"id={user.id}"))
        result["id"] = user.id
        return result

    data = run(crud, [User])
    assert data["name"] == "bob"
    assert data["age"] == 20
    assert data["listed"] == [data["id"]]
    assert data["exists_after_delete"] is False


def test_parameter_store():
    prefix = f"/integration/{uuid.uuid4()}"

    def parameters(parameter_store: ParameterStore):
        parameter_store.update(f"{prefix}/db", json.dumps({"password": "REPLACE_ME"}))
        result = {
            "value": parameter_store.get(f"{prefix}/db", json_path="password"),
            "listed": parameter_store.list_by_path(prefix),
            "deleted": parameter_store.delete(f"{prefix}/db"),
            "deleted_again": parameter_store.delete(f"{prefix}/db"),
            "missing": parameter_store.get(f"{prefix}/db", silent_if_not_found=True),
        }
        try:
            parameter_store.get(f"{prefix}/db")
        except clearskies.exceptions.NotFound:
            result["not_found_raised"] = True
        return result

    assert run(parameters, [ParameterStore]) == {
        "value": "REPLACE_ME",
        "listed": [f"{prefix}/db"],
        "deleted": True,
        "deleted_again": False,
        "missing": None,
        "not_found_raised": True,
    }


def test_secrets_manager():
    secret_id = f"integration/{uuid.uuid4()}"

    def secrets(secrets_manager: SecretsManager):
        secrets_manager.create(secret_id, "first")
        first = secrets_manager.get(secret_id)
        secrets_manager.upsert(secret_id, "second")
        second = secrets_manager.get(secret_id)
        secrets_manager.delete(secret_id, force_delete=True)
        return {"first": first, "second": second}

    assert run(secrets, [SecretsManager]) == {"first": "first", "second": "second"}


def test_assume_role_and_chain():
    # The emulator issues real STS credentials and evaluates the trust policy, but not the way AWS
    # does, so this checks the credential flow (and chaining), not that access is locked down.
    iam = boto3.client("iam")
    trust = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::000000000000:root"}, "Action": "sts:AssumeRole"}
            ],
        }
    )
    first_arn = iam.create_role(RoleName=f"first-{RUN_ID}", AssumeRolePolicyDocument=trust)["Role"]["Arn"]
    second_arn = iam.create_role(RoleName=f"second-{RUN_ID}", AssumeRolePolicyDocument=trust)["Role"]["Arn"]

    first = AssumeRole(role_arn=first_arn, external_id="12345")
    second = AssumeRole(role_arn=second_arn, role_session_name="chained", source=first)

    first_identity = first(boto3).client("sts").get_caller_identity()["Arn"]
    second_identity = second(boto3).client("sts").get_caller_identity()["Arn"]

    assert first_identity.endswith(f":assumed-role/first-{RUN_ID}/clearkies-aws")
    assert second_identity.endswith(f":assumed-role/second-{RUN_ID}/chained")


def test_sqs_backend():
    sqs = boto3.client("sqs")
    queue_url = sqs.create_queue(QueueName=f"integration-{uuid.uuid4()}")["QueueUrl"]

    class Message(clearskies.Model):
        id_column_name = "id"
        backend = SqsBackend()
        id = columns.Uuid()
        text = columns.String()

        @classmethod
        def destination_name(cls) -> str:
            return queue_url

    run(lambda messages: messages.create({"text": "hello"}) and None, [Message])

    received = sqs.receive_message(QueueUrl=queue_url, WaitTimeSeconds=1)["Messages"]
    assert json.loads(received[0]["Body"])["text"] == "hello"
    sqs.delete_queue(QueueUrl=queue_url)
