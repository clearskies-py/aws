import json
import time

import boto3
import clearskies
import pytest
from clearskies import columns

from clearskies_aws.actions import StepFunction
from clearskies_aws.contexts import LambdaStepFunction

from . import actions_bug


@pytest.fixture
def state_machine_arn(unique, capture_lambda):
    definition = {
        "StartAt": "Capture",
        "States": {"Capture": {"Type": "Task", "Resource": capture_lambda.arn, "End": True}},
    }
    return boto3.client("stepfunctions").create_state_machine(
        name=unique("orders"), roleArn=capture_lambda.role_arn, definition=json.dumps(definition)
    )["stateMachineArn"]


def wait_for(execution_arn: str) -> str:
    stepfunctions = boto3.client("stepfunctions")
    for _ in range(50):
        status = stepfunctions.describe_execution(executionArn=execution_arn)["status"]
        if status != "RUNNING":
            return status
        time.sleep(0.2)
    return status


@actions_bug
def test_action_starts_an_execution(run, state_machine_arn, capture_lambda):
    class Order(clearskies.Model):
        id_column_name = "id"
        backend = clearskies.backends.MemoryBackend()
        id = columns.Uuid()
        name = columns.String(
            on_change_save_finished=[StepFunction(arn=state_machine_arn, column_to_store_execution_arn="execution_arn")]
        )
        execution_arn = columns.String()

    data = run(lambda orders: {"execution_arn": orders.create({"name": "carol"}).execution_arn}, [Order])

    assert wait_for(data["execution_arn"]) == "SUCCEEDED"
    assert capture_lambda.next_event()["name"] == "carol"


def test_context_with_a_real_event(state_machine_arn, capture_lambda):
    """State machine -> Lambda task -> LambdaStepFunction."""
    execution_arn = boto3.client("stepfunctions").start_execution(
        stateMachineArn=state_machine_arn, input=json.dumps({"name": "carol"})
    )["executionArn"]
    assert wait_for(execution_arn) == "SUCCEEDED"
    event = capture_lambda.next_event()

    application = LambdaStepFunction(
        clearskies.endpoints.Callable(lambda request_data: request_data, return_standard_response=False)
    )
    assert application(event, {}) == {"name": "carol"}
