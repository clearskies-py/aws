import json
import uuid

import boto3
import clearskies

from clearskies_aws.contexts import LambdaInvoke
from clearskies_aws.endpoints import SecretsManagerRotation
from clearskies_aws.secrets import ParameterStore, SecretsManager
from clearskies_aws.secrets.cache_storage import ParameterStoreCache


def test_parameter_store(run):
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


def test_secrets_manager(run):
    secret_id = f"integration/{uuid.uuid4()}"

    def secrets(secrets_manager: SecretsManager):
        secrets_manager.create(secret_id, "first")
        first = secrets_manager.get(secret_id)
        secrets_manager.upsert(secret_id, "second")
        second = secrets_manager.get(secret_id)
        secrets_manager.delete(secret_id, force_delete=True)
        return {"first": first, "second": second}

    assert run(secrets, [SecretsManager]) == {"first": "first", "second": "second"}


def test_parameter_store_cache(run):
    cache = ParameterStoreCache(prefix=f"/integration/{uuid.uuid4()}", allow_cleanup=True)

    def cached(cache: ParameterStoreCache):
        cache.set("/db/password", "REPLACE_ME")
        cache.set("api-key", "REPLACE_ME_TOO")
        result = {"value": cache.get("/db/password"), "missing": cache.get("/nope")}
        cache.delete("api-key")
        result["deleted"] = cache.get("api-key")
        cache.clear()
        result["cleared"] = cache.get("/db/password")
        return result

    assert run(cached, [ParameterStore], bindings={"cache": cache}) == {
        "value": "REPLACE_ME",
        "missing": None,
        "deleted": None,
        "cleared": None,
    }


def test_rotation_with_real_events(capture_lambda):
    """Secrets Manager rotation -> Lambda -> LambdaInvoke + SecretsManagerRotation, one step at a time."""
    secretsmanager = boto3.client("secretsmanager")
    arn = secretsmanager.create_secret(
        Name=f"integration/{uuid.uuid4()}", SecretString=json.dumps({"username": "alice", "password": "old"})
    )["ARN"]
    secretsmanager.rotate_secret(
        SecretId=arn, RotationLambdaARN=capture_lambda.arn, RotationRules={"AutomaticallyAfterDays": 30}
    )
    steps = ["createSecret", "setSecret", "testSecret", "finishSecret"]
    events = [capture_lambda.next_event(lambda event: event.get("SecretId") == arn) for _ in steps]
    events.sort(key=lambda event: steps.index(event["Step"]))
    assert [event["Step"] for event in events] == steps

    seen = []
    application = LambdaInvoke(
        SecretsManagerRotation(
            create_secret=lambda current_secret_data: {**current_secret_data, "password": "new"},
            set_secret=lambda pending_secret_data: seen.append(("set", pending_secret_data["password"])),
            test_secret=lambda pending_secret_data: seen.append(("test", pending_secret_data["password"])),
        )
    )
    for event in events:
        application(event, {})

    assert seen == [("set", "new"), ("test", "new")]
    current = json.loads(secretsmanager.get_secret_value(SecretId=arn)["SecretString"])
    assert current == {"username": "alice", "password": "new"}
    secretsmanager.delete_secret(SecretId=arn, ForceDeleteWithoutRecovery=True)
