import json
import uuid

import clearskies

from clearskies_aws.secrets import ParameterStore, SecretsManager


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
