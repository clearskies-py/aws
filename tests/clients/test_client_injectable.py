import clearskies

import clearskies_aws
from clearskies_aws.backends import DynamodbBackend


class FakeBoto3:
    def client(self, service_name, region_name=None, **kwargs):
        return f"{service_name}-{region_name}"


class EastModel(clearskies_aws.models.DynamodbModel):
    id_column_name = "id"
    backend = DynamodbBackend(aws_region="us-east-1")
    id = clearskies.columns.String()


class WestModel(clearskies_aws.models.DynamodbModel):
    id_column_name = "id"
    backend = DynamodbBackend(aws_region="eu-west-1")
    id = clearskies.columns.String()


def test_backends_of_the_same_class_get_their_own_client():
    def handler(east_model: EastModel, west_model: WestModel):
        return [east_model.backend.dynamodb, west_model.backend.dynamodb]

    context = clearskies.contexts.Context(
        clearskies.endpoints.Callable(handler),
        classes=[EastModel, WestModel],
        bindings={"boto3": FakeBoto3()},
        modules=[clearskies_aws],
    )
    _, response, _ = context()
    assert response["data"] == ["dynamodb-us-east-1", "dynamodb-eu-west-1"]
