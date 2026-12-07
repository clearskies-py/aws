from unittest.mock import MagicMock

import clearskies

import clearskies_aws
from clearskies_aws.models import WebSocketConnectionModel


class Connection(WebSocketConnectionModel):
    backend = clearskies.backends.MemoryBackend()


class GoneException(Exception):
    pass


def build_context(api_gateway):
    boto3 = MagicMock()
    boto3.client = MagicMock(return_value=api_gateway)
    api_gateway.exceptions.GoneException = GoneException

    def handler(connections: Connection):
        connection = connections.create({"connection_id": "connection-1"})
        connection.send({"hello": "world"})
        return len(connections)

    context = clearskies_aws.contexts.LambdaApiGatewayWebSocket(
        clearskies.endpoints.Callable(handler),
        classes=[Connection],
        bindings={"boto3": boto3},
    )
    return context, boto3


def event():
    return {
        "requestContext": {
            "routeKey": "$default",
            "connectionId": "connection-1",
            "domainName": "abc123.execute-api.us-east-1.amazonaws.com",
            "stage": "prod",
        },
    }


def test_send_posts_to_the_connection():
    clearskies.backends.MemoryBackend.clear_table_cache()
    api_gateway = MagicMock()
    context, boto3 = build_context(api_gateway)

    context(event(), {})

    boto3.client.assert_called_with(
        "apigatewaymanagementapi", endpoint_url="https://abc123.execute-api.us-east-1.amazonaws.com/prod"
    )
    api_gateway.post_to_connection.assert_called_once_with(Data=b'{"hello": "world"}', ConnectionId="connection-1")


def test_send_deletes_gone_connections():
    clearskies.backends.MemoryBackend.clear_table_cache()
    api_gateway = MagicMock()
    context, _ = build_context(api_gateway)
    api_gateway.post_to_connection.side_effect = GoneException()

    context(event(), {})

    assert 0 == len(context.build(Connection))
