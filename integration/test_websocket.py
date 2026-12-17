import json
import os
import ssl

import boto3
import botocore.exceptions
import clearskies
import pytest
import websocket
from clearskies import columns

from clearskies_aws.contexts import LambdaApiGatewayWebSocket
from clearskies_aws.models import WebSocketConnectionModel


class Connection(WebSocketConnectionModel):
    backend = clearskies.backends.MemoryBackend()
    connection_id = columns.String()
    name = columns.String()


@pytest.fixture
def websocket_api(unique, capture_lambda):
    apigateway = boto3.client("apigatewayv2")
    api = apigateway.create_api(
        Name=unique("chat"), ProtocolType="WEBSOCKET", RouteSelectionExpression="$request.body.action"
    )
    integration_id = apigateway.create_integration(
        ApiId=api["ApiId"], IntegrationType="AWS_PROXY", IntegrationUri=capture_lambda.arn
    )["IntegrationId"]
    for route_key in ["$connect", "$default", "$disconnect"]:
        apigateway.create_route(ApiId=api["ApiId"], RouteKey=route_key, Target=f"integrations/{integration_id}")
    apigateway.create_stage(ApiId=api["ApiId"], StageName="test", AutoDeploy=True)
    return api


@pytest.fixture
def connected(websocket_api, capture_lambda):
    """Open a real connection, and return the client with the CONNECT and MESSAGE events the Lambda received."""
    client = websocket.create_connection(
        f"{websocket_api['ApiEndpoint']}/test",
        sslopt={"ca_certs": os.environ["AWS_CA_BUNDLE"], "cert_reqs": ssl.CERT_REQUIRED},
        timeout=10,
    )

    def for_this_api(event_type):
        return lambda e: (
            e.get("requestContext", {}).get("apiId") == websocket_api["ApiId"]
            and e["requestContext"].get("eventType") == event_type
        )

    connect_event = capture_lambda.next_event(for_this_api("CONNECT"))
    client.send(json.dumps({"action": "hello", "name": "erin"}))
    message_event = capture_lambda.next_event(for_this_api("MESSAGE"))
    yield client, connect_event, message_event
    client.close()


def run_websocket(handler, event):
    return LambdaApiGatewayWebSocket(clearskies.endpoints.Callable(handler), classes=[Connection])(event, {})


def test_context_with_a_real_connection(connected):
    """WebSocket API -> Lambda -> LambdaApiGatewayWebSocket."""
    _, connect_event, message_event = connected
    clearskies.backends.MemoryBackend.clear_table_cache()
    seen = {}

    def on_connect(connection_id, event_type, connections: Connection):
        seen["connect"] = event_type
        connections.create({"connection_id": connection_id})

    def on_message(connection_id, route_key, request_data, connections: Connection):
        seen["message"] = route_key
        connections.find(f"connection_id={connection_id}").save({"name": request_data["name"]})
        seen["name"] = connections.find(f"connection_id={connection_id}").name

    run_websocket(on_connect, connect_event)
    run_websocket(on_message, message_event)

    assert seen == {"connect": "CONNECT", "message": "$default", "name": "erin"}


@pytest.mark.xfail(
    strict=True,
    raises=botocore.exceptions.ClientError,
    reason="the emulator's domainName is 127.0.0.1:<port>, not *.amazonaws.com, so send() leaves out the stage",
)
def test_model_sends_to_a_real_connection(connected):
    client, _, message_event = connected

    def on_message(connection_id, request_data, connections: Connection):
        connections.create({"connection_id": connection_id}).send({"hello": request_data["name"]})

    run_websocket(on_message, message_event)

    assert json.loads(client.recv()) == {"hello": "erin"}
