from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from clearskies.configs import String
from clearskies.input_outputs import Headers

from clearskies_aws.input_outputs import lambda_input_output

if TYPE_CHECKING:
    from awslambdaric.lambda_context import LambdaContext


class LambdaApiGatewayWebSocket(lambda_input_output.LambdaInputOutput):
    """Api Gateway WebSocket specific Lambda input/output handler."""

    route_key = String(default="")
    connection_id = String(default="")

    def __init__(self, event: dict[str, Any], context: LambdaContext | dict[str, Any], url: str = ""):
        # Call parent constructor
        super().__init__(event, context)

        self.path = url

        # WebSocket specific initialization
        request_context = event.get("requestContext", {})

        # WebSocket uses route_key ($connect, $disconnect, $default, ...), which isn't an HTTP method
        self.route_key = request_context.get("routeKey", "")
        self.supports_request_method = False

        # WebSocket connection ID
        self.connection_id = request_context.get("connectionId", "")

        # These will only be available, at monst, during the on-connect step
        self.query_parameters = event.get("queryStringParameters") or {}
        headers_dict = {}
        for key, value in (event.get("headers") or {}).items():
            headers_dict[key.lower()] = str(value)
        self.request_headers = Headers(headers_dict)

    def get_client_ip(self) -> str:
        """Get the client IP address from WebSocket request context."""
        request_context = self.event.get("requestContext", {})
        identity = request_context.get("identity", {})

        if "sourceIp" in identity:
            return identity["sourceIp"]

        raise ValueError("Unable to find the client ip inside the API Gateway")

    def respond(self, body: Any, status_code: int = 200) -> None:
        # since there is no response to the client, we want to raise an exception for any non-200 status code so
        # the lambda execution itself will be marked as a failure.
        if status_code > 299:
            if not isinstance(body, str):
                body = json.dumps(body)
            raise Exception(f"Non-200 Status code returned by application: {status_code}.  Response: '{body}'")

    def context_specifics(self) -> dict[str, Any]:
        """Provide WebSocket specific context data."""
        request_context = self.event.get("requestContext", {})

        return {
            **super().context_specifics(),
            "connection_id": self.connection_id,
            "route_key": self.route_key,
            "stage": request_context.get("stage"),
            "request_id": request_context.get("requestId"),
            "api_id": request_context.get("apiId"),
            "domain_name": request_context.get("domainName"),
            "event_type": request_context.get("eventType"),
            "connected_at": request_context.get("connectedAt"),
        }
