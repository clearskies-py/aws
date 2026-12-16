from __future__ import annotations

from typing import TYPE_CHECKING, Any

from clearskies_aws.contexts.lambda_base import LambdaBase
from clearskies_aws.input_outputs import LambdaApiGateway as LambdaApiGatewayInputOutput

if TYPE_CHECKING:
    from awslambdaric.lambda_context import LambdaContext


class LambdaApiGateway(LambdaBase):
    """
    Run a clearskies application in a lambda behind an API Gateway (v1 or v2).

    There's nothing special here: just build your application, use the LambdaApiGateway context in a standard AWS
    lambda handler, and attach your lambda to an Api Gateway.  Per AWS norms, you should create the context in
    the "root" of your python application, and then invoke it inside a standard lambda handler function.  This
    will allow AWS to cache the full application, improving performance.  If you create and invoke the context
    inside of your lambda handler, it will effectively turn off any caching.  In addition, clearskies does a fair
    amount of configuration validation when you create the context, so this work will be repeated on every call.

    ```
    import clearskies
    import clearskies_aws
    from clearskies.validators import Required, Unique
    from clearskies import columns


    class User(clearskies.Model):
        id_column_name = "id"
        backend = clearskies.backends.MemoryBackend()

        id = columns.Uuid()
        name = columns.String(validators=[Required()])
        username = columns.String(
            validators=[
                Required(),
                Unique(),
            ]
        )
        age = columns.Integer(validators=[Required()])
        created_at = columns.Created()
        updated_at = columns.Updated()


    application = clearskies_aws.contexts.LambdaApiGateway(
        clearskies.endpoints.RestfulApi(
            url="users",
            model_class=User,
            readable_column_names=["id", "name", "username", "age", "created_at", "updated_at"],
            writeable_column_names=["name", "username", "age"],
            sortable_column_names=["id", "name", "username", "age", "created_at", "updated_at"],
            searchable_column_names=["id", "name", "username", "age", "created_at", "updated_at"],
            default_sort_column_name="name",
        )
    )


    def lambda_handler(event, context):
        return application(event, context)
    ```

    ### Warm-up

    Pass `warm_up=` with a function to run once at start-up (for example a secret manager login) instead of in
    the first request.  Its arguments are injected like any other callable.  It only runs inside Lambda, and a
    failure is logged, not raised.

    ### Context Specifics

    When using this context, a number of additional named arguments become available to any callables invoked by
    clearskies:

    ```
    |      Name     |       Type       | Description                      |
    |:-------------:|:----------------:|----------------------------------|
    |   ` event`    | `dict[str, Any]` | The lambda `event` object        |
    |   `context`   | `dict[str, Any]` | The lambda `context` object      |
    |   `resource`  |       `str`      | The route resource               |
    |    `stage`    |       `str`      | The stage of the lambda function |
    |  `request_id` |       `str`      | The AWS request id for the call  |
    |    `api_id`   |       `str`      | The id of the API                |
    | `api_version` |       `str`      | "v1" or "v2"                     |
    ```
    """

    def __call__(self, event: dict[str, Any], context: LambdaContext | dict[str, Any]) -> dict[str, Any]:  # ty: ignore[incompatible-method-override]
        return self.execute_application(LambdaApiGatewayInputOutput(event, context))
