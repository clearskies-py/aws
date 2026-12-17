from __future__ import annotations

import datetime
import logging
from types import ModuleType
from typing import TYPE_CHECKING, Any, Callable

from clearskies import configs
from clearskies.configurable import Configurable
from clearskies.contexts.context import Context
from clearskies.di import InjectableProperties, inject
from clearskies.di.additional_config import AdditionalConfig

if TYPE_CHECKING:
    from clearskies.endpoint import Endpoint
    from clearskies.endpoint_group import EndpointGroup

logger = logging.getLogger(__name__)


class LambdaBase(Context, Configurable, InjectableProperties):
    """
    Shared base for the Lambda contexts: adds an optional warm-up that runs once when the context is built.

    Lambda runs the module-level code of your handler before the first invocation (and, with provisioned
    concurrency, before any traffic arrives).  Pass `warm_up` to do expensive one-time work there instead of
    in the first request: log in to a secret manager, fetch a token, load reference data.  The callable is
    called through the dependency injection container, so it can request dependencies by name or type, and
    anything it builds stays cached for later requests.

    The warm-up only runs inside Lambda (when the `environment` has `AWS_LAMBDA_FUNCTION_NAME`), so tests and local runs
    skip it.  A failed warm-up is logged and doesn't stop the Lambda from starting: the first request simply
    does the work instead.  A warm-up that hangs does delay start-up, so give your clients a timeout.  Keep
    network calls out of constructors: if a dependency fails while it is being built, the retry can't build it.

    ```
    import functools


    def load_reference_data(reference_api, jwt_claims):
        reference_api.load()


    application = clearskies_aws.contexts.LambdaAlb(
        my_endpoint,
        warm_up=functools.partial(load_reference_data, jwt_claims={"sub": "warm-up"}),
    )
    ```

    Because a failed warm-up is only logged, test yours: set `AWS_LAMBDA_FUNCTION_NAME` (for example with
    pytest's `monkeypatch.setenv`), build the context, and check that no "Warm-up failed" error was logged.
    """

    """
    A function to run once at start-up, inside Lambda only.  Its arguments are injected like any other callable.
    """
    warm_up = configs.Callable(default=None)

    environment = inject.Environment()

    def __init__(
        self,
        application: Callable | Endpoint | EndpointGroup,
        classes: type | list[type] = [],
        modules: ModuleType | list[ModuleType] = [],
        bindings: dict[str, Any] = {},
        additional_configs: AdditionalConfig | list[AdditionalConfig] = [],
        class_overrides: dict[type, Any] = {},
        overrides: dict[str, type] = {},
        now: datetime.datetime | None = None,
        utcnow: datetime.datetime | None = None,
        route_from_request_data: bool = False,
        request_data_route_key: str = "",
        warm_up: Callable[..., Any] | None = None,
    ):
        # shortcut: repeats Context's arguments because the docs builder only lists named ones; update when they change.
        super().__init__(
            application,
            classes=classes,
            modules=modules,
            bindings=bindings,
            additional_configs=additional_configs,
            class_overrides=class_overrides,
            overrides=overrides,
            now=now,
            utcnow=utcnow,
            route_from_request_data=route_from_request_data,
            request_data_route_key=request_data_route_key,
        )
        self.warm_up = warm_up
        self.finalize_and_validate_configuration()
        self.injectable_properties(self.di)
        if self.warm_up and self.environment.get("AWS_LAMBDA_FUNCTION_NAME", silent=True):
            try:
                self.di.call_function(self.warm_up)
            except Exception:
                logger.exception("Warm-up failed, the first request does this work instead")
