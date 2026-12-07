from __future__ import annotations

from typing import TYPE_CHECKING, Any

from clearskies.di.injectable import Injectable

if TYPE_CHECKING:
    from clearskies_aws.clients import BaseAwsClient


class Client(Injectable):
    """
    Base class to inject a boto3 client.

    The extending class must have an attribute named `client_class` which points to a class in
    clearskies_aws.clients that will be responsible for actually building the client, if needed.

    This assumes that the class using the injectable has three configs defined:

    |      Name               |             Config Class            |
    |:-----------------------:|:-----------------------------------:|
    | `client_injection_name` |  `clearskies.configs.Environment`   |
    | `aws_region`            |   `clearskies_aws.configs.Region`   |
    | `assume_role`           | `clearskies_aws.configs.AssumeRole` |

    This class will preferably fetch the client from the DI system based on `client_injection_name` or,
    if not present, it will generate boto3 clients for the given region/assume role configuration.
    If `aws_region` is not defined then it will fall back on the `AWS_REGION` and `AWS_DEFAULT_REGION`
    environment variables (in that order).
    """

    client: BaseAwsClient

    @property
    def client_class(self) -> type[BaseAwsClient]:
        raise NotImplementedError()

    def build_client(self, instance: Any) -> Any:
        # The descriptor is shared by every instance of the class, so the client is cached on the
        # instance: two backends with different regions/roles must not share one client.
        cache_key = f"_clearskies_aws_client_{id(self)}"
        cached = instance.__dict__.get(cache_key)
        if cached and cached[0] is self._di:
            return cached[1]

        if hasattr(instance, "client_injection_name") and instance.client_injection_name:
            boto3_client = self._di.build_from_name(instance.client_injection_name)
        else:
            self._di.inject_properties(self.client_class)
            client = self.client_class(aws_region=instance.aws_region, assume_role=instance.assume_role)
            boto3_client = client.create_client()

        instance.__dict__[cache_key] = (self._di, boto3_client)
        return boto3_client
