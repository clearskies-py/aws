from __future__ import annotations

import datetime
import unittest
from unittest.mock import MagicMock

from clearskies_aws.actions import AssumeRole


def sts_with_credentials(*access_keys, expires_in=datetime.timedelta(hours=1)):
    sts = MagicMock()
    sts.assume_role = MagicMock(
        side_effect=[
            {
                "Credentials": {
                    "AccessKeyId": access_key,
                    "SecretAccessKey": "secret-key",
                    "SessionToken": "session-token",
                    "Expiration": datetime.datetime.now(datetime.timezone.utc) + expires_in,
                }
            }
            for access_key in access_keys
        ]
    )
    return sts


class AssumeRoleTest(unittest.TestCase):
    def test_with_external_id(self):
        sts = sts_with_credentials("access-key")
        boto3 = MagicMock()
        boto3.client = MagicMock(return_value=sts)

        assume_role = AssumeRole(role_arn="aws:arn:role/name", external_id="12345")
        session = assume_role(boto3)

        boto3.client.assert_called_with("sts")
        credentials = session.get_credentials().get_frozen_credentials()
        self.assertEqual("access-key", credentials.access_key)
        self.assertEqual("secret-key", credentials.secret_key)
        self.assertEqual("session-token", credentials.token)
        sts.assume_role.assert_called_with(
            RoleArn="aws:arn:role/name",
            RoleSessionName="clearkies-aws",
            DurationSeconds=3600,
            ExternalId="12345",
        )

    def test_with_source(self):
        sts = sts_with_credentials("access-key")
        boto3 = MagicMock()
        boto3.client = MagicMock(return_value=sts)
        source = MagicMock(return_value=boto3)

        assume_role = AssumeRole(
            role_arn="aws:arn:role/name",
            source=source,
            role_session_name="sup",
            duration=7200,
        )
        session = assume_role("not-boto3")

        self.assertEqual("access-key", session.get_credentials().get_frozen_credentials().access_key)
        boto3.client.assert_called_with("sts")
        sts.assume_role.assert_called_with(
            RoleArn="aws:arn:role/name",
            RoleSessionName="sup",
            DurationSeconds=7200,
        )
        source.assert_called_with("not-boto3")

    def test_credentials_refresh_before_they_expire(self):
        sts = sts_with_credentials("first-key", "second-key", expires_in=datetime.timedelta(seconds=30))
        boto3 = MagicMock()
        boto3.client = MagicMock(return_value=sts)

        session = AssumeRole(role_arn="aws:arn:role/name")(boto3)

        self.assertEqual("second-key", session.get_credentials().get_frozen_credentials().access_key)
        self.assertEqual(2, sts.assume_role.call_count)

    def test_chain_of_roles(self):
        first = AssumeRole(role_arn="aws:arn:role/first")
        second = AssumeRole(role_arn="aws:arn:role/second")
        boto3 = MagicMock()
        boto3.client = MagicMock(return_value=sts_with_credentials("first-key"))

        first_session = first(boto3)
        first_session.client = MagicMock(return_value=sts_with_credentials("second-key"))
        second_session = second(first_session)

        first_session.client.assert_called_with("sts")
        self.assertEqual("second-key", second_session.get_credentials().get_frozen_credentials().access_key)
