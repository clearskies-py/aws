import json

import boto3

from clearskies_aws.actions import AssumeRole


def test_assume_role_and_chain(unique):
    # The emulator issues real STS credentials and evaluates the trust policy, but not the way AWS
    # does, so this checks the credential flow (and chaining), not that access is locked down.
    iam = boto3.client("iam")
    trust = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::000000000000:root"}, "Action": "sts:AssumeRole"}
            ],
        }
    )
    first_name, second_name = unique("first"), unique("second")
    first_arn = iam.create_role(RoleName=first_name, AssumeRolePolicyDocument=trust)["Role"]["Arn"]
    second_arn = iam.create_role(RoleName=second_name, AssumeRolePolicyDocument=trust)["Role"]["Arn"]

    first = AssumeRole(role_arn=first_arn, external_id="12345")
    second = AssumeRole(role_arn=second_arn, role_session_name="chained", source=first)

    first_identity = first(boto3).client("sts").get_caller_identity()["Arn"]
    second_identity = second(boto3).client("sts").get_caller_identity()["Arn"]

    assert first_identity.endswith(f":assumed-role/{first_name}/clearkies-aws")
    assert second_identity.endswith(f":assumed-role/{second_name}/chained")
