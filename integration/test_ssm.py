import json
import time

import boto3
import pytest

from clearskies_aws.cursors.port_forwarding.ssm import Ssm


@pytest.fixture
def bastion(unique):
    """Start an EC2 instance that SSM reports as an online managed node, and return its Name tag."""
    name = unique("bastion")
    iam = boto3.client("iam")
    trust = {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": "ec2.amazonaws.com"}, "Action": "sts:AssumeRole"}],
    }
    iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))
    iam.attach_role_policy(RoleName=name, PolicyArn="arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore")
    iam.create_instance_profile(InstanceProfileName=name)
    iam.add_role_to_instance_profile(InstanceProfileName=name, RoleName=name)

    ec2 = boto3.client("ec2")
    image = next(
        i for i in ec2.describe_images(Owners=["amazon"])["Images"] if i.get("PlatformDetails") == "Linux/UNIX"
    )
    instance_id = ec2.run_instances(
        ImageId=image["ImageId"],
        MinCount=1,
        MaxCount=1,
        InstanceType="t3.micro",
        IamInstanceProfile={"Name": name},
        TagSpecifications=[{"ResourceType": "instance", "Tags": [{"Key": "Name", "Value": name}]}],
    )["Instances"][0]["InstanceId"]
    ec2.get_waiter("instance_running").wait(InstanceIds=[instance_id], WaiterConfig={"Delay": 1})

    ssm = boto3.client("ssm")
    for _ in range(30):
        nodes = ssm.describe_instance_information(Filters=[{"Key": "InstanceIds", "Values": [instance_id]}])
        if any(node["PingStatus"] == "Online" for node in nodes["InstanceInformationList"]):
            break
        time.sleep(1)
    yield name
    ec2.terminate_instances(InstanceIds=[instance_id])


@pytest.mark.xfail(
    strict=True,
    raises=(TimeoutError, RuntimeError),
    reason="the emulator starts the port forwarding session, but never opens the data channel: the plugin then "
    "waits (TimeoutError) or exits (RuntimeError)",
)
def test_tunnel_through_a_bastion_found_by_name(bastion, run):
    def tunnel(forwarder: Ssm):
        try:
            host, port = forwarder.setup("127.0.0.1", 9297)
            return {"open": forwarder.is_port_open(host, port)}
        finally:
            forwarder.teardown()

    assert run(tunnel, bindings={"forwarder": Ssm(instance_name=bastion, remote_port=9297)}) == {"open": True}
