import json
import os
import time

import boto3
import clearskies
import requests

from clearskies_aws.contexts import LambdaAlb, LambdaApiGateway


def echo_user(routing_data, request_data, query_parameters):
    return {"id": routing_data["id"], "name": request_data["name"], "x": query_parameters.get("x")}


def echo_endpoint():
    return clearskies.endpoints.Callable(echo_user, url="/users/:id", request_methods=["POST"])


def test_http_api_context_with_a_real_event(unique, capture_lambda):
    """HTTP API (payload format 2.0) -> Lambda -> LambdaApiGateway."""
    api = boto3.client("apigatewayv2").create_api(Name=unique("users"), ProtocolType="HTTP", Target=capture_lambda.arn)
    url = f"{api['ApiEndpoint']}/users/5?x=1"
    assert requests.post(url, json={"name": "erin"}, verify=os.environ["AWS_CA_BUNDLE"], timeout=10).ok
    event = capture_lambda.next_event(lambda e: e.get("requestContext", {}).get("apiId") == api["ApiId"])

    response = LambdaApiGateway(echo_endpoint())(event, {})

    assert response["statusCode"] == 200
    assert json.loads(response["body"])["data"] == {"id": "5", "name": "erin", "x": "1"}


def test_rest_api_context_with_a_real_event(unique, capture_lambda):
    """REST API (payload format 1.0) -> Lambda -> LambdaApiGateway."""
    apigateway = boto3.client("apigateway")
    api_id = apigateway.create_rest_api(name=unique("users"))["id"]
    root_id = apigateway.get_resources(restApiId=api_id)["items"][0]["id"]
    resource_id = apigateway.create_resource(restApiId=api_id, parentId=root_id, pathPart="{proxy+}")["id"]
    apigateway.put_method(restApiId=api_id, resourceId=resource_id, httpMethod="POST", authorizationType="NONE")
    apigateway.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="POST",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{capture_lambda.arn}/invocations",
    )
    # shortcut: the emulator doesn't serve REST API stages over HTTP yet, so call the method through TestInvokeMethod.
    apigateway.test_invoke_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="POST",
        pathWithQueryString="/users/5?x=1",
        body=json.dumps({"name": "erin"}),
        headers={"Content-Type": "application/json"},
    )
    event = capture_lambda.next_event(lambda e: e.get("requestContext", {}).get("apiId") == api_id)

    response = LambdaApiGateway(echo_endpoint())(event, {})

    assert response["statusCode"] == 200
    assert json.loads(response["body"])["data"] == {"id": "5", "name": "erin", "x": "1"}


def test_alb_context_with_a_real_event(unique, capture_lambda):
    """Application Load Balancer -> Lambda target -> LambdaAlb."""
    ec2, elb = boto3.client("ec2"), boto3.client("elbv2")
    vpc = ec2.create_vpc(CidrBlock="10.0.0.0/16")["Vpc"]["VpcId"]
    subnets = [
        ec2.create_subnet(VpcId=vpc, CidrBlock=f"10.0.{index}.0/24", AvailabilityZone=f"us-east-1{zone}")["Subnet"][
            "SubnetId"
        ]
        for index, zone in enumerate("ab")
    ]
    load_balancer = elb.create_load_balancer(
        Name=unique("users"), Subnets=subnets, Type="application", Scheme="internal"
    )["LoadBalancers"][0]
    target_group = elb.create_target_group(Name=unique("users"), TargetType="lambda")["TargetGroups"][0][
        "TargetGroupArn"
    ]
    elb.register_targets(TargetGroupArn=target_group, Targets=[{"Id": capture_lambda.arn}])
    elb.create_listener(
        LoadBalancerArn=load_balancer["LoadBalancerArn"],
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": target_group}],
    )

    # The emulator publishes the listener on the port in the load balancer's DNS name. Like AWS, it answers
    # 503 until the newly registered target is in service.
    for _ in range(50):
        response = requests.post(f"http://{load_balancer['DNSName']}/users/5?x=1", json={"name": "erin"}, timeout=10)
        if response.status_code != 503:
            break
        time.sleep(0.2)
    assert response.ok, response.text
    event = capture_lambda.next_event(
        lambda e: e.get("requestContext", {}).get("elb", {}).get("targetGroupArn") == target_group
    )

    response = LambdaAlb(echo_endpoint())(event, {})

    assert response["statusCode"] == 200
    assert json.loads(response["body"])["data"] == {"id": "5", "name": "erin", "x": "1"}
