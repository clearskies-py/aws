import time
import uuid

import boto3
import pytest
from clearskies import columns

from clearskies_aws.backends import DynamodbBackend
from clearskies_aws.models import DynamodbModel

TABLE_NAME = f"users-{uuid.uuid4().hex[:8]}"


class User(DynamodbModel):
    id_column_name = "id"
    backend = DynamodbBackend()
    id = columns.Uuid()
    name = columns.String()
    age = columns.Integer()

    @classmethod
    def destination_name(cls) -> str:
        return TABLE_NAME


@pytest.fixture(scope="module")
def users_table():
    dynamodb = boto3.client("dynamodb")
    dynamodb.create_table(
        TableName=TABLE_NAME,
        AttributeDefinitions=[
            {"AttributeName": "id", "AttributeType": "S"},
            {"AttributeName": "name", "AttributeType": "S"},
            {"AttributeName": "age", "AttributeType": "N"},
        ],
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "name-age",
                "KeySchema": [
                    {"AttributeName": "name", "KeyType": "HASH"},
                    {"AttributeName": "age", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    for _ in range(30):
        if dynamodb.describe_table(TableName=TABLE_NAME)["Table"]["TableStatus"] == "ACTIVE":
            break
        time.sleep(0.2)
    yield
    dynamodb.delete_table(TableName=TABLE_NAME)


def test_backend_crud(users_table, run):
    def crud(users: User):
        user = users.create({"name": "alice", "age": 20})
        users.find(f"id={user.id}").save({"name": "bob"})
        reread = users.find(f"id={user.id}")
        result = {"name": reread.name, "age": reread.age, "listed": [u.id for u in users.where("name=bob")]}
        reread.delete()
        result["exists_after_delete"] = bool(users.find(f"id={user.id}"))
        result["id"] = user.id
        return result

    data = run(crud, [User])
    assert data["name"] == "bob"
    assert data["age"] == 20
    assert data["listed"] == [data["id"]]
    assert data["exists_after_delete"] is False


def test_query_with_index_sorts_and_paginates(users_table, run):
    name = f"dave-{uuid.uuid4().hex[:8]}"

    def query(users: User):
        for age in [3, 1, 2]:
            users.create({"name": name, "age": age})
        by_age = users.where(f"name={name}").query_with_index("name-age")
        first_page = by_age.sort_by("age", "asc").limit(2)
        result = {
            "desc": [u.age for u in by_age.sort_by("age", "desc")],
            "first_page": [u.age for u in first_page],
            "next_page_data": first_page.next_page_data(),
        }
        result["second_page"] = [
            u.age for u in by_age.sort_by("age", "asc").limit(2).pagination(**result["next_page_data"])
        ]
        return result

    data = run(query, [User])
    assert data["desc"] == [3, 2, 1]
    assert data["first_page"] == [1, 2]
    assert data["next_page_data"]["next_token"]
    assert data["second_page"] == [3]
