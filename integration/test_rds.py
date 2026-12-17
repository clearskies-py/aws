import os

import boto3
import pymysql

from clearskies_aws.cursors.iam.rds_mysql import RdsMysql

MASTER_PASSWORD = "REPLACE_ME-Emulator1"


def test_iam_auth_cursor(unique, run, monkeypatch):
    rds = boto3.client("rds")
    identifier = unique("db")
    rds.create_db_instance(
        DBInstanceIdentifier=identifier,
        Engine="mysql",
        DBInstanceClass="db.t3.micro",
        AllocatedStorage=20,
        MasterUsername="admin",
        MasterUserPassword=MASTER_PASSWORD,
        EnableIAMDatabaseAuthentication=True,
    )
    rds.get_waiter("db_instance_available").wait(DBInstanceIdentifier=identifier, WaiterConfig={"Delay": 1})
    endpoint = rds.describe_db_instances(DBInstanceIdentifier=identifier)["DBInstances"][0]["Endpoint"]

    master = pymysql.connect(
        host=endpoint["Address"], port=endpoint["Port"], user="admin", password=MASTER_PASSWORD, autocommit=True
    )
    with master.cursor() as cursor:
        cursor.execute("CREATE DATABASE app")
        cursor.execute("CREATE USER 'app_user'@'%' IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'")
        cursor.execute("GRANT SELECT ON app.* TO 'app_user'@'%'")
    master.close()

    for key, value in {
        "DATABASE_HOST": endpoint["Address"],
        "DATABASE_PORT": str(endpoint["Port"]),
        "DATABASE_USERNAME": "app_user",
        "DATABASE_NAME": "app",
        # The emulator only accepts a token over TLS, like RDS does.
        "DATABASE_CERT_PATH": os.environ["AWS_CA_BUNDLE"],
    }.items():
        monkeypatch.setenv(key, value)

    def whoami(cursor: RdsMysql):
        cursor.execute("SELECT CURRENT_USER() AS user, DATABASE() AS db")
        return list(cursor)

    try:
        assert run(whoami, bindings={"cursor": RdsMysql()}) == [{"user": "app_user@%", "db": "app"}]
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=identifier, SkipFinalSnapshot=True)
