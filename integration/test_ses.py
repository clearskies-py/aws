import boto3
import clearskies
from clearskies import columns

from clearskies_aws.actions import SES

from . import actions_bug


@actions_bug
def test_action_sends_email(run):
    ses = boto3.client("ses")
    # SES (and the emulator) only send between verified identities while the account is in the sandbox.
    for address in ["sender@example.com", "user@example.com"]:
        ses.verify_email_identity(EmailAddress=address)

    class Order(clearskies.Model):
        id_column_name = "id"
        backend = clearskies.backends.MemoryBackend()
        id = columns.Uuid()
        name = columns.String(
            on_change_save_finished=[
                SES(sender="sender@example.com", to="user@example.com", subject="Order", message="Thanks")
            ]
        )

    sent_before = ses.get_send_quota()["SentLast24Hours"]
    run(lambda orders: orders.create({"name": "dave"}) and None, [Order])
    assert ses.get_send_quota()["SentLast24Hours"] == sent_before + 1
