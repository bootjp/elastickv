import base64
import io
import json
import sys
import unittest
from unittest.mock import Mock, call, patch

from agent import ReleaseError, Runtime


class ClientError(Exception):
    def __init__(self, status=404, code="NoSuchBucket", retries=1):
        super().__init__("private service response")
        self.operation_name = "DeleteBucket"
        self.response = {
            "Error": {"Code": code},
            "ResponseMetadata": {"HTTPStatusCode": status, "RetryAttempts": retries},
        }


class CanaryCleanupTests(unittest.TestCase):
    name = "elastickv-release-0123456789abcdef"

    def setUp(self):
        endpoints = {k: f"https://{k}.example" for k in ("dynamodb", "s3", "sqs")}
        self.runtime = Runtime(
            {"namespace": "test", "statefulset": "test", "endpoints": endpoints},
            Mock(),
            Mock(),
            None,
        )
        self.runtime.redis_canary = Mock()
        fixture = {
            "credentials": [{"access_key_id": "test", "secret_access_key": "test"}]
        }
        self.runtime.kube.request.return_value = {
            "data": {
                "credentials.json": base64.b64encode(
                    json.dumps(fixture).encode()
                ).decode()
            }
        }
        clients = {k: Mock() for k in endpoints}
        self.ddb, self.s3, self.sqs = clients.values()
        self.ddb.get_item.return_value = {"Item": {"value": {"S": self.name}}}
        self.s3.get_object.return_value = {"Body": io.BytesIO(self.name.encode())}
        self.queue = f"https://sqs.example/000000000000/{self.name}"
        self.sqs.create_queue.return_value = {"QueueUrl": self.queue}
        self.sqs.receive_message.return_value = {
            "Messages": [{"Body": self.name, "ReceiptHandle": "test"}]
        }
        self.enterContext(
            patch.dict(
                sys.modules,
                {
                    "boto3": Mock(client=lambda service, **kw: clients[service]),
                    "botocore.config": Mock(),
                    "botocore.exceptions": Mock(ClientError=ClientError),
                },
            )
        )
        self.enterContext(
            patch("agent.uuid.uuid4", return_value=Mock(hex="0123456789abcdef"))
        )
        self.log = self.enterContext(patch("agent.log"))

    def test_confirmed_absence_on_bucket_retry(self):
        self.s3.delete_bucket.side_effect = ClientError()
        self.runtime.canary()
        self.s3.assert_has_calls(
            [
                call.delete_object(Bucket=self.name, Key="probe"),
                call.delete_bucket(Bucket=self.name),
            ]
        )
        self.s3.delete_bucket.assert_called_once_with(Bucket=self.name)
        self.s3.delete_object.assert_called_once_with(Bucket=self.name, Key="probe")
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.queue)
        self.log.assert_any_call("canary-passed")
        self.assertEqual(
            self.log.call_args_list[0].args, ("canary-bucket-already-deleted",)
        )

    def test_other_bucket_errors_fail_and_cleanup_continues(self):
        for error in (
            ClientError(retries=0),
            ClientError(retries=None),
            ClientError(retries=True),
            ClientError(retries="1"),
            ClientError(retries=-1),
            ClientError(404, "NotFound"),
            ClientError(500),
            ClientError(403, "AccessDenied"),
            ClientError(409, "BucketNotEmpty"),
            TimeoutError("private service response"),
        ):
            with self.subTest(error=error):
                self.s3.get_object.return_value = {
                    "Body": io.BytesIO(self.name.encode())
                }
                self.s3.delete_bucket.side_effect = error
                self.sqs.delete_queue.reset_mock()
                self.log.reset_mock()
                with self.assertRaisesRegex(ReleaseError, "Canary cleanup incomplete"):
                    self.runtime.canary()
                self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.queue)
                self.assertNotIn(
                    "private service response", str(self.log.call_args_list)
                )
                self.assertEqual(self.log.call_count, 1)
                event = self.log.call_args
                self.assertEqual(event.args, ("canary-cleanup-pending",))
                self.assertEqual(event.kwargs["resource"], self.name)
                self.assertEqual(event.kwargs["operation"], "DeleteBucket")
                self.assertEqual(event.kwargs["error"], type(error).__name__)
                self.assertGreaterEqual(event.kwargs["elapsed_ms"], 0)
                if isinstance(error, ClientError):
                    meta = error.response["ResponseMetadata"]
                    self.assertEqual(event.kwargs["status"], meta["HTTPStatusCode"])
                    self.assertEqual(
                        event.kwargs["code"], error.response["Error"]["Code"]
                    )
                    if type(meta["RetryAttempts"]) is int:
                        self.assertEqual(event.kwargs["retries"], meta["RetryAttempts"])

    def test_object_failure_is_not_erased_by_bucket_retry(self):
        self.s3.delete_object.side_effect = ClientError()
        self.s3.delete_bucket.side_effect = ClientError()
        with self.assertRaisesRegex(ReleaseError, "Canary cleanup incomplete"):
            self.runtime.canary()
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.queue)
        self.s3.delete_bucket.assert_called_once_with(Bucket=self.name)
        self.assertEqual(
            [
                (event.args[0], event.kwargs["operation"])
                for event in self.log.call_args_list
            ],
            [
                ("canary-cleanup-pending", "DeleteObject"),
                ("canary-bucket-already-deleted", "DeleteBucket"),
            ],
        )

    def test_free_form_code_is_not_logged(self):
        self.s3.delete_bucket.side_effect = ClientError(
            500, "private service response\nextra"
        )
        with self.assertRaisesRegex(ReleaseError, "Canary cleanup incomplete"):
            self.runtime.canary()
        self.assertNotIn("code", self.log.call_args.kwargs)
        self.assertNotIn("private service response", str(self.log.call_args_list))

    def test_does_not_delete_unowned_bucket(self):
        self.s3.create_bucket.side_effect = ClientError(409, "BucketAlreadyExists")
        with self.assertRaises(ClientError):
            self.runtime.canary()
        self.ddb.delete_table.assert_called_once_with(TableName=self.name)
        self.sqs.delete_queue.assert_not_called()
        self.s3.delete_bucket.assert_not_called()
        self.s3.delete_object.assert_not_called()

    def test_bucket_retry_cannot_hide_readback_failure(self):
        self.s3.get_object.return_value = {"Body": io.BytesIO(b"wrong")}
        self.s3.delete_bucket.side_effect = ClientError()
        with self.assertRaisesRegex(ReleaseError, "S3 readback mismatch"):
            self.runtime.canary()
        self.ddb.delete_table.assert_called_once_with(TableName=self.name)
        self.s3.assert_has_calls(
            [
                call.delete_object(Bucket=self.name, Key="probe"),
                call.delete_bucket(Bucket=self.name),
            ]
        )
        self.log.assert_called_once()
        self.assertEqual(self.log.call_args.args, ("canary-bucket-already-deleted",))
        self.sqs.delete_queue.assert_not_called()
