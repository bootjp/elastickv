import base64
import io
import json
import sys
import unittest
from unittest.mock import Mock, patch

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
        self.s3.delete_bucket.assert_called_once_with(Bucket=self.name)
        self.s3.delete_object.assert_called_once_with(Bucket=self.name, Key="probe")
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.queue)
        self.log.assert_any_call("canary-passed")

    def test_other_bucket_errors_fail_and_cleanup_continues(self):
        for error in (
            ClientError(retries=0),
            ClientError(retries=None),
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
                with self.assertRaisesRegex(ReleaseError, "Canary cleanup incomplete"):
                    self.runtime.canary()
                self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.queue)
                self.assertNotIn(
                    "private service response", str(self.log.call_args_list)
                )
                self.assertIn("DeleteBucket", str(self.log.call_args_list))

    def test_object_failure_is_not_erased_by_bucket_retry(self):
        self.s3.delete_object.side_effect = ClientError()
        self.s3.delete_bucket.side_effect = ClientError()
        with self.assertRaisesRegex(ReleaseError, "Canary cleanup incomplete"):
            self.runtime.canary()
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.queue)

    def test_does_not_delete_unowned_bucket(self):
        self.s3.create_bucket.side_effect = ClientError(409, "BucketAlreadyExists")
        with self.assertRaises(ClientError):
            self.runtime.canary()
        self.s3.delete_bucket.assert_not_called()
        self.s3.delete_object.assert_not_called()

    def test_bucket_retry_cannot_hide_readback_failure(self):
        self.s3.get_object.return_value = {"Body": io.BytesIO(b"wrong")}
        self.s3.delete_bucket.side_effect = ClientError()
        with self.assertRaisesRegex(ReleaseError, "S3 readback mismatch"):
            self.runtime.canary()
