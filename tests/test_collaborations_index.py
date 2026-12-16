"""CSV 완료 인덱스의 충돌·손상·복구 계약."""

import json
from datetime import datetime, timezone
from io import BytesIO
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError

from neki_workflow.flows.collaborations.common import storage
from neki_workflow.flows.collaborations.common.post import CollectedPost

STAMP = "2026-10-19T03:00:00Z"


def error(code):
    return ClientError({"Error": {"Code": code}}, "S3")


@pytest.fixture
def client(monkeypatch):
    client = Mock()
    monkeypatch.setenv("S3_BUCKET", "local-test")
    monkeypatch.setattr(storage.boto3, "Session", lambda: Mock(client=lambda _: client))
    return client


def response(csv):
    return {"Body": BytesIO(csv.encode()), "ETag": '"v1"'}


def test_missing_is_distinct_from_permission_failure(client):
    client.get_object.side_effect = error("NoSuchKey")
    assert storage.read_index.fn("test") == ({}, None)
    client.get_object.side_effect = error("AccessDenied")
    with pytest.raises(ClientError):
        storage.read_index.fn("test")


@pytest.mark.parametrize("csv", ["", "external_id\n1\n", f"external_id,completed_at\n1,{STAMP}\n"])
def test_corrupt_index_is_not_empty(client, csv):
    client.get_object.return_value = response(csv)
    with pytest.raises(ValueError):
        storage.read_index.fn("test")


def test_merge_conflict_rereads_and_preserves_other_writer(client):
    state = {"csv": None, "etag": None}
    def get(**kwargs):
        if state["csv"] is None:
            raise error("NoSuchKey")
        return {"Body": BytesIO(state["csv"]), "ETag": state["etag"]}
    def put(**kwargs):
        if state["csv"] is None:
            assert kwargs["IfNoneMatch"] == "*"
            state.update(csv=f"external_id,status,recorded_at\nother,failed,{STAMP}\n".encode(), etag='"other"')
            raise error("PreconditionFailed")
        assert kwargs["IfMatch"] == state["etag"]
        state.update(csv=kwargs["Body"], etag='"merged"')
    client.get_object.side_effect = get
    client.put_object.side_effect = put
    with pytest.raises(ClientError):
        storage.merge_index.fn("test", {"mine": ("complete", STAMP)})
    # Prefect가 task 전체를 다시 실행하는 것과 동일한 경로.
    storage.merge_index.fn("test", {"mine": ("complete", STAMP)})
    assert storage.read_index.fn("test")[0] == {"mine": ("complete", STAMP), "other": ("failed", STAMP)}
    client.put_object.reset_mock()
    storage.merge_index.fn("test", {"mine": ("complete", "2026-10-20T00:00:00Z")})
    client.put_object.assert_not_called()
    assert storage.read_index.fn("test")[0]["mine"] == ("complete", STAMP)


def test_lost_put_response_does_not_write_again(client):
    state = {}
    def get(**kwargs):
        if not state:
            raise error("NoSuchKey")
        return {"Body": BytesIO(state["data"]), "ETag": '"saved"'}
    def put(**kwargs):
        state["data"] = kwargs["Body"]
        raise ReadTimeoutError(endpoint_url="http://localhost")
    client.get_object.side_effect = get
    client.put_object.side_effect = put
    with pytest.raises(ReadTimeoutError):
        storage.merge_index.fn("test", {"001": ("complete", STAMP)})
    storage.merge_index.fn("test", {"001": ("complete", STAMP)})
    assert client.put_object.call_count == 1
    assert "001" in storage.read_index.fn("test")[0]


def test_completed_snapshot_identity_and_s3_timestamp(client):
    post = CollectedPost("PHOTOSIGNATURE", "test", "123", "https://example.com/123", STAMP,
                         {"detail": "<div>text</div>"}, image_list_complete=True)
    from dataclasses import asdict
    def reply(data):
        return {"Body": BytesIO(json.dumps(data).encode()),
                "LastModified": datetime(2026, 10, 19, 3, tzinfo=timezone.utc)}
    client.get_object.return_value = reply(asdict(post))
    assert storage.read_completed.fn(post) == STAMP
    damaged = asdict(post)
    damaged["external_id"] = "other"
    client.get_object.return_value = reply(damaged)
    with pytest.raises(ValueError):
        storage.read_completed.fn(post)


@pytest.mark.parametrize("exception,retry", [
    (error("PreconditionFailed"), True), (error("ConditionalRequestConflict"), True),
    (error("AccessDenied"), False), (ValueError("bad CSV"), False),
    (ReadTimeoutError(endpoint_url="http://localhost"), True),
])
def test_retry_classification(exception, retry):
    state = Mock()
    state.result.side_effect = exception
    assert storage.retry_storage(None, None, state) is retry


def test_only_incomplete_rows_change_and_keep_first_time(client):
    state = {"csv": (f"external_id,status,recorded_at\n1,incomplete,{STAMP}\n2,incomplete,{STAMP}\n"
                     f"3,complete,{STAMP}\n4,failed,{STAMP}\n").encode()}
    client.get_object.side_effect = lambda **kw: {"Body": BytesIO(state["csv"]), "ETag": '"v1"'}
    def put(**kwargs):
        state["csv"] = kwargs["Body"]
    client.put_object.side_effect = put
    later = "2026-10-20T00:00:00Z"
    storage.merge_index.fn("test", {
        "1": ("complete", later), "2": ("incomplete", later), "3": ("incomplete", later), "4": ("complete", later),
    })
    assert storage.read_index.fn("test")[0] == {
        "1": ("complete", later), "2": ("incomplete", STAMP), "3": ("complete", STAMP), "4": ("failed", STAMP),
    }
    client.put_object.reset_mock()
    storage.merge_index.fn("test", {"2": ("incomplete", later)})
    client.put_object.assert_not_called()


def test_listing_snapshot_identity(client):
    from dataclasses import asdict
    post = CollectedPost("HARUFILM", "test", "18", "https://harufilm.com/notices/18", STAMP, {"listing": "<li>", "detail": None})
    client.get_object.return_value = {"Body": BytesIO(json.dumps(asdict(post)).encode())}
    assert storage.read_listing.fn("test", "18") == post
    with pytest.raises(ValueError):
        storage.read_listing.fn("test", "19")
