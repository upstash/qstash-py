import json
from typing import List

import httpx
import pytest

from qstash import AsyncQStash, QStash
from qstash.errors import QStashError


@pytest.fixture
def requests() -> List[httpx.Request]:
    return []


@pytest.fixture
def transport(requests: List[httpx.Request]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"cancelled": 2, "deleted": 2})

    return httpx.MockTransport(handler)


@pytest.fixture
def stub_client(transport: httpx.MockTransport) -> QStash:
    client = QStash("test-token", base_url="http://localhost:1", retry=False)
    client.http._client = httpx.Client(transport=transport)
    return client


@pytest.fixture
def stub_async_client(transport: httpx.MockTransport) -> AsyncQStash:
    client = AsyncQStash("test-token", base_url="http://localhost:1", retry=False)
    client.http._client = httpx.AsyncClient(transport=transport)
    return client


def assert_bulk_requests(requests: List[httpx.Request]) -> None:
    assert [(r.method, r.url.path, json.loads(r.content)) for r in requests] == [
        ("DELETE", "/v2/messages", {"messageIds": ["msg_1", "msg_2"]}),
        ("DELETE", "/v2/dlq", {"dlqIds": ["1-0", "2-0"]}),
    ]


def test_empty_list_sends_no_request(
    stub_client: QStash, requests: List[httpx.Request]
) -> None:
    assert stub_client.message.cancel_many([]) == 0
    assert stub_client.dlq.delete_many([]) == 0
    assert requests == []


def test_empty_id_is_rejected(
    stub_client: QStash, requests: List[httpx.Request]
) -> None:
    with pytest.raises(QStashError, match="Message id cannot be empty"):
        stub_client.message.cancel_many(["msg_1", ""])
    with pytest.raises(QStashError, match="DLQ id cannot be empty"):
        stub_client.dlq.delete_many(["1-0", ""])
    assert requests == []


def test_ids_are_sent(stub_client: QStash, requests: List[httpx.Request]) -> None:
    assert stub_client.message.cancel_many(["msg_1", "msg_2"]) == 2
    assert stub_client.dlq.delete_many(["1-0", "2-0"]) == 2
    assert_bulk_requests(requests)


def test_cancel_all_sends_no_body(
    stub_client: QStash, requests: List[httpx.Request]
) -> None:
    assert stub_client.message.cancel_all() == 2
    assert [(r.method, r.url.path, r.content) for r in requests] == [
        ("DELETE", "/v2/messages", b"")
    ]


@pytest.mark.asyncio
async def test_empty_list_sends_no_request_async(
    stub_async_client: AsyncQStash, requests: List[httpx.Request]
) -> None:
    assert await stub_async_client.message.cancel_many([]) == 0
    assert await stub_async_client.dlq.delete_many([]) == 0
    assert requests == []


@pytest.mark.asyncio
async def test_empty_id_is_rejected_async(
    stub_async_client: AsyncQStash, requests: List[httpx.Request]
) -> None:
    with pytest.raises(QStashError, match="Message id cannot be empty"):
        await stub_async_client.message.cancel_many(["msg_1", ""])
    with pytest.raises(QStashError, match="DLQ id cannot be empty"):
        await stub_async_client.dlq.delete_many(["1-0", ""])
    assert requests == []


@pytest.mark.asyncio
async def test_ids_are_sent_async(
    stub_async_client: AsyncQStash, requests: List[httpx.Request]
) -> None:
    assert await stub_async_client.message.cancel_many(["msg_1", "msg_2"]) == 2
    assert await stub_async_client.dlq.delete_many(["1-0", "2-0"]) == 2
    assert_bulk_requests(requests)


@pytest.mark.asyncio
async def test_cancel_all_sends_no_body_async(
    stub_async_client: AsyncQStash, requests: List[httpx.Request]
) -> None:
    assert await stub_async_client.message.cancel_all() == 2
    assert [(r.method, r.url.path, r.content) for r in requests] == [
        ("DELETE", "/v2/messages", b"")
    ]
