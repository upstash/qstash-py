import json
from typing import List

import httpx
import pytest

from qstash import AsyncQStash
from qstash.log import ListMessageLogsResponse, LogState
from qstash.message import PublishResponse
from tests import assert_eventually_async
from tests.test_log import MESSAGES_RESPONSE


@pytest.mark.asyncio
async def test_list_grouped_by_message_request_and_parsing_async() -> None:
    requests: List[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=json.dumps(MESSAGES_RESPONSE))

    async_client = AsyncQStash(token="test-token")
    async_client.http._client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler)
    )

    res = await async_client.log.list(
        group_by="message_id",
        cursor="c1",
        filter={"message_id": "msg_1", "label": "my-label"},
    )

    url = requests[0].url
    assert url.path == "/v2/logs/messages"
    assert url.params.get("cursor") == "c1"
    assert url.params.get("messageId") == "msg_1"
    assert url.params.get("label") == "my-label"
    assert "groupBy" not in url.params

    assert isinstance(res, ListMessageLogsResponse)
    assert res.cursor == "next-cursor"
    assert res.messages[0].message_id == "msg_1"
    assert res.messages[0].state == LogState.DELIVERED
    assert len(res.messages[0].logs) == 3


@pytest.mark.asyncio
async def test_list_grouped_by_message_delivered_async(
    async_client: AsyncQStash,
) -> None:
    res = await async_client.message.publish(
        body="test-body",
        url="https://httpbin.org/status/200",
    )
    assert isinstance(res, PublishResponse)

    async def assertion() -> None:
        messages = (
            await async_client.log.list(
                group_by="message_id",
                filter={"message_id": res.message_id},
            )
        ).messages

        assert len(messages) == 1
        msg = messages[0]
        assert msg.message_id == res.message_id
        assert msg.state == LogState.DELIVERED
        assert any(e.state == LogState.DELIVERED for e in msg.logs)

    await assert_eventually_async(
        assertion,
        initial_delay=1.0,
        retry_delay=1.0,
        timeout=60.0,
    )
