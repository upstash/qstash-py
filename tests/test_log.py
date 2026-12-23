import json
from typing import Any, Dict, List

import httpx

from qstash import QStash
from qstash.log import ListMessageLogsResponse, LogState
from qstash.message import PublishResponse
from tests import assert_eventually

MESSAGES_RESPONSE: Dict[str, Any] = {
    "cursor": "next-cursor",
    "messages": [
        {
            "messageId": "msg_1",
            "url": "https://example.com/api",
            "queueName": "my-queue",
            "header": {"Content-Type": ["application/json"]},
            "body": "eyJoZWxsbyI6IndvcmxkIn0=",
            "method": "POST",
            "maxRetries": 3,
            "flowControlKey": "fc-key",
            "parallelism": 2,
            "labels": ["a", "b"],
            "callerIp": "1.2.3.4",
            "host": "example.com",
            "path": "/api",
            "state": "DELIVERED",
            "logs": [
                {"time": 1000, "state": "CREATED"},
                {
                    "time": 2000,
                    "state": "ERROR",
                    "error": "boom",
                    "nextDeliveryTime": 3000,
                    "responseStatus": 500,
                    "responseHeaders": {"X-A": ["1"]},
                    "responseBody": "ZXJy",
                    "duration": 12,
                },
                {"time": 3000, "state": "DELIVERED", "responseStatus": 200},
            ],
        }
    ],
}


def mock_client(requests: List[httpx.Request], body: Dict[str, Any]) -> QStash:
    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=json.dumps(body))

    client = QStash(token="test-token")
    client.http._client = httpx.Client(transport=httpx.MockTransport(handler))
    return client


def test_list_grouped_by_message_request_and_parsing() -> None:
    requests: List[httpx.Request] = []
    client = mock_client(requests, MESSAGES_RESPONSE)

    res = client.log.list(
        group_by="message_id",
        cursor="c1",
        count=10,
        filter={
            "message_ids": ["msg_1", "msg_2"],
            "state": LogState.DELIVERED,
            "queue": "my-queue",
            "from_time": 1,
            "to_time": 2,
        },
    )

    assert len(requests) == 1
    url = requests[0].url
    assert url.path == "/v2/logs/messages"
    assert url.params.get("cursor") == "c1"
    assert url.params.get("count") == "10"
    assert url.params.get_list("messageIds") == ["msg_1", "msg_2"]
    assert url.params.get("state") == "DELIVERED"
    assert url.params.get("queueName") == "my-queue"
    assert url.params.get("fromDate") == "1"
    assert url.params.get("toDate") == "2"
    assert "groupBy" not in url.params

    assert isinstance(res, ListMessageLogsResponse)
    assert res.cursor == "next-cursor"
    assert len(res.messages) == 1

    msg = res.messages[0]
    assert msg.message_id == "msg_1"
    assert msg.state == LogState.DELIVERED
    assert msg.queue == "my-queue"
    assert msg.headers == {"Content-Type": ["application/json"]}
    assert msg.body_base64 == "eyJoZWxsbyI6IndvcmxkIn0="
    assert msg.method == "POST"
    assert msg.max_retries == 3
    assert msg.flow_control is not None
    assert msg.flow_control.key == "fc-key"
    assert msg.flow_control.parallelism == 2
    assert msg.labels == ["a", "b"]
    assert msg.caller_ip == "1.2.3.4"
    assert msg.host == "example.com"
    assert msg.path == "/api"
    assert msg.dlq_id is None

    assert [e.state for e in msg.logs] == [
        LogState.CREATED,
        LogState.ERROR,
        LogState.DELIVERED,
    ]
    err = msg.logs[1]
    assert err.time == 2000
    assert err.error == "boom"
    assert err.next_delivery_time == 3000
    assert err.response_status == 500
    assert err.response_headers == {"X-A": ["1"]}
    assert err.response_body == "ZXJy"
    assert err.duration == 12
    assert err.caller_ip is None


def test_list_grouped_by_message_without_cursor() -> None:
    requests: List[httpx.Request] = []
    client = mock_client(requests, {"messages": []})

    res = client.log.list(group_by="message_id")

    assert dict(requests[0].url.params) == {}
    assert res.cursor is None
    assert res.messages == []


def test_list_grouped_by_message_delivered(client: QStash) -> None:
    res = client.message.publish(
        body="test-body",
        url="https://httpbin.org/status/200",
    )
    assert isinstance(res, PublishResponse)

    def assertion() -> None:
        messages = client.log.list(
            group_by="message_id",
            filter={"message_id": res.message_id},
        ).messages

        assert len(messages) == 1
        msg = messages[0]
        assert msg.message_id == res.message_id
        assert msg.state == LogState.DELIVERED
        assert msg.url == "https://httpbin.org/status/200"
        assert any(e.state == LogState.DELIVERED for e in msg.logs)

    assert_eventually(
        assertion,
        initial_delay=1.0,
        retry_delay=1.0,
        timeout=60.0,
    )
