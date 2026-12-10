from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import pytest

from qstash.asyncio.http import AsyncHttpClient
from qstash.asyncio.message import AsyncMessageApi
from qstash.chat import openai
from qstash.errors import QStashError
from qstash.http import HttpClient, HttpMethod
from qstash.message import (
    BatchJsonRequest,
    BatchRequest,
    LlmApi,
    MessageApi,
    prepare_batch_message_body,
)


@dataclass
class RecordedRequest:
    path: str
    method: HttpMethod
    headers: dict[str, str] | None
    body: str | bytes | None


class RecordingHttpClient(HttpClient):
    def __init__(self, response: Any) -> None:
        super().__init__(token="test-qstash-token", retry=False)
        self.calls: list[RecordedRequest] = []
        self._response = response

    def request(
        self,
        *,
        path: str,
        method: HttpMethod,
        headers: dict[str, str] | None = None,
        body: str | bytes | None = None,
        params: dict[str, str] | None = None,
        parse_response: bool = True,
        base_url: str | None = None,
        token: str | None = None,
    ) -> Any:
        self.calls.append(
            RecordedRequest(path=path, method=method, headers=headers, body=body)
        )
        return self._response


class RecordingAsyncHttpClient(AsyncHttpClient):
    def __init__(self, response: Any) -> None:
        super().__init__(token="test-qstash-token", retry=False)
        self.calls: list[RecordedRequest] = []
        self._response = response

    async def request(
        self,
        *,
        path: str,
        method: HttpMethod,
        headers: dict[str, str] | None = None,
        body: str | bytes | None = None,
        params: dict[str, str] | None = None,
        parse_response: bool = True,
        base_url: str | None = None,
        token: str | None = None,
    ) -> Any:
        self.calls.append(
            RecordedRequest(path=path, method=method, headers=headers, body=body)
        )
        return self._response


def _llm_api(token: str = "test-secret-token") -> LlmApi:
    return {"name": "llm", "provider": openai(token)}


def test_publish_does_not_mutate_caller_headers() -> None:
    http = RecordingHttpClient({"messageId": "msg_1"})
    message_api = MessageApi(http)
    caller_headers = {"X-Custom": "1"}

    message_api.publish(
        api=_llm_api(),
        body="hello",
        headers=caller_headers,
    )

    assert caller_headers == {"X-Custom": "1"}
    sent_headers = http.calls[0].headers
    assert sent_headers is not None
    assert sent_headers["Upstash-Forward-Authorization"] == "Bearer test-secret-token"
    assert sent_headers["Upstash-Forward-X-Custom"] == "1"


def test_publish_json_does_not_mutate_caller_headers() -> None:
    http = RecordingHttpClient({"messageId": "msg_2"})
    message_api = MessageApi(http)
    caller_headers = {"X-Custom": "1"}

    message_api.publish_json(
        api=_llm_api(),
        body={"hello": "world"},
        headers=caller_headers,
    )

    assert caller_headers == {"X-Custom": "1"}
    sent_headers = http.calls[0].headers
    assert sent_headers is not None
    assert sent_headers["Upstash-Forward-Authorization"] == "Bearer test-secret-token"
    assert sent_headers["Upstash-Forward-X-Custom"] == "1"


def test_enqueue_does_not_mutate_caller_headers() -> None:
    http = RecordingHttpClient({"messageId": "msg_3"})
    message_api = MessageApi(http)
    caller_headers = {"X-Custom": "1"}

    message_api.enqueue(
        queue="test-queue",
        api=_llm_api(),
        body="hello",
        headers=caller_headers,
    )

    assert caller_headers == {"X-Custom": "1"}
    sent_headers = http.calls[0].headers
    assert sent_headers is not None
    assert sent_headers["Upstash-Forward-Authorization"] == "Bearer test-secret-token"
    assert sent_headers["Upstash-Forward-X-Custom"] == "1"


def test_enqueue_json_does_not_mutate_caller_headers() -> None:
    http = RecordingHttpClient({"messageId": "msg_4"})
    message_api = MessageApi(http)
    caller_headers = {"X-Custom": "1"}

    message_api.enqueue_json(
        queue="test-queue",
        api=_llm_api(),
        body={"hello": "world"},
        headers=caller_headers,
    )

    assert caller_headers == {"X-Custom": "1"}
    sent_headers = http.calls[0].headers
    assert sent_headers is not None
    assert sent_headers["Upstash-Forward-Authorization"] == "Bearer test-secret-token"
    assert sent_headers["Upstash-Forward-X-Custom"] == "1"


def test_batch_and_prepare_batch_do_not_mutate_caller_headers() -> None:
    shared_headers = {"X-Custom": "1"}
    raw_body = prepare_batch_message_body(
        [
            BatchRequest(api=_llm_api(), body="hi", headers=shared_headers),
            BatchRequest(url="https://example.com", body="ok", headers=shared_headers),
        ]
    )

    assert shared_headers == {"X-Custom": "1"}
    payload = json.loads(raw_body)
    assert (
        payload[0]["headers"]["Upstash-Forward-Authorization"]
        == "Bearer test-secret-token"
    )
    assert "Upstash-Forward-Authorization" not in payload[1]["headers"]

    http = RecordingHttpClient([{"messageId": "msg_5"}, {"messageId": "msg_6"}])
    message_api = MessageApi(http)
    message_api.batch_json(
        [
            BatchJsonRequest(api=_llm_api(), body={"msg": 1}, headers=shared_headers),
            BatchJsonRequest(
                url="https://example.com", body={"msg": 2}, headers=shared_headers
            ),
        ]
    )

    assert shared_headers == {"X-Custom": "1"}
    batch_payload = json.loads(str(http.calls[0].body))
    assert (
        batch_payload[0]["headers"]["Upstash-Forward-Authorization"]
        == "Bearer test-secret-token"
    )
    assert "Upstash-Forward-Authorization" not in batch_payload[1]["headers"]


def test_publish_error_still_leaves_caller_headers_unmutated() -> None:
    http = RecordingHttpClient({"messageId": "msg_err"})
    message_api = MessageApi(http)
    caller_headers = {"X-Custom": "1"}

    with pytest.raises(QStashError):
        message_api.publish(
            url="https://example.com",
            api=_llm_api(),
            body="hello",
            headers=caller_headers,
        )

    assert caller_headers == {"X-Custom": "1"}


@pytest.mark.asyncio
async def test_async_publish_and_enqueue_do_not_mutate_caller_headers() -> None:
    http = RecordingAsyncHttpClient({"messageId": "msg_async_1"})
    message_api = AsyncMessageApi(http)
    caller_headers = {"X-Custom": "1"}

    await message_api.publish(api=_llm_api(), body="hello", headers=caller_headers)
    assert caller_headers == {"X-Custom": "1"}

    await message_api.publish_json(
        api=_llm_api(), body={"hello": "world"}, headers=caller_headers
    )
    assert caller_headers == {"X-Custom": "1"}

    await message_api.enqueue(
        queue="test-queue", api=_llm_api(), body="hello", headers=caller_headers
    )
    assert caller_headers == {"X-Custom": "1"}

    await message_api.enqueue_json(
        queue="test-queue",
        api=_llm_api(),
        body={"hello": "world"},
        headers=caller_headers,
    )
    assert caller_headers == {"X-Custom": "1"}

    for call in http.calls:
        assert call.headers is not None
        assert (
            call.headers["Upstash-Forward-Authorization"] == "Bearer test-secret-token"
        )
        assert call.headers["Upstash-Forward-X-Custom"] == "1"


@pytest.mark.asyncio
async def test_async_batch_does_not_mutate_caller_headers() -> None:
    http = RecordingAsyncHttpClient([{"messageId": "msg_a1"}, {"messageId": "msg_a2"}])
    message_api = AsyncMessageApi(http)
    shared_headers = {"X-Custom": "1"}

    await message_api.batch(
        [
            BatchRequest(api=_llm_api(), body="hi", headers=shared_headers),
            BatchRequest(url="https://example.com", body="ok", headers=shared_headers),
        ]
    )
    assert shared_headers == {"X-Custom": "1"}

    await message_api.batch_json(
        [
            BatchJsonRequest(api=_llm_api(), body={"msg": 1}, headers=shared_headers),
            BatchJsonRequest(
                url="https://example.com", body={"msg": 2}, headers=shared_headers
            ),
        ]
    )
    assert shared_headers == {"X-Custom": "1"}
