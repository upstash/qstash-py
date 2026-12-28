import httpx
import pytest

from qstash.http import HttpClient
from qstash.asyncio.http import AsyncHttpClient
from qstash.errors import QStashError


def test_successful_stream_remains_unread():
    response = httpx.Response(200, stream=httpx.ByteStream(b"stream contents"))
    client = HttpClient("token", False)
    client._client.close()
    client._client = httpx.Client(transport=httpx.MockTransport(lambda _: response))
    try:
        result = client.stream(path="/test", method="POST")
        assert result is response
        assert not result.is_stream_consumed
        result.close()
    finally:
        client._client.close()


def test_stream_error_includes_body_and_closes_response():
    response = httpx.Response(500, stream=httpx.ByteStream(b"upstream unavailable"))
    client = HttpClient("token", False)
    client._client.close()
    client._client = httpx.Client(transport=httpx.MockTransport(lambda _: response))
    try:
        with pytest.raises(QStashError, match="500.*upstream unavailable"):
            client.stream(path="/test", method="POST")
        assert response.is_closed
    finally:
        client._client.close()


@pytest.mark.asyncio
async def test_async_stream_error_includes_body_and_closes_response():
    response = httpx.Response(500, stream=httpx.ByteStream(b"upstream unavailable"))
    client = AsyncHttpClient("token", False)
    await client._client.aclose()
    client._client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: response)
    )
    try:
        with pytest.raises(QStashError, match="500.*upstream unavailable"):
            await client.stream(path="/test", method="POST")
        assert response.is_closed
    finally:
        await client._client.aclose()
