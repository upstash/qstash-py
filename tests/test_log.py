import httpx
import pytest

from qstash import QStash


def test_list_logs_does_not_print(capsys: pytest.CaptureFixture[str]) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v2/events"
        return httpx.Response(
            200,
            json={
                "cursor": "next",
                "events": [
                    {
                        "time": 1,
                        "messageId": "msg_1",
                        "state": "DELIVERED",
                        "url": "https://example.com",
                        "header": {"Authorization": ["Bearer secret"]},
                    }
                ],
            },
        )

    client = QStash("token", base_url="http://localhost:1", retry=False)
    client.http._client = httpx.Client(transport=httpx.MockTransport(handler))

    res = client.log.list()

    assert res.cursor == "next"
    assert [log.message_id for log in res.logs] == ["msg_1"]
    assert capsys.readouterr().out == ""
