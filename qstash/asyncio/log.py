from typing import Literal, Optional, Union, overload

from qstash.asyncio.http import AsyncHttpClient
from qstash.log import (
    LogFilter,
    ListLogsResponse,
    ListMessageLogsResponse,
    parse_logs_response,
    parse_message_logs_response,
    prepare_list_logs_request_params,
)


class AsyncLogApi:
    def __init__(self, http: AsyncHttpClient) -> None:
        self._http = http

    @overload
    async def list(
        self,
        *,
        cursor: Optional[str] = None,
        count: Optional[int] = None,
        filter: Optional[LogFilter] = None,
        group_by: None = None,
    ) -> ListLogsResponse: ...

    @overload
    async def list(
        self,
        *,
        cursor: Optional[str] = None,
        count: Optional[int] = None,
        filter: Optional[LogFilter] = None,
        group_by: Literal["message_id"],
    ) -> ListMessageLogsResponse: ...

    async def list(
        self,
        *,
        cursor: Optional[str] = None,
        count: Optional[int] = None,
        filter: Optional[LogFilter] = None,
        group_by: Optional[Literal["message_id"]] = None,
    ) -> Union[ListLogsResponse, ListMessageLogsResponse]:
        """
        Lists all logs that happened, such as message creation or delivery.

        :param cursor: Optional cursor to start listing logs from.
        :param count: The maximum number of logs to return. Default and max
            is `1000`. When `group_by` is set, it is the number of messages,
            and default and max is `10`. It can't be more than `1` when
            grouping with a `message_id` filter.
        :param filter: Filter to use.
        :param group_by: Set to `"message_id"` to get each message once, with
            its metadata, its current state and the list of its log entries.
        """
        params = prepare_list_logs_request_params(
            cursor=cursor,
            count=count,
            filter=filter,
        )

        if group_by == "message_id":
            response = await self._http.request(
                path="/v2/logs/messages",
                method="GET",
                params=params,
            )

            return ListMessageLogsResponse(
                cursor=response.get("cursor"),
                messages=parse_message_logs_response(response["messages"]),
            )

        response = await self._http.request(
            path="/v2/events",
            method="GET",
            params=params,
        )

        logs = parse_logs_response(response["events"])

        return ListLogsResponse(
            cursor=response.get("cursor"),
            logs=logs,
        )
