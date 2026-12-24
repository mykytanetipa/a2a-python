from unittest.mock import AsyncMock, patch

from tests.server.routes.test_jsonrpc_dispatcher import (  # noqa: F401
    _make_send_message_request,
)
from tests.server.routes.test_jsonrpc_dispatcher import *  # noqa: F403


def test_deeply_nested_body_is_a_parse_error(client):
    with patch(
        'starlette.requests.Request.json',
        new=AsyncMock(side_effect=RecursionError('maximum recursion depth')),
    ):
        response = client.post('/', json=_make_send_message_request())

    assert response.json()['error']['code'] == -32700
