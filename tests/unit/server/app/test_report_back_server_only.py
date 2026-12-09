"""Only the server names the analyst a report-back run consumes.

A client that could set it would forge a report-back watch's clean-up. The
field reads either spelling, since a worker of the build before this one posts
the earlier one, so a client's copy under either is cleared.
"""

from unittest.mock import patch

import pytest

from src.server.app.threads import messaging
from src.server.models.chat import ChatRequest

_NAMES = ["report_back_analyst_thread_id", "report_back_ptc_thread_id"]


@pytest.mark.parametrize("name", _NAMES)
def test_a_client_cannot_name_the_analyst_a_report_back_consumes(name):
    request = ChatRequest.model_validate({"messages": [], name: "ptc-1"})
    with patch.object(messaging, "_is_service_request", return_value=False):
        cleared = messaging._client_body(request, object())
    assert cleared.report_back_analyst_thread_id is None
    assert "ptc-1" not in cleared.model_dump_json()


@pytest.mark.parametrize("name", _NAMES)
def test_the_server_keeps_the_analyst_it_names(name):
    request = ChatRequest.model_validate({"messages": [], name: "ptc-1"})
    with patch.object(messaging, "_is_service_request", return_value=True):
        assert messaging._client_body(request, object()) is request
    assert request.report_back_analyst_thread_id == "ptc-1"
