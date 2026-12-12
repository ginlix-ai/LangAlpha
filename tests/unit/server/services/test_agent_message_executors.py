"""The agent-message and stop-notice executors register again cleanly, as a
second app startup in one process registers them."""

from src.server.ports import outbox
from src.server.services.report_back import agent_message


def test_registering_twice_hands_the_outbox_the_same_executors():
    agent_message.register_outbox_executors()
    agent_message.register_outbox_executors()
    for hook_type in agent_message.PIPELINES:
        assert outbox._EXECUTORS[hook_type] is agent_message._EXECUTORS[hook_type]
