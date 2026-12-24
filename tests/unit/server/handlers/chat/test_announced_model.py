"""The model a run starts on, named on its stream's first frame."""

from __future__ import annotations

from src.llms.llm import LLM
from src.server.handlers.chat import agent_run


class _Catalog:
    def get_model_config(self, name):
        return {"display_name": "Model One"} if name == "model-1" else None


def test_the_first_frame_names_the_model_and_its_display_name(monkeypatch):
    monkeypatch.setattr(LLM, "get_model_config", classmethod(lambda cls: _Catalog()))
    assert agent_run._announced_model("model-1") == {
        "model": "model-1",
        "model_name": "Model One",
    }


def test_a_model_the_catalog_lacks_is_named_by_its_id(monkeypatch):
    monkeypatch.setattr(LLM, "get_model_config", classmethod(lambda cls: _Catalog()))
    assert agent_run._announced_model("other") == {
        "model": "other",
        "model_name": "other",
    }


def test_no_model_names_nothing():
    assert agent_run._announced_model(None) == {}


def test_the_first_frame_names_the_reasoning_level_the_run_sends(monkeypatch):
    monkeypatch.setattr(LLM, "get_model_config", classmethod(lambda cls: _Catalog()))
    assert agent_run._announced_model("model-1", "high") == {
        "model": "model-1",
        "model_name": "Model One",
        "reasoning_effort": "high",
    }


def test_a_model_with_no_levels_names_none(monkeypatch):
    monkeypatch.setattr(LLM, "get_model_config", classmethod(lambda cls: _Catalog()))
    assert "reasoning_effort" not in agent_run._announced_model("model-1", None)


def test_the_level_is_the_one_the_built_client_sends():
    """Read off the client's stamp: stepped down from the request where the
    model's ladder is shorter, so what runs rather than what was asked."""

    class _Client:
        metadata = {"manifest_model": "model-1", "reasoning_effort": "medium"}

    assert agent_run.run_effort(_Client(), "model-1") == "medium"


def test_a_client_built_later_names_the_models_default_level(monkeypatch):
    """A turn on the deployment's key with no level asked builds its client
    only when the agent is built, after the first frame: it sends the
    manifest's default, so that is the level named."""

    class _Defaults:
        def get_reasoning_effort_default(self, name):
            return "medium" if name == "model-1" else None

    monkeypatch.setattr(LLM, "get_model_config", classmethod(lambda cls: _Defaults()))
    assert agent_run.run_effort(None, "model-1") == "medium"
    assert agent_run.run_effort(None, "other") is None
