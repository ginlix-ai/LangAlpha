"""The knowledge base is reached only where the Drive is on as well
(``knows_kb``), while ``org_library``, which organization skills share,
needs no Drive."""

from unittest.mock import AsyncMock

import pytest

from src.config.models import FeatureFlagOverride, InfrastructureConfig
from src.server.services import features
from src.server.services.account_contract import Account, Org
from src.server.services.drive import access
import src.config.features as features_config
from src.config.features import knows_kb


def _config(monkeypatch, *, drive: bool) -> None:
    cfg = InfrastructureConfig(
        features={
            "teams": FeatureFlagOverride(enabled=True),
            "org_library": FeatureFlagOverride(enabled=True),
            "drive": FeatureFlagOverride(enabled=drive),
        }
    )
    monkeypatch.setattr(features_config, "get_infrastructure_config", lambda: cfg)
    monkeypatch.setattr(features, "read_feature_overrides", AsyncMock(return_value={}))
    monkeypatch.setattr(features, "_access_tier", AsyncMock(return_value=None))


def _member() -> features.Member:
    org = Org("o1", "Acme")
    account = Account(org=org, features={"org_library": True, "drive": True})
    return features.Member(account, org, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(("drive", "known"), [(True, True), (False, False)])
async def test_the_knowledge_base_follows_the_drive(monkeypatch, drive, known):
    _config(monkeypatch, drive=drive)
    member = _member()
    assert await access.knows("u", member) is known
    assert await features.feature_enabled_for_account("u", "org_library", member.account)
    assert await access.knows("u", None) is False


def test_a_holder_reaches_the_knowledge_base_only_with_the_drive_on(monkeypatch):
    _config(monkeypatch, drive=False)
    flags = features.org_flags(_member().account)
    assert flags["drive"] is False and not knows_kb(flags)
