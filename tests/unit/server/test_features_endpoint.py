"""GET/PUT /api/v1/features — per-user feature-flag state and overrides.

DB access is patched at the service's imports (get/upsert preferences, cache
invalidation); resolution logic runs for real against the code catalog.
"""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app
from tests.unit.config.catalog import SAMPLE

USER_ID = "test-user-123"  # matches create_test_app's auth override


@pytest.fixture
def profile(monkeypatch):
    """Only the read under the profile lock may supply the values to merge."""
    conn = SimpleNamespace(transaction=nullcontext)
    locked = AsyncMock(return_value=None)
    monkeypatch.setattr("src.server.services.features.get_db_connection", lambda: nullcontext(conn))
    monkeypatch.setattr("src.server.services.features.lock_user_preferences", locked)
    return conn, locked


@pytest_asyncio.fixture
async def features_client():
    from src.server.app.features import router

    app = create_test_app(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


class TestGetFeatures:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("override", [None, False, True])
    async def test_bots_browser_and_finder_default_on_and_honor_saved_choices(
        self, features_client, override
    ):
        keys = ("bots", "browser", "finder_sync")
        prefs = {} if override is None else dict.fromkeys(keys, override)
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value=prefs),
        ):
            resp = await features_client.get("/api/v1/features")
        assert resp.status_code == 200
        by_key = {f["key"]: f for f in resp.json()["features"]}
        for key in keys:
            assert by_key[key]["gate"] == "opt_out"
            assert by_key[key]["enabled"] is (override is not False)
            assert by_key[key]["user_override"] is override

    @pytest.mark.asyncio
    async def test_lists_catalog_with_effective_state(self, features_client, sample_feature):
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value={}),
        ):
            resp = await features_client.get("/api/v1/features")
        assert resp.status_code == 200
        by_key = {f["key"]: f for f in resp.json()["features"]}
        mw = by_key[SAMPLE]
        assert mw["enabled"] is False  # opt_in: off until the user opts in
        assert mw["gate"] == "opt_in"
        assert mw["min_tier"] is None
        assert mw["user_override"] is None
        assert mw["label"] and mw["description"]
        assert mw["category"] == "chat"
        assert mw["guide"]["on_if"] and mw["guide"]["off_if"] and mw["guide"]["cost"]

    @pytest.mark.pack("finance")
    @pytest.mark.asyncio
    async def test_finance_lists_market_watch_under_chat_with_its_guide(
        self, features_client
    ):
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value={}),
        ):
            resp = await features_client.get("/api/v1/features")
        mw = {f["key"]: f for f in resp.json()["features"]}["market_watch"]
        assert mw["enabled"] is False  # opt_in: off until the user opts in
        assert mw["gate"] == "opt_in"
        assert mw["min_tier"] is None
        assert mw["user_override"] is None
        assert mw["label"] and mw["description"]
        assert mw["category"] == "chat"
        assert mw["guide"]["on_if"] and mw["guide"]["off_if"] and mw["guide"]["cost"]

    @pytest.mark.pack("finance")
    @pytest.mark.asyncio
    async def test_names_the_packs_the_server_runs(self, features_client):
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value={}),
        ):
            resp = await features_client.get("/api/v1/features")
        assert resp.json()["packs"] == ["finance"]

    @pytest.mark.asyncio
    async def test_names_no_pack_where_the_server_runs_none(
        self, features_client, without_finance
    ):
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value={}),
        ):
            resp = await features_client.get("/api/v1/features")
        assert resp.status_code == 200
        assert resp.json()["packs"] == []

    @pytest.mark.asyncio
    async def test_kill_switched_feature_is_omitted(self, features_client, sample_feature):
        """Deployment ``enabled: false`` hides every surface — the list must
        not advertise a toggle that can never turn on."""
        from src.config.features import FeatureGate, SystemFlag

        killed = SystemFlag(enabled=False, gate=FeatureGate.OPT_IN, min_tier=None)
        with (
            patch(
                "src.server.services.features.read_feature_overrides",
                new=AsyncMock(return_value={}),
            ),
            patch("src.server.services.features.system_flag", lambda key: killed),
        ):
            resp = await features_client.get("/api/v1/features")
        assert resp.status_code == 200
        assert all(
            f["key"] != SAMPLE for f in resp.json()["features"]
        )

    @pytest.mark.asyncio
    async def test_user_override_wins_and_is_reported(self, features_client, sample_feature):
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value={SAMPLE: True}),
        ):
            resp = await features_client.get("/api/v1/features")
        mw = {f["key"]: f for f in resp.json()["features"]}[SAMPLE]
        assert mw["enabled"] is True
        assert mw["user_override"] is True
        assert mw["gate"] == "opt_in"

    @pytest.mark.asyncio
    async def test_an_override_for_a_retired_feature_is_inert(self, features_client, sample_feature):
        """A feature leaves the catalog while users still hold overrides for it."""
        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(
                return_value={"retired_feature": False, SAMPLE: True}
            ),
        ):
            resp = await features_client.get("/api/v1/features")
        assert resp.status_code == 200
        by_key = {f["key"]: f for f in resp.json()["features"]}
        assert "retired_feature" not in by_key
        assert by_key[SAMPLE]["enabled"] is True


class TestPutFeatureOverride:
    @pytest.mark.asyncio
    async def test_sets_override_and_returns_new_state(self, features_client, sample_feature, profile):
        conn, locked = profile
        upsert = AsyncMock(return_value={})
        invalidate = AsyncMock()
        with (
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
            patch(
                "src.server.services.features.invalidate_user_prefs_cache",
                new=invalidate,
            ),
        ):
            resp = await features_client.put(
                f"/api/v1/features/{SAMPLE}", json={"enabled": True}
            )
        assert resp.status_code == 200
        # The override answers with the flags alone; the app keeps the packs it read.
        assert set(resp.json()) == {"features"}
        mw = {f["key"]: f for f in resp.json()["features"]}[SAMPLE]
        assert mw["enabled"] is True
        locked.assert_awaited_once_with(USER_ID, conn=conn)
        upsert.assert_awaited_once_with(
            USER_ID, other_preference={"feature_overrides": {SAMPLE: True}}, conn=conn
        )
        invalidate.assert_awaited_once_with(USER_ID)

    @pytest.mark.asyncio
    async def test_setting_one_keeps_a_concurrent_opt_out_and_retired_keys(
        self, features_client, sample_feature, profile
    ):
        conn, locked = profile
        saved = {"retired_feature": False, "finder_sync": False}
        locked.return_value = {"other_preference": {"feature_overrides": saved}}
        upsert = AsyncMock(return_value={})
        with (
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
            patch(
                "src.server.services.features.invalidate_user_prefs_cache",
                new=AsyncMock(),
            ),
        ):
            resp = await features_client.put(
                f"/api/v1/features/{SAMPLE}", json={"enabled": True}
            )
        assert resp.status_code == 200
        by_key = {f["key"]: f for f in resp.json()["features"]}
        assert by_key["finder_sync"]["enabled"] is False
        assert by_key[SAMPLE]["enabled"] is True
        locked.assert_awaited_once_with(USER_ID, conn=conn)
        upsert.assert_awaited_once_with(
            USER_ID,
            other_preference={
                "feature_overrides": {"retired_feature": False, "finder_sync": False, SAMPLE: True}
            },
            conn=conn,
        )

    @pytest.mark.asyncio
    async def test_clearing_last_override_deletes_the_key(self, features_client, sample_feature, profile):
        conn, locked = profile
        locked.return_value = {"other_preference": {"feature_overrides": {SAMPLE: True}}}
        upsert = AsyncMock(return_value={})
        with (
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
            patch(
                "src.server.services.features.invalidate_user_prefs_cache",
                new=AsyncMock(),
            ),
        ):
            resp = await features_client.put(
                f"/api/v1/features/{SAMPLE}", json={"enabled": None}
            )
        assert resp.status_code == 200
        by_key = {f["key"]: f for f in resp.json()["features"]}
        assert by_key[SAMPLE]["user_override"] is None
        assert by_key[SAMPLE]["enabled"] is False
        # Emptied dict is written as None so the DB layer deletes the field.
        locked.assert_awaited_once_with(USER_ID, conn=conn)
        upsert.assert_awaited_once_with(
            USER_ID, other_preference={"feature_overrides": None}, conn=conn
        )

    @pytest.mark.asyncio
    async def test_unknown_feature_404s(self, features_client):
        resp = await features_client.put(
            "/api/v1/features/no_such_feature", json={"enabled": True}
        )
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_non_opt_gate_403s(self, features_client, sample_feature):
        from src.config.features import FeatureGate, SystemFlag

        locked = SystemFlag(enabled=True, gate=FeatureGate.NONE, min_tier=None)
        with patch(
            "src.server.services.features.system_flag", lambda key: locked
        ):
            resp = await features_client.put(
                f"/api/v1/features/{SAMPLE}", json={"enabled": True}
            )
        assert resp.status_code == 403

    @pytest.mark.asyncio
    async def test_a_grant_is_not_the_users_to_set(self, features_client):
        from src.config.features import FeatureGate, SystemFlag

        granted_only = SystemFlag(enabled=True, gate=FeatureGate.GRANT, min_tier=None)
        upsert = AsyncMock()
        with (
            patch("src.server.services.features.system_flag", lambda key: granted_only),
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
        ):
            resp = await features_client.put(
                "/api/v1/features/browser", json={"enabled": True}
            )
        assert resp.status_code == 403
        upsert.assert_not_awaited()


class TestGrants:
    """Who holds a ``grant`` feature, which only another service reads or changes."""

    URL = "/api/v1/features/computer_sizes/grants"

    @pytest.fixture
    def service(self, monkeypatch):
        monkeypatch.setattr("src.server.utils.api._SERVICE_TOKEN", "svc")
        monkeypatch.setattr(
            "src.server.services.features.get_user", AsyncMock(return_value={"user_id": "u-1"})
        )
        return {"X-Service-Token": "svc"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("headers", [{}, {"X-Service-Token": "svc", "X-User-Id": USER_ID}])
    async def test_no_user_reaches_them(self, features_client, service, headers):
        for method, url in (("GET", self.URL), ("PUT", f"{self.URL}/{USER_ID}"), ("DELETE", f"{self.URL}/{USER_ID}")):
            assert (await features_client.request(method, url, headers=headers)).status_code == 401

    @pytest.mark.asyncio
    async def test_a_grant_keeps_the_users_own_settings_and_leaves_no_trace_once_taken_back(
        self, features_client, service, profile
    ):
        _, locked = profile
        upsert = AsyncMock()
        with (
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
            patch("src.server.services.features.invalidate_user_prefs_cache", new=AsyncMock()) as cleared,
            patch("src.server.services.features.read_feature_overrides", new=AsyncMock(return_value={})),
        ):
            for method, before, after in (
                ("PUT", {"browser": False}, {"browser": False, "computer_sizes": True}),
                ("DELETE", {"browser": False, "computer_sizes": True}, {"browser": False}),
            ):
                locked.return_value = {"other_preference": {"feature_overrides": before}}
                resp = await features_client.request(method, f"{self.URL}/u-1", headers=service)
                assert resp.status_code == 204
                assert upsert.await_args.args == ("u-1",)
                assert upsert.await_args.kwargs["other_preference"] == {"feature_overrides": after}
        assert cleared.await_count == 2

    @pytest.mark.asyncio
    async def test_only_a_grant_feature_and_a_real_user(self, features_client, service, monkeypatch):
        async def put(key):
            url = f"/api/v1/features/{key}/grants/u-1"
            return (await features_client.put(url, headers=service)).status_code

        assert await put("no_such_feature") == 404
        assert await put("browser") == 409
        monkeypatch.setattr("src.server.services.features.get_user", AsyncMock(return_value=None))
        assert await put("computer_sizes") == 404


class TestPlanGate:
    @pytest.mark.asyncio
    async def test_no_access_tier_fails_plan_gate_closed(
        self, features_client, monkeypatch, installing
    ):
        """A -1 no-access tier normalizes to None, so a plan-gated feature
        fails closed (resolves False) instead of leaking the sentinel."""
        import src.config.settings as settings_module
        from src.config.features import FeatureGate, FeatureSpec
        from tests.unit.config.catalog import add_feature

        add_feature(
            installing,
            FeatureSpec(
                key="pro_widget",
                label="Pro widget",
                description="tier-gated",
                enabled=True,
                gate=FeatureGate.PLAN,
                min_tier=2,
            ),
        )
        monkeypatch.setattr(settings_module, "HOST_MODE", "platform")

        async def _fetch(_user_id, tier):
            monkeypatch.setattr(
                "src.server.services.membership.access_tier",
                AsyncMock(return_value=tier),
            )
            with patch(
                "src.server.services.features.read_feature_overrides",
                new=AsyncMock(return_value={}),
            ):
                resp = await features_client.get("/api/v1/features")
            assert resp.status_code == 200
            return {f["key"]: f for f in resp.json()["features"]}["pro_widget"]

        # -1 (no platform access) → None path → fail closed.
        no_access = await _fetch(USER_ID, -1)
        assert no_access["gate"] == "plan"
        assert no_access["enabled"] is False

        # Unknown (the platform down, no membership on record) fails closed too.
        unknown = await _fetch(USER_ID, None)
        assert unknown["enabled"] is False

        # Positive control: a tier meeting min_tier flows through the same
        # wiring and unlocks the feature.
        granted = await _fetch(USER_ID, 2)
        assert granted["enabled"] is True


class TestOrganizationTier:
    @staticmethod
    def _member(**features):
        from src.server.services.account_contract import Account, Org

        return Account(org=Org(id="org-1", name="Acme"), features={"teams": True, **features})

    @pytest.mark.asyncio
    async def test_an_org_off_is_listed_as_the_orgs_and_refuses_the_users_toggle(
        self, features_client, sample_feature
    ):
        upsert = AsyncMock()
        with (
            patch(
                "src.server.services.account.account_for",
                new=AsyncMock(return_value=self._member(sample=False)),
            ),
            patch(
                "src.server.services.features.read_feature_overrides",
                new=AsyncMock(return_value={SAMPLE: True}),
            ),
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
        ):
            listed = await features_client.get("/api/v1/features")
            put = await features_client.put(
                f"/api/v1/features/{SAMPLE}", json={"enabled": True}
            )
        mw = {f["key"]: f for f in listed.json()["features"]}[SAMPLE]
        assert mw["enabled"] is False
        assert mw["set_by_organization"] is True
        assert put.status_code == 403
        assert "organization" in put.json()["detail"]
        upsert.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_teams_resolves_on_exactly_when_the_door_is_open(self):
        from src.server.services.account_contract import NO_ORG
        from src.server.services.features import effective_flags_for_user

        for account, expected in ((self._member(), True), (NO_ORG, False), (None, False)):
            with patch(
                "src.server.services.account.account_for",
                new=AsyncMock(return_value=account),
            ):
                flags = await effective_flags_for_user(USER_ID, {"teams": True})
            assert flags["teams"] is expected

    @pytest.mark.asyncio
    async def test_an_unknown_account_lists_every_feature_off_and_keeps_the_toggle(
        self, features_client, sample_feature, profile
    ):
        """Off, whatever the gate; the user's own setting is still theirs to save."""
        upsert = AsyncMock()
        with (
            patch(
                "src.server.services.account.account_for",
                new=AsyncMock(return_value=None),
            ),
            patch(
                "src.server.services.features.read_feature_overrides",
                new=AsyncMock(return_value={SAMPLE: True}),
            ),
            patch("src.server.services.features.upsert_user_preferences", new=upsert),
            patch("src.server.services.features.invalidate_user_prefs_cache", new=AsyncMock()),
        ):
            listed = await features_client.get("/api/v1/features")
            put = await features_client.put(
                f"/api/v1/features/{SAMPLE}", json={"enabled": True}
            )
        assert listed.status_code == 200
        assert not any(f["enabled"] for f in listed.json()["features"])
        assert put.status_code == 200
        upsert.assert_awaited_once()


class TestRequires:
    @staticmethod
    def _member(**features):
        from src.server.services.account_contract import Account, Org

        return Account(org=Org(id="org-1", name="Acme"), features={"teams": True, **features})

    @pytest.fixture
    def child(self, monkeypatch, installing):
        """A grant feature that requires ``teams``, on in the deployment."""
        import src.config.features as features_module
        from src.config.features import FeatureGate, FeatureSpec
        from src.config.models import FeatureFlagOverride, InfrastructureConfig
        from tests.unit.config.catalog import add_feature

        add_feature(
            installing,
            FeatureSpec(key="child", label="c", description="", enabled=True,
                        gate=FeatureGate.GRANT, requires=("teams",)),
        )
        cfg = InfrastructureConfig(features={"teams": FeatureFlagOverride(enabled=True)})
        monkeypatch.setattr(features_module, "get_infrastructure_config", lambda: cfg)

    @pytest.mark.asyncio
    async def test_a_child_of_teams_follows_the_door(self, child):
        from src.server.services.account_contract import NO_ORG
        from src.server.services.features import effective_flags_for_user

        cases = ((self._member(child=True), True), (NO_ORG, False), (None, False))
        for account, expected in cases:
            with patch(
                "src.server.services.account.account_for",
                new=AsyncMock(return_value=account),
            ):
                # A user grant alone never opens it while the door is shut.
                flags = await effective_flags_for_user(USER_ID, {"child": True})
            assert flags["child"] is expected, account

    @pytest.mark.asyncio
    async def test_the_listing_omits_a_child_whose_parent_is_kill_switched(
        self, child, features_client, monkeypatch
    ):
        import src.config.features as features_module
        from src.config.models import InfrastructureConfig

        with patch(
            "src.server.services.features.read_feature_overrides",
            new=AsyncMock(return_value={}),
        ):
            listed = await features_client.get("/api/v1/features")
            by_key = {f["key"]: f for f in listed.json()["features"]}
            assert by_key["child"]["requires"] == ["teams"]
            monkeypatch.setattr(
                features_module, "get_infrastructure_config", InfrastructureConfig
            )
            listed = await features_client.get("/api/v1/features")
        assert "child" not in {f["key"] for f in listed.json()["features"]}
