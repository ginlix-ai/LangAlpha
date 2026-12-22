"""The bundles on disk, as the Plugins page sees them."""

from __future__ import annotations

import json
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config import plugins as bundle_reader
from src.server.services.plugins import bundled
from src.server.services.plugins.bundled import list_bundled, server_icon_source


def _write(root: Path, name: str, *, manifest: dict, mcp: dict | None = None) -> Path:
    bundle = root / name
    bundle.mkdir(parents=True)
    (bundle / "plugin.json").write_text(json.dumps(manifest))
    if mcp is not None:
        (bundle / "mcp.json").write_text(json.dumps(mcp))
    return bundle


def _write_skill(bundle: Path, name: str) -> None:
    (bundle / "skills" / name).mkdir(parents=True, exist_ok=True)
    (bundle / "skills" / name / "SKILL.md").write_text("# skill")


def _manifest(name: str, **extension) -> dict:
    return {
        "$schema": "https://agent-plugins.org/schemas/1.0.0/plugin.schema.json",
        "name": name,
        "description": f"the {name} bundle",
        "version": "1.2.3",
        "author": {"name": "LangAlpha"},
        "keywords": ["finance", 7],
        "extensions": {"ai.langalpha": extension} if extension else {},
    }


@pytest.fixture
def bundles_dir(monkeypatch, tmp_path):
    root = tmp_path / "plugins"
    root.mkdir()
    monkeypatch.setattr(bundle_reader, "BUNDLES_DIR", root)
    bundle_reader._skill_needs.cache_clear()
    yield root
    bundle_reader._skill_needs.cache_clear()


class TestTheMark:
    """A wrapper bundle's mark is published as a handle; ours name none."""

    @pytest.mark.asyncio
    async def test_only_a_declared_site_is_published(self, bundles_dir):
        _write(bundles_dir, "ours", manifest=_manifest("ours"))
        _write(bundles_dir, "blank", manifest=_manifest("blank", icon="   "))
        _write(bundles_dir, "wrapper", manifest=_manifest("wrapper", icon="example.test"))

        async def minted(source):
            return None if source is None else f"handle:{source}"

        with patch.object(bundled, "source_icon_url", minted):
            urls = {i.name: i.icon_url for i in await list_bundled()}
        assert urls == {"blank": None, "ours": None, "wrapper": "handle:example.test"}

    def test_a_server_wears_the_bundle_mark_only_when_it_is_a_mark(self, bundles_dir):
        _write(bundles_dir, "site", manifest=_manifest("site", icon="example.test"))
        _write(bundles_dir, "junk", manifest=_manifest("junk", icon="not a site"))
        assert server_icon_source("site", "any") == "example.test"
        assert server_icon_source("junk", "any") is None


class TestListing:
    @pytest.mark.asyncio
    async def test_filtered_bundle_keeps_its_switch_when_boot_ownership_is_incomplete(
        self, bundles_dir, monkeypatch
    ):
        from src.server import runtime

        _write(
            bundles_dir, "tools", manifest=_manifest("tools"),
            mcp={"mcpServers": {"search": {"type": "stdio", "command": "demo"}}},
        )
        owners = bundled.component_owners()
        monkeypatch.setattr(runtime, "bundle_owners", owners)
        withheld = {"mcp": {"search"}}
        assert await list_bundled({"tools"}, withheld) == []

        # The skills directory failed to read at boot. The manifest still reads.
        monkeypatch.setattr(
            runtime, "bundle_owners", replace(owners, unreadable=frozenset({"tools"}))
        )
        (card,) = await list_bundled({"tools"}, withheld)
        assert not card.enabled
        assert card.components == []

    @pytest.mark.asyncio
    async def test_plugin_cards_hide_deployment_disables_but_keep_account_switches(
        self, bundles_dir, monkeypatch
    ):
        from harness.config.utils import create_mcp_config
        from src.server import runtime
        from src.server.app import plugins
        from src.server.database.account_disables import AccountDisables

        def bundle(name, *servers, **extension):
            return _write(
                bundles_dir, name, manifest=_manifest(name, **extension),
                mcp={"mcpServers": {s: {"type": "stdio", "command": "demo"} for s in servers}},
            )

        bundle("partial", "search", "lookup")
        bundle("hidden", "read", "write")
        bundle("empty")
        bundle("switched-off", "notes")
        mixed = bundle("mixed", "export", skills={"xlsx": {"needs_servers": []}})
        _write_skill(mixed, "xlsx")
        mcp = create_mcp_config({
            "tool_discovery_enabled": True,
            "servers": [
                {"name": name, "enabled": False} for name in ("search", "read", "write", "export")
            ],
        })
        monkeypatch.setattr(runtime, "agent_config", SimpleNamespace(mcp=mcp))
        switches = AccountDisables(
            servers=frozenset({"lookup"}), bundles=frozenset({"switched-off"})
        )
        monkeypatch.setattr(plugins, "list_account_disables", AsyncMock(return_value=switches))
        monkeypatch.setattr(plugins, "list_plugins", AsyncMock(return_value=[]))
        monkeypatch.setattr(plugins, "_components_by_plugin", AsyncMock(return_value={}))

        response = await plugins.list_plugins_endpoint("user-1")
        cards = {p.name: p for p in response.plugins}
        assert "hidden" not in cards
        assert cards["partial"].enabled
        assert [c.name for c in cards["partial"].components] == ["lookup"]
        assert not cards["switched-off"].enabled
        assert [c.name for c in cards["switched-off"].components] == ["notes"]
        assert [(c.kind, c.name) for c in cards["mixed"].components] == [("skill", "xlsx")]
        assert cards["empty"].components == []

    @pytest.mark.asyncio
    async def test_a_bundle_reads_as_a_plugin(self, bundles_dir):
        bundle = _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        _write_skill(bundle, "xlsx")  # a registered skill: the listing links it
        (info,) = await list_bundled()
        assert (info.name, info.version, info.source_type) == (
            "market", "1.2.3", "bundled",
        )
        assert info.author == "LangAlpha"
        assert info.enabled is True
        assert info.source_ref is None
        # Non-string keywords are dropped rather than failing the whole row.
        assert info.keywords == ["finance"]
        assert [(c.kind, c.name) for c in info.components] == [
            ("mcp", "price"), ("skill", "xlsx"),
        ]

    def test_the_skill_directories_are_the_skills(self, bundles_dir):
        # A manifest claim is not one of them. The directory is the whole
        # answer, so a bundle cannot list a skill whose files it does not
        # carry, and a directory without a SKILL.md is not a skill.
        #
        # Asked of ownership rather than of the listing: a disable subtracts
        # everything the bundle brought, so this reader is the unfiltered one.
        # What the detail view advertises is a narrower question, and
        # TestAComponentLinkAlwaysLandsSomewhere holds that end.
        from src.server.services.plugins.bundled import component_owners

        bundle = _write(bundles_dir, "ours", manifest=_manifest("ours", skills=["claimed"]))
        _write_skill(bundle, "beta")
        _write_skill(bundle, "alpha")
        (bundle / "skills" / "no-skill-md").mkdir()
        assert component_owners().skills == {"alpha": "ours", "beta": "ours"}

    @pytest.mark.asyncio
    async def test_a_nameless_manifest_is_skipped_not_fatal(self, bundles_dir):
        _write(bundles_dir, "broken", manifest={"description": "no name"})
        _write(bundles_dir, "ours", manifest=_manifest("ours"))
        assert [i.name for i in await list_bundled()] == ["ours"]

    @pytest.mark.asyncio
    async def test_an_unparseable_manifest_is_skipped_not_fatal(self, bundles_dir):
        broken = _write(bundles_dir, "broken", manifest=_manifest("broken"))
        (broken / "plugin.json").write_text("{ not json")
        _write(bundles_dir, "ours", manifest=_manifest("ours"))
        assert [i.name for i in await list_bundled()] == ["ours"]

    @pytest.mark.parametrize(
        "bad",
        [
            {"keywords": 7},
            {"version": 7},
            {"homepage": [1, 2]},
            {"author": {"name": ["not", "a", "name"]}},
            {"description": {"long": "form"}},
        ],
    )
    @pytest.mark.asyncio
    async def test_a_wrongly_typed_field_costs_the_field_not_the_row(
        self, bundles_dir, bad
    ):
        # A shipped plugin.json is read straight off disk -- an uploaded one is
        # schema-validated at install, this one never is. So the listing has to
        # survive a hand-edit that put the wrong type in a field. Only the name
        # is load-bearing: everything else here is decoration, and dropping the
        # decoration beats dropping the package the reader came to find.
        _write(bundles_dir, "broken", manifest={**_manifest("broken"), **bad})
        _write(bundles_dir, "ours", manifest=_manifest("ours"))
        assert {i.name for i in await list_bundled()} == {"broken", "ours"}

    @pytest.mark.asyncio
    async def test_a_missing_directory_is_survivable(self, monkeypatch, tmp_path):
        monkeypatch.setattr(bundle_reader, "BUNDLES_DIR", tmp_path / "gone")
        assert await list_bundled() == []


class TestTheNameIsReservedAgainstInstalls:
    """A shipped name cannot also be an installed plugin's name.

    Nothing else stops it: a bundle has no row, so install's duplicate check
    looks in ``user_plugins`` and finds nothing. Both would then answer to the
    same name on every route that addresses a package by one, and the enable
    toggle would reach only whichever the endpoint tried first.
    """

    @pytest.mark.asyncio
    async def test_installing_over_a_shipped_name_is_refused(self, bundles_dir):
        from src.server.services.plugins.lifecycle import install_plugin_package

        _write(bundles_dir, "yfinance", manifest=_manifest("yfinance"))
        package = SimpleNamespace(name="yfinance")
        # No DB patched on purpose: the refusal has to come before the first
        # read, so a package that can never be installed never opens a
        # connection or takes the per-user advisory lock.
        with pytest.raises(ValueError, match="already ships"):
            await install_plugin_package(
                "u-1", package, source_type="zip", source_ref=None
            )

    @pytest.mark.asyncio
    async def test_a_free_name_reaches_the_duplicate_check(self, bundles_dir):
        from src.server.services.plugins import lifecycle

        _write(bundles_dir, "yfinance", manifest=_manifest("yfinance"))
        package = SimpleNamespace(name="not-shipped")
        with (
            patch.object(lifecycle, "plugin_fan_out_lock", lambda _: nullcontext()),
            patch.object(
                lifecycle, "get_plugin",
                AsyncMock(return_value={"name": "not-shipped"}),
            ),
        ):
            with pytest.raises(ValueError, match="already installed"):
                await lifecycle.install_plugin_package(
                    "u-1", package, source_type="zip", source_ref=None
                )


class TestTheShippedBundlesAreIntact:
    """The real ``plugins/`` directory, with no fixture in front of it.

    Every other class here builds its bundles in ``tmp_path``, so the tree we
    actually ship is only ever read at runtime. It fails quietly in both
    directions that matter. A ``plugin.json`` that stops parsing costs the
    package its row on the Plugins page while its servers keep loading from
    ``mcp.json`` -- the user sees a shorter list, not an error -- and it drops
    out of ``component_owners``, so its skills and servers lose the attribution
    the per-package switch is keyed on. A name claimed by two bundles keeps the
    first and logs the second. Both are one hand-edit away and neither is
    reachable from a fixture.
    """

    @pytest.mark.asyncio
    async def test_every_bundle_on_disk_reaches_the_page(self):
        listed = {info.name for info in await list_bundled()}
        on_disk = {b.name for b in bundle_reader.bundles()}
        assert len(listed) == len(on_disk), (
            f"{len(on_disk) - len(listed)} bundle(s) missing from the listing; "
            f"on disk {sorted(on_disk)}, listed {sorted(listed)}"
        )

    def test_no_two_bundles_claim_the_same_component(self):
        from harness.agent.middleware.skills.registry import absent_skills
        from src.server.services.plugins.bundled import component_owners

        # A pack's skill where it does not run is no bundle's, so not counted.
        left_out = absent_skills()
        claimed_servers, claimed_skills = [], []
        for bundle in bundle_reader.bundles():
            claimed_servers += list(bundle.servers)
            skills = bundle.path / "skills"
            if skills.is_dir():
                claimed_skills += [
                    d.name
                    for d in skills.iterdir()
                    if (d / "SKILL.md").is_file() and d.name not in left_out
                ]

        owners = component_owners()
        assert len(owners.servers) == len(claimed_servers), (
            f"two bundles claim a server: {sorted(claimed_servers)}"
        )
        assert len(owners.skills) == len(claimed_skills), (
            f"two bundles claim a skill: {sorted(claimed_skills)}"
        )


class TestBothProjectionsAnswerTheSameQuestions:
    """One panel draws an installed package and a shipped one.

    ``PluginInfo`` is filled by two functions that share no code -- one reads a
    manifest off disk, the other reads the copy stored with the row -- and
    ``PluginDetail`` renders whichever it is handed. A field only one of them
    copies does not read as a gap in the code; it reads as a package that
    declared less than it did.
    """

    _MANIFEST = {
        "name": "same",
        "description": "one description",
        "version": "1.2.3",
        "author": {"name": "LangAlpha"},
        "homepage": "https://home.test",
        "repository": "https://repo.test",
        "license": "MIT",
        "keywords": ["finance"],
    }

    @pytest.mark.asyncio
    async def test_the_same_manifest_projects_the_same_metadata(self, bundles_dir):
        from src.server.models.plugin import plugin_row_to_info

        _write(bundles_dir, "same", manifest=self._MANIFEST)
        (shipped,) = await list_bundled()
        installed = plugin_row_to_info(
            {
                "name": "same",
                "version": "1.2.3",
                "manifest": self._MANIFEST,
                "source_type": "zip",
                "source_ref": None,
                "enabled": True,
            }
        )
        described = (
            "description", "version", "author", "homepage",
            "repository", "license", "keywords",
        )
        assert {f: getattr(installed, f) for f in described} == {
            f: getattr(shipped, f) for f in described
        }


class TestAnUnreadableBundleCannotSilentlyReEnableItself:
    """A disable that cannot be enforced has to say so, not answer "nothing".

    ``bundles()`` re-reads disk on every call while the MCP server set is
    frozen at startup, so the two can disagree: a manifest that stops reading
    after the process came up leaves an empty server map, and an empty map
    subtracts nothing. The user's switched-off server becomes callable again
    and the only trace is a log line. A partial write does it, and so does a
    transient OSError.
    """

    def _owners(self, bundles_dir):
        from src.server.services.plugins.bundled import component_owners

        return component_owners()

    def test_a_healthy_bundle_answers_for_its_own_components(self, bundles_dir):
        _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        servers, _ = self._owners(bundles_dir).owned_by({"market"})
        assert servers == frozenset({"price"})

    @pytest.mark.parametrize("broken", ["mcp.json", "plugin.json"])
    def test_an_unreadable_manifest_refuses_instead_of_answering_empty(
        self, bundles_dir, broken
    ):
        from src.server.services.plugins.bundled import BundleOwnershipUnavailable

        bundle = _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        (bundle / broken).write_text("{ not json")
        with pytest.raises(BundleOwnershipUnavailable):
            self._owners(bundles_dir).owned_by({"market"})

    def test_a_missing_mcp_json_is_not_a_read_failure(self, bundles_dir):
        # The ordinary skills-only bundle. Absent is an answer; unreadable is
        # not, and conflating them is what this whole class is about.
        bundle = _write(bundles_dir, "research", manifest=_manifest("research"))
        _write_skill(bundle, "valuation")
        _, skills = self._owners(bundles_dir).owned_by({"research"})
        assert skills == frozenset({"valuation"})

    def test_one_broken_bundle_does_not_block_a_disable_on_another(
        self, bundles_dir
    ):
        broken = _write(
            bundles_dir, "broken", manifest=_manifest("broken"),
            mcp={"mcpServers": {"x": {"type": "stdio", "command": "uv"}}},
        )
        (broken / "mcp.json").write_text("{ not json")
        _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        servers, _ = self._owners(bundles_dir).owned_by({"market"})
        assert servers == frozenset({"price"})

    def test_a_bundle_with_no_name_at_all_blocks_nothing(self, bundles_dir):
        # No plugin.json means no name, which means no page row and no disable
        # anyone could have written. That is not the anonymous case.
        (bundles_dir / "nameless").mkdir()
        _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        servers, _ = self._owners(bundles_dir).owned_by({"market"})
        assert servers == frozenset({"price"})


class TestEnforcementReadsTheBootSnapshot:
    """A withdrawal answers for the servers this process is actually running.

    ``component_owners`` re-reads disk on every call so the Plugins page shows
    an edited manifest at once, but the MCP server set was composed once at
    startup. A bundle that stops being readable as itself afterwards -- the
    directory removed, the whole plugin renamed -- leaves the live map unable
    to name it while its server is still being launched, so a disable keyed on
    that name subtracts nothing and the switched-off server comes back. The
    unreadable-manifest guard does not catch this one: a bundle that is simply
    gone is absent from ``unreadable`` too.
    """

    def test_a_bundle_removed_after_boot_still_enforces_its_disable(
        self, bundles_dir, monkeypatch
    ):
        from src.server import runtime
        from src.server.services.plugins.bundled import (
            component_owners,
            enforcement_owners,
        )

        bundle = _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        monkeypatch.setattr(runtime, "bundle_owners", component_owners())

        for child in sorted(bundle.iterdir()):
            child.unlink()
        bundle.rmdir()

        assert component_owners().owned_by({"market"}) == (
            frozenset(),
            frozenset(),
        )
        servers, _ = enforcement_owners().owned_by({"market"})
        assert servers == frozenset({"price"})

    def test_without_a_snapshot_it_reads_disk(self, bundles_dir, monkeypatch):
        """The CLI and the tests never run lifespan; both still get an answer."""
        from src.server import runtime
        from src.server.services.plugins.bundled import enforcement_owners

        monkeypatch.setattr(runtime, "bundle_owners", None)
        _write(
            bundles_dir, "market", manifest=_manifest("market"),
            mcp={"mcpServers": {"price": {"type": "stdio", "command": "uv"}}},
        )
        servers, _ = enforcement_owners().owned_by({"market"})
        assert servers == frozenset({"price"})


class TestASkillDirectoryThatWillNotOpen:
    """An unenumerable ``skills/`` is unreadable, not empty.

    ``component_owners`` runs during lifespan, so an ``OSError`` out of
    ``iterdir`` -- a directory the process cannot read, or one swapped out
    underneath it -- used to abort startup instead of costing one bundle. The
    quieter half is worse: answering "no skills" would let a disable keyed on
    that bundle subtract nothing and hand the skills back switched on.
    """

    def test_one_unreadable_directory_does_not_take_down_the_read(
        self, bundles_dir, monkeypatch
    ):
        from src.server.services.plugins.bundled import component_owners

        _write(bundles_dir, "market", manifest=_manifest("market"))
        _write_skill(bundles_dir / "market", "price-check")
        _write(bundles_dir, "research", manifest=_manifest("research"))
        _write_skill(bundles_dir / "research", "deep-dive")

        blocked = bundles_dir / "market" / "skills"
        real_iterdir = Path.iterdir

        def _iterdir(self):
            if self == blocked:
                raise PermissionError(13, "Permission denied")
            return real_iterdir(self)

        monkeypatch.setattr(Path, "iterdir", _iterdir)
        owners = component_owners()

        assert owners.skills == {"deep-dive": "research"}
        assert "market" in owners.unreadable

    def test_the_bundle_it_belongs_to_can_no_longer_be_enforced(
        self, bundles_dir, monkeypatch
    ):
        from src.server.services.plugins.bundled import (
            BundleOwnershipUnavailable,
            component_owners,
        )

        _write(bundles_dir, "market", manifest=_manifest("market"))
        _write_skill(bundles_dir / "market", "price-check")

        blocked = bundles_dir / "market" / "skills"
        real_iterdir = Path.iterdir

        def _iterdir(self):
            if self == blocked:
                raise PermissionError(13, "Permission denied")
            return real_iterdir(self)

        monkeypatch.setattr(Path, "iterdir", _iterdir)

        with pytest.raises(BundleOwnershipUnavailable):
            component_owners().owned_by({"market"})


class TestAComponentLinkAlwaysLandsSomewhere:
    """Every ref in the Components section is a link into another tab.

    Two directories would be a name with no row behind it: one the registry
    never publishes (shipped, but nothing loads it) and one it marks hidden,
    which is activated programmatically and never listed. The shipped set has
    one of each today -- ``alternative-data``'s ``x-api`` and
    ``langalpha-service``'s ``onboarding`` -- which is how the dead click got
    here, and why the filter asks the listing rather than the registry.
    """

    @pytest.mark.asyncio
    async def test_a_skill_the_listing_does_not_carry_is_not_advertised(
        self, bundles_dir
    ):
        from src.server.services.plugins.bundled import list_bundled

        _write(bundles_dir, "alt", manifest=_manifest("alt"))
        _write_skill(bundles_dir / "alt", "pdf")
        _write_skill(bundles_dir / "alt", "not-in-the-registry")
        # In the registry, but hidden: activated programmatically, never a row.
        _write_skill(bundles_dir / "alt", "onboarding")

        listed = {b.name: b for b in await list_bundled()}["alt"]
        names = {c.name for c in listed.components if c.kind == "skill"}

        assert names == {"pdf"}

    def test_ownership_still_counts_what_is_on_disk(self, bundles_dir):
        """A disable subtracts everything the bundle brought, listed or not."""
        from src.server.services.plugins.bundled import component_owners

        _write(bundles_dir, "alt", manifest=_manifest("alt"))
        _write_skill(bundles_dir / "alt", "not-in-the-registry")

        assert component_owners().skills == {"not-in-the-registry": "alt"}
