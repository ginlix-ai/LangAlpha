"""Tests for harness.agent.middleware.skills.lock module."""

import json

from harness.agent.middleware.skills.discovery import SkillMetadata
from harness.agent.middleware.skills.lock import (
    LOCK_FILE_VERSION,
    build_lock_entry,
    lock_entry_to_skill_metadata,
    parse_skills_lock,
)


def _make_skill_metadata(name: str = "test-skill", **overrides) -> SkillMetadata:
    base = SkillMetadata(
        path=f"/home/workspace/.agents/skills/{name}/SKILL.md",
        name=name,
        description=f"Test skill {name}",
        license="MIT",
        compatibility=None,
        metadata={"author": "test", "version": "1.0.0"},
        allowed_tools=["Read"],
        confirmed=True,
    )
    base.update(overrides)
    return base


class TestBuildLockEntry:
    def test_build_lock_entry_platform(self):
        meta = _make_skill_metadata("analytics")
        entry = build_lock_entry(
            meta,
            owner="platform",
            source="platform",
            source_type="platform",
            content_hash="sha256:abc123",
        )

        assert entry["name"] == "analytics"
        assert entry["description"] == "Test skill analytics"
        assert entry["owner"] == "platform"
        assert entry["source"] == "platform"
        assert entry["sourceType"] == "platform"
        assert entry["computedHash"] == "sha256:abc123"
        assert entry["confirmed"] is True
        assert entry["license"] == "MIT"
        assert entry["metadata"] == {"author": "test", "version": "1.0.0"}
        assert entry["allowed_tools"] == ["Read"]
        # Timestamps are ISO 8601 UTC strings
        assert entry["installedAt"].endswith("Z")
        assert entry["updatedAt"].endswith("Z")
        assert entry["installedAt"] == entry["updatedAt"]

    def test_build_lock_entry_user(self):
        meta = _make_skill_metadata("my-custom-skill")
        entry = build_lock_entry(
            meta,
            owner="user",
            source="https://github.com/user/skill-repo",
            source_type="github",
            content_hash="sha256:def456",
        )

        assert entry["owner"] == "user"
        assert entry["source"] == "https://github.com/user/skill-repo"
        assert entry["sourceType"] == "github"
        assert entry["computedHash"] == "sha256:def456"
        assert entry["name"] == "my-custom-skill"

    def test_build_lock_entry_defaults(self):
        """Default kwargs produce a platform entry with empty hash."""
        meta = _make_skill_metadata("default-skill")
        entry = build_lock_entry(meta)

        assert entry["owner"] == "platform"
        assert entry["source"] == "platform"
        assert entry["sourceType"] == "platform"
        assert entry["computedHash"] == ""

    def test_build_lock_entry_missing_optional_fields(self):
        """Metadata with no license or metadata dict still works."""
        meta = _make_skill_metadata(
            "bare-skill", license=None, metadata={}, allowed_tools=[]
        )
        entry = build_lock_entry(meta, owner="platform", content_hash="sha256:000")

        assert entry["license"] is None
        assert entry["metadata"] == {}
        assert entry["allowed_tools"] == []


class TestParseSkillsLock:
    def test_parse_skills_lock_valid(self):
        skill_entry = {
            "name": "research",
            "description": "Research skill",
            "owner": "platform",
            "source": "platform",
            "sourceType": "platform",
            "computedHash": "sha256:aaa",
            "confirmed": True,
            "license": "MIT",
            "metadata": {},
            "allowed_tools": ["Read", "Bash"],
            "installedAt": "2026-01-01T00:00:00Z",
            "updatedAt": "2026-01-01T00:00:00Z",
        }
        lock_json = json.dumps(
            {"version": LOCK_FILE_VERSION, "skills": {"research": skill_entry}}
        )

        result = parse_skills_lock(lock_json)

        assert "research" in result
        assert result["research"]["name"] == "research"
        assert result["research"]["owner"] == "platform"
        assert result["research"]["allowed_tools"] == ["Read", "Bash"]

    def test_parse_skills_lock_corrupt_json(self):
        result = parse_skills_lock("{this is not valid json!!!")
        assert result == {}

    def test_parse_skills_lock_wrong_version(self):
        lock_json = json.dumps({"version": 99, "skills": {}})
        result = parse_skills_lock(lock_json)
        assert result == {}

    def test_parse_skills_lock_empty_string(self):
        assert parse_skills_lock("") == {}

    def test_parse_skills_lock_whitespace_only(self):
        assert parse_skills_lock("   \n  ") == {}

    def test_parse_skills_lock_not_a_dict(self):
        result = parse_skills_lock(json.dumps([1, 2, 3]))
        assert result == {}

    def test_parse_skills_lock_skills_not_a_dict(self):
        lock_json = json.dumps({"version": LOCK_FILE_VERSION, "skills": "bad"})
        result = parse_skills_lock(lock_json)
        assert result == {}

    def test_parse_skills_lock_missing_skills_key(self):
        lock_json = json.dumps({"version": LOCK_FILE_VERSION})
        result = parse_skills_lock(lock_json)
        assert result == {}


class TestLockEntryToSkillMetadata:
    def test_lock_entry_to_skill_metadata(self):
        """Round-trip: SkillMetadata -> lock entry -> SkillMetadata."""
        original_meta = _make_skill_metadata("round-trip")
        entry = build_lock_entry(
            original_meta,
            owner="platform",
            source="platform",
            source_type="platform",
            content_hash="sha256:rtrip",
        )

        skill_path = "/sandbox/.agents/skills/round-trip/SKILL.md"
        restored = lock_entry_to_skill_metadata(entry, skill_path)

        assert restored["path"] == skill_path
        assert restored["name"] == "round-trip"
        assert restored["description"] == original_meta["description"]
        assert restored["license"] == original_meta["license"]
        assert restored["compatibility"] is None  # Not stored in lock
        assert restored["metadata"] == original_meta["metadata"]
        assert restored["allowed_tools"] == original_meta["allowed_tools"]
        assert restored["confirmed"] is True

    def test_lock_entry_to_skill_metadata_unconfirmed(self):
        meta = _make_skill_metadata("unconf", confirmed=False)
        entry = build_lock_entry(meta, owner="user", content_hash="sha256:x")

        restored = lock_entry_to_skill_metadata(entry, "/some/path")
        assert restored["confirmed"] is False

    def test_lock_entry_to_skill_metadata_copies_collections(self):
        """Returned metadata/allowed_tools are new list/dict instances."""
        meta = _make_skill_metadata("copy-test")
        entry = build_lock_entry(meta, content_hash="sha256:copy")

        restored = lock_entry_to_skill_metadata(entry, "/path")

        assert restored["metadata"] == entry["metadata"]
        assert restored["metadata"] is not entry["metadata"]
        assert restored["allowed_tools"] == entry["allowed_tools"]
        assert restored["allowed_tools"] is not entry["allowed_tools"]
