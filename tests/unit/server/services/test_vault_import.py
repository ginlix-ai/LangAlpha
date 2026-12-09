"""A .env file read as secrets: how it parses and what it refuses. Both doors
(the app and ``la vault import``) share this."""

from __future__ import annotations

import pytest

import src.server.services.vault_import as vi
from src.server.models.vault import MAX_SECRET_VALUE_LENGTH, EnvImport


def _plan(content: str, **kw) -> vi.EnvPlan:
    return vi.plan_import(EnvImport(content=content, **kw))


# -- parsing ----------------------------------------------------------------------


def test_interpolation_stays_literal(monkeypatch):
    """Expanding ``${HOME}`` would fill the value from this server's own env."""
    monkeypatch.setenv("HOME", "/srv/server-home")
    monkeypatch.setenv("SERVER_ONLY", "leak")
    plan = _plan("A=${HOME}/x\nB=$SERVER_ONLY\nC=${A}-y\n")

    assert plan.secrets == {"A": "${HOME}/x", "B": "$SERVER_ONLY", "C": "${A}-y"}


def test_export_prefix_quotes_multiline_and_comments():
    plan = _plan(
        "# a comment\n"
        "export TOKEN=abc\n"
        "QUOTED='single # not a comment'\n"
        'DOUBLE="two words"\n'
        'KEY="line1\nline2"\n'
        "TRAIL=value # inline comment\n"
    )

    assert plan.secrets == {
        "TOKEN": "abc",
        "QUOTED": "single # not a comment",
        "DOUBLE": "two words",
        "KEY": "line1\nline2",
        "TRAIL": "value",
    }
    assert plan.skipped == []


def test_unsavable_variables_are_skipped_with_a_reason():
    plan = _plan(
        "EMPTY=\n"
        "BARE\n"
        "9LIVES=x\n"
        "GOOD=1\n"
        f"HUGE={'x' * (MAX_SECRET_VALUE_LENGTH + 1)}\n"
        "WITH-DASH=1\n"
    )

    assert plan.secrets == {"GOOD": "1"}
    assert plan.skipped == [
        {"name": "line 2", "reason": "unparsed"},
        {"name": "EMPTY", "reason": "no_value"},
        {"name": "line 3", "reason": "invalid_name"},
        {"name": "HUGE", "reason": "too_long"},
        {"name": "line 6", "reason": "invalid_name"},
    ]


def test_a_null_byte_value_is_skipped():
    plan = _plan('NUL="a\x00b"\nOK=1\n')

    assert plan.secrets == {"OK": "1"}
    assert plan.skipped == [{"name": "NUL", "reason": "null_byte"}]


def test_only_and_skip_narrow_the_file_and_only_reports_what_is_missing():
    content = "A=1\nB=2\nC=3\n"

    assert _plan(content, only=["A", "C"]).secrets == {"A": "1", "C": "3"}
    assert _plan(content, skip=["B"]).secrets == {"A": "1", "C": "3"}

    plan = _plan(content, only=["A", "ZED", "NOPE"], skip=["NOPE"])
    assert plan.secrets == {"A": "1"}
    # A name that is both missing and skipped is not reported; one only
    # missing is, in sorted order.
    assert plan.skipped == [{"name": "ZED", "reason": "not_in_file"}]


def test_a_file_with_nothing_to_save_is_refused_and_says_why():
    with pytest.raises(vi.NothingToImport) as refused:
        _plan("PORT=\n")

    assert (refused.value.status, refused.value.kind) == (400, "nothing_to_import")
    assert str(refused.value) == "Nothing to import: PORT (no value)"
    assert refused.value.detail()["skipped"] == [{"name": "PORT", "reason": "no_value"}]


def test_reason_codes_read_as_words_with_underscores_as_spaces():
    with pytest.raises(vi.NothingToImport, match=r"A \(not in file\)"):
        _plan("B=1\n", only=["A"], skip=["B"])


def test_preview_is_sorted_and_flags_replacements():
    plan = vi.EnvPlan(secrets={"B": "1", "A": "2"}, skipped=[])

    assert vi.preview({"B"}, plan) == [
        {"name": "A", "exists": False},
        {"name": "B", "exists": True},
    ]


def test_fingerprints_are_stable_keyed_and_never_the_value(monkeypatch):
    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "key-one")
    first = vi.fingerprints({"A": "hunter2", "B": "hunter2"})

    assert first == vi.fingerprints({"B": "hunter2", "A": "hunter2"})
    assert first["A"] == first["B"]  # same value, same print
    assert "hunter2" not in "".join(first.values())
    assert first["A"] != vi.fingerprints({"A": "hunter3"})["A"]

    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "key-two")
    assert vi.fingerprints({"A": "hunter2"})["A"] != first["A"]


# -- what a skip may name ---------------------------------------------------------

TOKEN = "ghp_" + "a1B2c3D4e5F6g7H8i9J0" * 2


def test_a_line_that_is_no_assignment_is_named_by_its_number_never_its_text():
    pem = "-----BEGIN PRIVATE KEY-----\nMIIBVgIBADANBgkqSECRETBODY\n-----END PRIVATE KEY-----\n"
    plan = _plan(f"\n\n{TOKEN}\nGOOD=1\n{pem}")

    assert plan.secrets == {"GOOD": "1"}
    assert all(s["name"].startswith("line ") for s in plan.skipped)
    assert "ghp_" not in repr(plan.skipped)
    assert "SECRET" not in repr(plan.skipped) and "MIIB" not in repr(plan.skipped)


def test_a_malformed_line_counts_its_own_line_not_the_blank_ones_before_it():
    plan = _plan("A=1\n\n\n=oops\nB=2\n")

    assert plan.secrets == {"A": "1", "B": "2"}
    assert plan.skipped == [{"name": "line 4", "reason": "unparsed"}]


def test_an_unclosed_quote_is_skipped_as_unparsed():
    plan = _plan("A=1\nB='never closed\n")

    assert plan.secrets == {"A": "1"}
    assert [s["reason"] for s in plan.skipped] == ["unparsed"]
    assert "never closed" not in repr(plan.skipped)


def test_a_refusal_never_quotes_the_text_of_what_it_refused():
    with pytest.raises(vi.NothingToImport) as refused:
        _plan(f"{TOKEN}\n")

    assert TOKEN not in str(refused.value)
    assert refused.value.skipped == [{"name": "line 1", "reason": "unparsed"}]


def test_an_invalid_name_is_named_by_its_line():
    plan = _plan("GOOD=1\nghp_tokenlike-name=1\n")

    assert plan.skipped == [{"name": "line 2", "reason": "invalid_name"}]


@pytest.mark.parametrize(
    "name",
    ["PATH", "path", "NODE_OPTIONS", "LD_PRELOAD", "ld_library_path", "DYLD_INSERT_LIBRARIES",
     "PYTHONPATH", "pythonstartup", "LANGALPHA_TOKEN", "BASH_ENV", "HTTPS_PROXY",
     "GIT_SSH", "GIT_SSH_COMMAND", "GIT_CONFIG_KEY_0", "GIT_PROXY_COMMAND", "EDITOR",
     "JAVA_TOOL_OPTIONS", "PERL5OPT"],
)
def test_a_name_that_steers_a_process_is_reserved(name):
    plan = _plan(f"{name}=x\nGOOD=1\n")

    assert plan.secrets == {"GOOD": "1"}
    assert plan.skipped == [{"name": name, "reason": "reserved_name"}]


def test_names_that_only_resemble_reserved_ones_are_saved():
    plan = _plan("MY_PATH=1\nLDAP_PASSWORD=2\nPYPI_TOKEN=3\nGIT_TOKEN=4\nGITHUB_TOKEN=5\n")

    assert plan.secrets == {
        "MY_PATH": "1", "LDAP_PASSWORD": "2", "PYPI_TOKEN": "3", "GIT_TOKEN": "4", "GITHUB_TOKEN": "5"
    }


def test_names_in_keep_out_are_skipped_as_already_saved():
    plan = vi.plan_import(EnvImport(content="A=1\nB=2\n"), keep_out={"B"})

    assert plan.secrets == {"A": "1"}
    assert plan.skipped == [{"name": "B", "reason": "already_saved"}]


def test_a_leading_bom_is_ignored():
    plan = _plan("\ufeffA=1\nB=2\n")

    assert plan.secrets == {"A": "1", "B": "2"}
    assert plan.skipped == []


def test_skipped_is_capped_with_a_count_of_the_rest():
    plan = _plan("GOOD=1\n" + "".join(f"E{i}=\n" for i in range(vi.MAX_SKIPPED + 9)))

    assert len(plan.skipped) == vi.MAX_SKIPPED
    assert plan.skipped[-1] == {"name": "10 more", "reason": "omitted"}
    assert plan.skipped[0] == {"name": "E0", "reason": "no_value"}


def test_a_cap_applies_to_a_refusal_too():
    with pytest.raises(vi.NothingToImport) as refused:
        _plan("".join(f"E{i}=\n" for i in range(vi.MAX_SKIPPED + 5)))

    assert len(refused.value.skipped) == vi.MAX_SKIPPED
    assert refused.value.skipped[-1]["reason"] == "omitted"
