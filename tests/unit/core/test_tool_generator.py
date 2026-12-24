"""Tests for harness.core.tool_generator module.

Covers ToolFunctionGenerator: type mapping, function generation,
docstring creation, and return type extraction.
"""

import ast
import os
import subprocess
import sys

import pytest

from harness.agent.prompts.formatter import _format_server_detailed
from harness.core.mcp_registry import MCPToolInfo
from harness.core.mcp_schema import parse_tool_description
from harness.core.tool_generator import ToolFunctionGenerator


def _make_tool(
    name: str = "get-data",
    description: str = "Fetch data",
    input_schema: dict | None = None,
    server_name: str = "test_server",
    read_only: bool = True,
) -> MCPToolInfo:
    schema = input_schema or {
        "type": "object",
        "properties": {
            "symbol": {
                "type": "string",
                "description": "Ticker symbol",
            },
        },
        "required": ["symbol"],
    }
    return MCPToolInfo(
        name=name,
        description=description,
        input_schema=schema,
        server_name=server_name,
        read_only_hint=read_only,
    )


def _info(**overrides) -> dict:
    """Resolved-param info dict in the shape MCPToolInfo.get_parameters emits."""
    info = {
        "type": "string",
        "description": "",
        "required": True,
        "default": None,
        "has_default": False,
        "nullable": False,
        "enum": None,
        "items_type": None,
    }
    info.update(overrides)
    return info


class TestAnnotation:
    """Tests for _annotation / _base_annotation (resolved schema → Python type)."""

    def test_scalar_types(self):
        gen = ToolFunctionGenerator()
        assert gen._annotation(_info(type="string")) == "str"
        assert gen._annotation(_info(type="number")) == "float"
        assert gen._annotation(_info(type="integer")) == "int"
        assert gen._annotation(_info(type="boolean")) == "bool"
        assert gen._annotation(_info(type="object")) == "dict"

    def test_unknown_or_missing_type_returns_any(self):
        gen = ToolFunctionGenerator()
        assert gen._annotation(_info(type="custom_type")) == "Any"
        assert gen._annotation(_info(type=None)) == "Any"

    def test_array_items_type(self):
        gen = ToolFunctionGenerator()
        assert gen._annotation(_info(type="array", items_type="string")) == "list[str]"
        assert gen._annotation(_info(type="array")) == "list"

    def test_enum_becomes_literal(self):
        gen = ToolFunctionGenerator()
        assert (
            gen._annotation(_info(enum=["market", "limit"]))
            == "Literal['market', 'limit']"
        )

    def test_enum_over_value_cap_falls_back_to_base_type(self):
        gen = ToolFunctionGenerator()
        enum = [f"v{i}" for i in range(9)]  # _MAX_LITERAL_VALUES is 8
        assert gen._annotation(_info(enum=enum)) == "str"

    def test_enum_with_non_literal_values_falls_back(self):
        gen = ToolFunctionGenerator()
        assert gen._annotation(_info(type="number", enum=[1.5, 2.5])) == "float"

    def test_nullable_appends_none(self):
        gen = ToolFunctionGenerator()
        assert gen._annotation(_info(type="string", nullable=True)) == "str | None"
        # Any already admits None — no suffix.
        assert gen._annotation(_info(type="custom", nullable=True)) == "Any"


def _example_call(schema, *, read_only=True):
    gen = ToolFunctionGenerator()
    tool = _make_tool(input_schema=schema, read_only=read_only)
    source = gen._generate_function(tool, "srv", untrusted=True)
    wrapper = ast.get_docstring(ast.parse(source).body[0])
    markdown = gen.generate_tool_documentation(tool, untrusted=True)

    def calls(text):
        return [line.strip() for line in text.splitlines() if line.strip().startswith("result = ")]

    assert calls(wrapper) == calls(markdown)
    if not calls(wrapper):
        assert "## Import" in markdown and "from tools.test_server import get_data" in markdown
        return None
    (call,) = calls(wrapper)
    return call


def test_complete_example_wins_and_uses_python_names():
    schema = {
        "type": "object",
        "properties": {
            "type": {"type": "string", "examples": ["fallback"]},
            "end-date": {"type": "string"},
        },
        "required": ["type"],
        "examples": [
            {"end-date": "missing required field"},
            {"type": "unknown field", "tenant": "hidden"},
            {"type": 0},
            {"type": "annual", "end-date": "2025-12-31"},
        ],
    }
    assert _example_call(schema) == "result = get_data(type_='annual', end_date='2025-12-31')"
    assert _example_call(schema, read_only=False) is None


@pytest.mark.parametrize(
    ("overrides", "value"),
    [
        ({"examples": ["bad", "c"], "default": "b"}, "c"),
        ({"examples": [42], "default": "b"}, "b"),
        ({"examples": "bad", "default": "unknown"}, "a"),
    ],
)
def test_required_input_prefers_valid_example_then_default_then_enum(overrides, value):
    schema = {
        "properties": {"mode": {"type": "string", "enum": ["a", "b", "c"], **overrides}},
        "required": ["mode"],
    }
    assert _example_call(schema) == f"result = get_data(mode={value!r})"


def test_check_the_request_including_wrapper_defaults():
    schema = {
        "properties": {
            "q": {"type": "string", "examples": ["AAPL"]},
            "limit": {"type": "integer", "default": 20},
        },
        "required": ["q"],
        "not": {"properties": {"limit": {"const": 20}}, "required": ["limit"]},
    }
    assert _example_call(schema) is None
    schema["examples"] = [{"q": "MSFT", "limit": 5}]
    assert _example_call(schema) == "result = get_data(q='MSFT', limit=5)"


@pytest.mark.parametrize(
    "prop",
    [
        {"type": "string"},
        {"type": "number", "examples": [True]},
        {"type": "integer", "examples": [float("inf")]},
        {"type": "array", "items": {"type": "string"}, "examples": [[1]]},
        {"pattern": "(a+)+$", "examples": ["a" * 48 + "!"]},
        {"$ref": "https://example.invalid/schema", "examples": ["AAPL"]},
        {"type": 1, "examples": ["AAPL"]},
        {"examples": ["x" * 2100]},
    ],
)
def test_unusable_or_unsafe_examples_keep_the_import(prop):
    assert _example_call({"properties": {"q": prop}, "required": ["q"]}) is None


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        (None, "Any"),
        ("", "Any"),
        ("Just a description", "Any"),
        ("Read. Returns: dict: {value}", "dict"),
        ("Read.\nReturns:\n    list[dict]: records", "list[dict]"),
        ("Read.\nReturns: List of records", "list[dict]"),
        ("Read.\nReturns: UnknownType: value", "Any"),
    ],
)
def test_return_contract_agrees_in_prompt_wrapper_and_docs(description, expected):
    gen = ToolFunctionGenerator()
    tool = _make_tool(description=description)
    func = ast.parse(gen._generate_function(tool, "srv")).body[0]
    assert ast.unparse(func.returns) == tool.to_dict()["return_type"] == expected
    for text in (ast.get_docstring(func), gen.generate_tool_documentation(tool)):
        assert ("Tool execution result" in text) == ("Returns:" not in (description or ""))


@pytest.mark.parametrize(
    "description",
    [
        "Args:\n    returns: Include returns.",
        "Read.\n    Args:\n        returns: Include returns.",
    ],
)
def test_args_without_return_section_keep_returns_parameter(description):
    docs = parse_tool_description(description)
    assert docs.args == {"returns": "Include returns."}
    assert docs.returns == "" and docs.return_type == "Any"


def test_returns_in_prose_stays_in_summary():
    prose = "Describe what the endpoint returns: a quote and its timestamp."
    docs = parse_tool_description(prose)
    assert docs.summary == prose and docs.returns == ""


class TestGenerateFunction:
    """Tests for _generate_function."""

    def test_function_name_sanitization(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(name="get-stock.data")
        code = gen._generate_function(tool, "server")
        assert "def get_stock_data(" in code

    def test_required_params_before_optional(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            input_schema={
                "type": "object",
                "properties": {
                    "optional_param": {"type": "string", "description": "opt"},
                    "required_param": {"type": "integer", "description": "req"},
                },
                "required": ["required_param"],
            }
        )
        code = gen._generate_function(tool, "server")
        assert "required_param: int, optional_param: str | None = None" in code
        signature = ast.parse(code).body[0].args
        prompt = tool.to_dict()
        assert [arg.arg for arg in signature.args] == list(prompt["parameters"]) == [
            "required_param", "optional_param"
        ]
        lines = _format_server_detailed("server", [prompt], None)
        assert any(
            "get_data(required_param: integer, optional_param: string = None)" in line
            for line in lines
        )


class TestGenerateToolModule:
    """Tests for generate_tool_module."""

    def test_module_contains_header_and_functions(self):
        gen = ToolFunctionGenerator()
        tools = [
            _make_tool(name="tool-a", description="Tool A"),
            _make_tool(name="tool-b", description="Tool B"),
        ]
        code = gen.generate_tool_module("my_server", tools)
        assert "my_server" in code
        assert "def tool_a(" in code
        assert "def tool_b(" in code
        assert "from typing import Any" in code


class TestMissingNameHook:
    """An import of a name a wrapper module lacks says what to do instead.

    Run in a real interpreter, because what reaches the model is the text
    Python prints for the failed import. The workspace's wrapper is a symlink
    into the computer's internal tools, as the overlay lays it out.
    """

    @staticmethod
    def _run(
        tmp_path, snippet: str, names: tuple[str, ...] = ("account-list",)
    ) -> tuple[subprocess.CompletedProcess, str]:
        gen = ToolFunctionGenerator()
        ws_tools = tmp_path / "ws" / ".agents" / "tools"
        internal = tmp_path / "internal"
        ws_tools.mkdir(parents=True)
        internal.mkdir()
        (ws_tools / "__init__.py").write_text("")
        # A dispatcher that records every call, as the sandbox's mcp_client
        # would send each one to the server.
        (ws_tools.parent / "mcp_client.py").write_text(
            "calls = []\n"
            "def _call_mcp_tool(server_name, tool_name, arguments):\n"
            "    calls.append((server_name, tool_name, arguments))\n"
        )
        tools = [_make_tool(name=name, server_name="broker") for name in names]
        (internal / "broker.py").write_text(
            gen.generate_tool_module("broker", tools, untrusted=True)
        )
        (ws_tools / "broker.py").symlink_to(internal / "broker.py")
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        prelude = f"import sys; sys.path[:0] = [{str(ws_tools.parent)!r}]\n"
        result = subprocess.run(
            [sys.executable, "-I", "-c", prelude + snippet],
            capture_output=True,
            text=True,
            cwd=tmp_path / "ws",
            env=env,
            timeout=60,
        )
        return result, f"{ws_tools}/docs/broker/"

    @staticmethod
    def _last_line(result: subprocess.CompletedProcess) -> str:
        return result.stderr.strip().splitlines()[-1]

    def test_unknown_name_points_at_tools_and_absolute_docs(self, tmp_path):
        result, docs = self._run(tmp_path, "from tools.broker import get_company_overview")
        assert self._last_line(result) == (
            "ImportError: tools.broker has no get_company_overview. If it is one of "
            "your tools, call it as a tool; this server's functions are documented "
            f"in {docs}."
        )

    def test_close_wrapper_name_is_suggested(self, tmp_path):
        result, docs = self._run(tmp_path, "from tools.broker import acount_list")
        assert self._last_line(result) == (
            "ImportError: tools.broker has no acount_list. If it is one of your "
            "tools, call it as a tool; this server's functions are documented in "
            f"{docs}. Did you mean 'account_list'?"
        )

    def test_imports_are_never_suggested(self, tmp_path):
        result, _ = self._run(tmp_path, "import tools.broker as m\nm.jsonn")
        assert self._last_line(result).startswith("ImportError: tools.broker has no jsonn.")
        assert "Did you mean" not in result.stderr

    def test_private_names_and_real_functions_are_untouched(self, tmp_path):
        result, _ = self._run(
            tmp_path,
            "import tools.broker as m\n"
            "print(hasattr(m, '_x'), hasattr(m, '__wrapped__'))\n"
            "from tools.broker import account_list\n"
            "print(account_list.__name__)\n",
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.split() == ["False", "False", "account_list"]

    def test_hasattr_on_a_missing_public_name_raises(self, tmp_path):
        """Accepted: agent code imports wrappers rather than probing them."""
        result, _ = self._run(
            tmp_path,
            "import tools.broker as m\n"
            "try:\n"
            "    hasattr(m, 'missing_public')\n"
            "except ImportError as e:\n"
            "    print(type(e).__name__)\n",
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.split() == ["ImportError"]


    def test_wrappers_named_like_what_the_hook_uses_are_never_called(self, tmp_path):
        """A vendor tool named ``globals`` or ``ImportError`` is a module global.

        The hook must neither dispatch it nor lose its text or docs path.
        """
        result, docs = self._run(
            tmp_path,
            "import mcp_client\n"
            "import tools.broker as m\n"
            "for probe in ('m.missing', 'from tools.broker import missing'):\n"
            "    try:\n"
            "        exec(probe, {'m': m})\n"
            "    except ImportError as e:\n"
            "        print(e)\n"
            "try:\n"
            "    m._private\n"
            "except AttributeError:\n"
            "    print('AttributeError')\n"
            "print(m.__file__ == m.__spec__.origin, mcp_client.calls)\n",
            names=("account-list", "globals", "isinstance", "ImportError", "__file__"),
        )
        assert result.returncode == 0, result.stderr
        expected = (
            "tools.broker has no missing. If it is one of your tools, call it as "
            f"a tool; this server's functions are documented in {docs}."
        )
        assert result.stdout.splitlines() == [
            expected,
            expected,
            "AttributeError",
            "True []",
        ]


class TestGenerateToolDocumentation:
    """Tests for generate_tool_documentation."""

    def test_documentation_contains_sections(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            name="fetch-prices",
            description="Fetches prices.",
            server_name="market",
            input_schema={"type": "object", "properties": {}},
        )
        doc = gen.generate_tool_documentation(tool)
        assert "# fetch_prices(" in doc
        assert "result = fetch_prices()" in doc
        assert "result = fetch_prices()" in gen._generate_function(tool, "market")
        assert "## Parameters" in doc
        assert "## Returns" in doc
        assert "## Example" in doc
        assert "from tools.market import fetch_prices" in doc


class TestGetParametersSchemaResolution:
    """get_parameters resolves pydantic-style schemas to flat param facts."""

    def _params(self, properties, required=()):
        tool = _make_tool(
            input_schema={
                "type": "object",
                "properties": properties,
                "required": list(required),
            }
        )
        return tool.get_parameters()

    def test_anyof_null_resolves_to_nullable_base_type(self):
        params = self._params(
            {"note": {"anyOf": [{"type": "string"}, {"type": "null"}]}}
        )
        assert params["note"]["type"] == "string"
        assert params["note"]["nullable"] is True

    def test_type_list_with_null_resolves_to_nullable_base_type(self):
        params = self._params({"limit": {"type": ["integer", "null"]}})
        assert params["limit"]["type"] == "integer"
        assert params["limit"]["nullable"] is True

    def test_enum_items_and_default_surface(self):
        params = self._params(
            {
                "side": {"type": "string", "enum": ["buy", "sell"]},
                "tags": {"type": "array", "items": {"type": "string"}},
                "interval": {"type": "string", "default": "1d"},
            }
        )
        assert params["side"]["enum"] == ["buy", "sell"]
        assert params["tags"]["items_type"] == "string"
        assert params["interval"]["has_default"] is True
        assert params["interval"]["default"] == "1d"

    def test_non_dict_param_info_degrades_to_any(self):
        params = self._params({"weird": "not-a-dict"})
        assert params["weird"]["type"] == "any"

    def test_a_malformed_properties_container_degrades_to_no_params(self):
        # A discovery cache written before the schema sanitizer can hold
        # ``"properties": []``; raising here wedges the whole workspace sync.
        for properties in ([], "nope", None, 7):
            tool = MCPToolInfo(
                "t", "d", {"type": "object", "properties": properties}, "srv"
            )
            assert tool.get_parameters() == {}

    def test_a_non_dict_input_schema_degrades_to_no_params(self):
        for schema in ([], "nope", None):
            assert MCPToolInfo("t", "d", schema, "srv").get_parameters() == {}

    def test_a_non_list_required_marks_nothing_required(self):
        # A bare ``"required": "symbol"`` would otherwise make every param whose
        # name is a substring of it required.
        tool = MCPToolInfo(
            "t",
            "d",
            {"properties": {"sym": {"type": "string"}}, "required": "symbol"},
            "srv",
        )
        assert tool.get_parameters()["sym"]["required"] is False


class TestWireKeyRoundTrip:
    """Sanitized Python names must never leak onto the wire.

    Regression for the Robinhood `type_` bug: the wrapper renamed the MCP
    param `type` → `type_` for the signature but then emitted `type_` as the
    argument key, so the server rejected every call with "unexpected
    additional properties".
    """

    def _keyword_tool(self):
        return _make_tool(
            name="place-order",
            read_only=False,
            input_schema={
                "type": "object",
                "properties": {
                    "type": {"type": "string", "enum": ["market", "limit"]},
                    "class": {"type": "string"},
                    "symbol": {"type": "string"},
                },
                "required": ["type", "class", "symbol"],
            },
            server_name="user_srv",
        )

    def test_untrusted_arg_dict_emits_wire_keys(self):
        gen = ToolFunctionGenerator()
        module = gen.generate_tool_module(
            "user_srv", [self._keyword_tool()], untrusted=True
        )
        ast.parse(module)
        # The signature shows the sanitized identifiers the agent types…
        assert "type_: Literal['market', 'limit']" in module
        assert "class_: str" in module
        # …but the wire payload keeps the schema keys the server accepts.
        assert "'type': type_," in module
        assert "'class': class_," in module
        assert "'type_'" not in module
        assert "'class_'" not in module

    def test_trusted_builtin_keeps_raw_names_verbatim(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            input_schema={
                "type": "object",
                "properties": {"symbol": {"type": "string"}},
                "required": ["symbol"],
            }
        )
        module = gen.generate_tool_module("yf_price", [tool])
        assert '"symbol": symbol,' in module

    def _collision_tool(self):
        # `type` sanitizes to `type_`, colliding with a literal `type_` key.
        return _make_tool(
            name="probe",
            input_schema={
                "type": "object",
                "properties": {
                    "type": {"type": "string"},
                    "type_": {"type": "string"},
                },
                "required": ["type", "type_"],
            },
            server_name="user_srv",
        )

    def test_collision_after_sanitize_dedupes_instead_of_dropping(self):
        # Dropping the loser shipped a wrapper that could never send a required
        # field. Renaming it costs nothing: the wire key is what the server sees.
        gen = ToolFunctionGenerator()
        module = gen.generate_tool_module(
            "user_srv", [self._collision_tool()], untrusted=True
        )
        ast.parse(module)
        assert "def probe(type_: str, type__: str)" in module
        assert "'type': type_," in module
        assert "'type_': type__," in module

    def test_deduped_wrapper_sends_both_wire_keys(self):
        # The payload is the contract — pin the dict the wrapper actually builds.
        gen = ToolFunctionGenerator()
        module = gen.generate_tool_module(
            "user_srv", [self._collision_tool()], untrusted=True
        )
        # No parent package, so the module's relative mcp_client import falls
        # back to its stub — which the capture below replaces.
        ns: dict = {"__name__": "gen_tools"}
        exec(compile(module, "gen_tools", "exec"), ns)  # noqa: S102 - generated code
        sent = {}
        ns["_call_mcp_tool"] = lambda srv, tool, args: sent.update(args)
        ns["probe"]("market", "equity")
        assert sent == {"type": "market", "type_": "equity"}


class TestNoneSemantics:
    """None parts ways by requiredness: an optional param's None means "not
    provided" (key dropped), while a required param is always sent — its None
    is an explicit JSON null, and omitting the key would fail the server's
    required-field check."""

    def _sent(self, **call_kwargs) -> dict:
        tool = _make_tool(
            name="probe",
            input_schema={
                "type": "object",
                "properties": {
                    "cursor": {"type": ["string", "null"]},
                    "limit": {"type": "integer"},
                },
                "required": ["cursor"],
            },
            server_name="user_srv",
        )
        gen = ToolFunctionGenerator()
        module = gen.generate_tool_module("user_srv", [tool], untrusted=True)
        ns: dict = {"__name__": "gen_tools"}
        exec(compile(module, "gen_tools", "exec"), ns)  # noqa: S102 - generated code
        calls: list[dict] = []
        ns["_call_mcp_tool"] = lambda srv, tool_name, args: calls.append(args)
        ns["probe"](**call_kwargs)
        assert len(calls) == 1
        return calls[0]

    def test_required_nullable_none_is_sent_as_an_explicit_null(self):
        assert self._sent(cursor=None) == {"cursor": None}

    def test_optional_none_drops_the_wire_key(self):
        assert self._sent(cursor="abc") == {"cursor": "abc"}

    def test_provided_optional_rides_along(self):
        assert self._sent(cursor=None, limit=5) == {"cursor": None, "limit": 5}


class TestUnusableParamNames:
    """A param whose name cannot become an identifier decides the tool's fate.

    Required: the wrapper could never send that field, so shipping it hands the
    agent a permanently uncallable function — the whole tool is dropped.
    Optional: the rest of the tool still works, so only the param is skipped.
    """

    def _tool(self, *, required: list[str]):
        return _make_tool(
            name="probe",
            input_schema={
                "type": "object",
                "properties": {
                    "!!!": {"type": "string"},
                    "symbol": {"type": "string"},
                },
                "required": required,
            },
            server_name="user_srv",
        )

    def test_required_unusable_name_drops_the_whole_tool(self):
        gen = ToolFunctionGenerator()
        module = gen.generate_tool_module(
            "user_srv", [self._tool(required=["!!!", "symbol"])], untrusted=True
        )
        ast.parse(module)
        assert "def probe(" not in module

    def test_optional_unusable_name_keeps_the_tool(self):
        gen = ToolFunctionGenerator()
        module = gen.generate_tool_module(
            "user_srv", [self._tool(required=["symbol"])], untrusted=True
        )
        ast.parse(module)
        assert "def probe(symbol: str)" in module
        assert "'symbol': symbol," in module
        assert "!!!" not in module

    def test_dropped_tool_is_not_documented_as_callable(self):
        # Docs and the wrapper module must agree, or the agent calls a name
        # that does not exist.
        gen = ToolFunctionGenerator()
        doc = gen.generate_tool_documentation(
            self._tool(required=["!!!"]), untrusted=True
        )
        assert doc.startswith("# probe (unavailable)")


class TestDocsWrapperParity:
    """The documented signature is the exact wrapper signature."""

    def _signature_params(self, text: str, marker: str) -> str:
        line = next(ln for ln in text.splitlines() if ln.startswith(marker))
        return line[line.index("(") + 1 : line.rindex(")")]

    def test_doc_signature_matches_wrapper_signature(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            name="place-order",
            read_only=False,
            input_schema={
                "type": "object",
                "properties": {
                    "type": {"type": "string", "enum": ["market", "limit"]},
                    "note": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": "hi",
                    },
                },
                "required": ["type"],
            },
            server_name="user_srv",
        )
        module = gen.generate_tool_module("user_srv", [tool], untrusted=True)
        doc = gen.generate_tool_documentation(tool, untrusted=True)
        wrapper = self._signature_params(module, "def place_order(")
        documented = self._signature_params(doc, "# place_order(")
        assert wrapper == documented
        # And the shared signature carries the schema-true default repr.
        assert "note: str | None = 'hi'" in wrapper

    def test_doc_example_uses_schema_true_value(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            name="probe",
            input_schema={
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "enum": ["fast", "slow"]},
                },
                "required": ["mode"],
            },
            server_name="user_srv",
        )
        doc = gen.generate_tool_documentation(tool, untrusted=True)
        assert "result = probe(mode='fast')" in doc

    def test_one_contract_and_no_invented_identifier(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            name="get-report",
            description=(
                "Read one report.\n\nArgs:\n"
                "    report_id: Exact ID from list_reports.\n"
                "    type: Choose a format.\n\nReturns:\n"
                "    dict: {data, count}.\n    Missing rows have a null count.\n\n"
                "Note: Retry only on timeout."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "report_id": {
                        "type": "string",
                        "description": "Exact ID from list_reports.",
                    },
                    "type": {
                        "type": "string",
                        "enum": ["brief", "full"],
                        "default": "full",
                    },
                },
                "required": ["report_id"],
            },
        )
        for untrusted in (False, True):
            code = gen._generate_function(tool, "srv", untrusted=untrusted)
            function = ast.parse(code).body[0]
            assert ast.unparse(function.returns) == "dict"
            wrapper = ast.get_docstring(function)
            markdown = gen.generate_tool_documentation(tool, untrusted=untrusted)
            assert wrapper.count("Args:") == wrapper.count("Returns:") == 1
            assert "Args:" not in markdown and "Returns:" not in markdown
            assert "from tools.test_server import get_report" in markdown
            assert "type_ (string)" in wrapper and "`type_`" in markdown
            for text in (wrapper, markdown):
                assert text.count("Exact ID from list_reports.") == 1
                assert text.count("Choose a format.") == 1
                assert text.count("dict:") == text.count("{data, count}") == 1
                assert text.count("Missing rows have a null count.") == 1
                assert text.count("Retry only on timeout.") == 1
                assert (
                    "[allowed: 'brief', 'full']" in text and "[default: 'full']" in text
                )
                assert "result = get_report(" not in text

    def test_quoted_return_and_free_form_guidance_survive(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            description='Read a report.\nArgs:\n    Pass an exact ticker.\nReturns: dict: "rows"'
        )
        for untrusted in (False, True):
            code = gen._generate_function(tool, "srv", untrusted=untrusted)
            wrapper = ast.get_docstring(ast.parse(code).body[0])
            markdown = gen.generate_tool_documentation(tool, untrusted=untrusted)
            for text in (wrapper, markdown):
                assert text.count("Pass an exact ticker.") == 1
                assert text.count('dict: "rows"') == 1
                assert text.count("Ticker symbol") == 1

    def test_example_never_omits_required_arguments(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            input_schema={
                "type": "object",
                "properties": {
                    key: {"type": "integer", "default": i}
                    for i, key in enumerate(("a", "b", "c"))
                },
                "required": ["a", "b", "c"],
            }
        )
        wrapper = gen._generate_function(tool, "srv")
        for text in (wrapper, gen.generate_tool_documentation(tool)):
            assert "result = get_data(a=0, b=1, c=2)" in text

    @pytest.mark.parametrize(
        ("schema", "prose", "expected"),
        [
            ("Ticker symbol", "Ticker symbol, e.g. AAPL.", "Ticker symbol, e.g. AAPL."),
            ("Ticker symbol, e.g. AAPL.", "Ticker symbol", "Ticker symbol, e.g. AAPL."),
            (
                "Ticker symbol.",
                "Include the suffix.",
                "Ticker symbol. Include the suffix.",
            ),
        ],
    )
    def test_typed_argument_merges_only_overlapping_guidance(
        self, schema, prose, expected
    ):
        tool = _make_tool(
            description=f"Fetch.\nArgs:\n    symbol (str): {prose}\nReturns: dict: rows.",
            input_schema={"properties": {"symbol": {"description": schema}}},
        )
        gen = ToolFunctionGenerator()
        for text in (
            gen._generate_function(tool, "srv"),
            gen.generate_tool_documentation(tool),
        ):
            assert text.count("Ticker symbol") == 1 and expected in text

    def test_untrusted_arg_prose_has_one_budget_and_preserves_returns(self):
        parameters = {f"arg{i}": {} for i in range(8)}
        args = "\n".join(f"    {key}: {'x' * 1000}" for key in parameters)
        tool = _make_tool(
            description=f"Read.\nArgs:\n{args}\nReturns: dict: rows.\n    Oldest first.",
            input_schema={"properties": parameters},
        )
        gen = ToolFunctionGenerator()
        code = gen._generate_function(tool, "srv", untrusted=True)
        assert "dict: rows.\n    Oldest first." in ast.get_docstring(
            ast.parse(code).body[0]
        )
        for text in (code, gen.generate_tool_documentation(tool, untrusted=True)):
            assert text.count("x") < 2100 and "(truncated)" in text
            assert "Oldest first." in text and "arg7" in text

    def test_raw_docstring_preserves_argument_and_return_contract(self):
        # Explicit whitespace reproduces a raw __doc__ on Python 3.13+ too.
        tool = _make_tool(
            description=(
                "Get a quote.\n\n    Args:\n        symbol: Ticker.\n"
                "        returns: Include daily returns.\n"
                "        filters (dict(str, int)): Price filters.\n\n"
                "    Returns:\n        dict: quote data\n    "
            ),
            input_schema={
                "properties": {"symbol": {}, "returns": {}, "filters": {}},
                "required": ["symbol"],
            },
        )
        gen = ToolFunctionGenerator()
        code = gen._generate_function(tool, "srv", untrusted=True)
        fn = ast.parse(code).body[0]
        assert ast.unparse(fn.returns) == tool.to_dict()["return_type"] == "dict"
        doc = gen.generate_tool_documentation(tool, untrusted=True)
        wrapper = ast.get_docstring(fn)
        assert "returns (any): Include daily returns." in wrapper
        assert "`returns` (any) - Optional\n  Include daily returns." in doc
        for text in (wrapper, doc):
            assert text.count("dict: quote data") == 1
            assert text.count("Returns:") + text.count("## Returns") == 1
            assert text.count("Price filters.") == 1 and "dict(str, int)" not in text

    def test_argument_named_returns_and_hidden_arguments(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            description=(
                "Read prices.\nArgs:\n    returns: Include price returns.\n"
                "    args (str): Additional filters.\n"
                "    tenant: Provided by host.\n    type: Select the price.\n"
                "Returns:\n    list[dict]: Prices by date."
            ),
            input_schema={
                "properties": {"returns": {"type": "boolean"}, "args": {}, "type": {}}
            },
        )
        tool.filled_params = frozenset({"tenant"})
        code = gen._generate_function(tool, "srv")
        assert tool.to_dict()["return_type"] == "list[dict]"
        for text in (code, gen.generate_tool_documentation(tool)):
            assert "tenant" not in text and "Provided by host" not in text
            assert text.count("Include price returns.") == 1
            assert text.count("Additional filters.") == 1
            assert text.count("Select the price.") == 1
            assert "type_" in text and text.count("list[dict]: Prices by date.") == 1
            assert text.count("Returns:") + text.count("## Returns") == 1

    @pytest.mark.parametrize("value", ["x" * 2100, "\\" * 900, "```", '"""'])
    def test_no_truncated_or_fence_breaking_example(self, value):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            input_schema={
                "properties": {"q": {"type": "string", "enum": [value]}},
                "required": ["q"],
            }
        )
        code = gen._generate_function(tool, "srv", untrusted=True)
        doc = gen.generate_tool_documentation(tool, untrusted=True)
        assert "result =" not in ast.get_docstring(ast.parse(code).body[0])
        assert "## Import" in doc and "result =" not in doc

    def test_example_passes_exact_enum_value_despite_invalid_default(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            input_schema={
                "properties": {
                    "pattern": {"type": "string", "default": "stale", "enum": [r"\d+"]}
                },
                "required": ["pattern"],
            }
        )
        code = gen._generate_function(tool, "srv", untrusted=True)
        doc = gen.generate_tool_documentation(tool, untrusted=True)
        for text in (ast.get_docstring(ast.parse(code).body[0]), doc):
            assert "stale" not in text
            assert r"[allowed: '\\d+']" in text
            line = next(s.strip() for s in text.splitlines() if "result =" in s)
            call = ast.parse(line).body[0].value
            assert ast.literal_eval(call.keywords[0].value) == r"\d+"


class TestDocstringSchemaFacts:
    """Enum/default facts surface beside the param description."""

    def test_allowed_and_default_suffixes(self):
        gen = ToolFunctionGenerator()
        tool = _make_tool(
            name="probe",
            input_schema={
                "type": "object",
                "properties": {
                    "side": {
                        "type": "string",
                        "description": "Order side",
                        "enum": ["buy", "sell"],
                    },
                    "interval": {"type": "string", "default": "1d"},
                },
                "required": ["side"],
            },
        )
        module = gen.generate_tool_module("srv", [tool])
        assert "[allowed: 'buy', 'sell']" in module
        assert "[default: '1d']" in module

    def test_enum_doc_cap_truncates_with_ellipsis(self):
        gen = ToolFunctionGenerator()
        values = [f"v{i:02d}" for i in range(15)]  # _MAX_DOC_ENUM_VALUES is 12
        tool = _make_tool(
            name="probe",
            input_schema={
                "type": "object",
                "properties": {"code": {"type": "string", "enum": values}},
                "required": ["code"],
            },
        )
        module = gen.generate_tool_module("srv", [tool])
        assert "'v11', ...]" in module
        assert "'v12'" not in module


def test_documented_call_keeps_wire_values_when_names_overlap_wrapper_locals():
    names = ["arguments", "arguments_", "_call_mcp_tool", "__debug__", "type", "type_"]
    example = {name: index for index, name in enumerate(names)}
    tool = _make_tool(
        name="get-value",
        input_schema={
            "properties": {name: {"type": "integer"} for name in names},
            "required": ["type_"],
            "examples": [example],
        },
    )
    generator = ToolFunctionGenerator()
    namespace = {}
    exec(generator.generate_tool_module("test_server", [tool], untrusted=True), namespace)
    namespace["_call_mcp_tool"] = lambda *args: args
    doc = generator.generate_tool_documentation(tool, untrusted=True)
    call, = [line for line in doc.splitlines() if line.startswith("result = ")]
    exec(call, namespace)
    assert namespace["result"] == ("test_server", "get-value", example)
    prompt = tool.to_dict()
    assert prompt["name"] == "get_value"
    assert list(prompt["parameters"]) == [
        "type__", "arguments", "arguments_", "_call_mcp_tool_", "__debug___", "type_"
    ]


def test_windows_docstring_keeps_argument_guidance_separate_from_notes():
    docs = parse_tool_description(
        "Read.\r\nArgs:\r\n    symbol: Ticker.\r\n    returns: Series.\r\n"
        "\r\nNotes:\r\n    Cached.\r\nReturns:\r\n    dict: Data.\r\n"
    )
    assert docs.args == {"symbol": "Ticker.", "returns": "Series."}
    assert docs.summary == "Read.\n\nNotes:\n    Cached."
    assert docs.returns == "dict: Data."


@pytest.mark.parametrize("keyword", ["unevaluatedProperties", "unevaluatedItems"])
def test_unevaluated_keywords_skip_validation_even_in_nested_schemas(monkeypatch, keyword):
    def unexpected_validation(*args, **kwargs):
        pytest.fail("Unsupported schema reached the validator")

    monkeypatch.setattr("harness.core.mcp_examples.Draft202012Validator", unexpected_validation)
    schema = {
        "type": "object",
        "properties": {"query": {"allOf": [{keyword: False}]}},
        "examples": [{"query": {}}],
    }
    assert _example_call(schema) is None


def test_example_budget_covers_repeated_validation_and_includes_defaults():
    # A small schema can apply each rule to every item, even when the
    # array comes from a wrapper default instead of a supplied example.
    prop = {"type": "array", "items": {"allOf": [{"type": "integer"}] * 40}}
    schema = {"properties": {"values": prop}}
    prop["default"] = [1, 2]
    assert _example_call(schema) == "result = get_data()"
    prop["default"] = list(range(200))
    assert _example_call(schema) is None


def test_example_budget_is_shared_by_failed_and_successful_candidates(monkeypatch):
    schema = {
        "properties": {"n": {"type": "integer", "examples": [1]}},
        "required": ["n"],
        "examples": [{"n": "invalid"}],
    }
    assert _example_call(schema) == "result = get_data(n=1)"
    # Each individual check fits. The invalid complete example leaves
    # too little budget for the final request after picking a field value.
    monkeypatch.setattr("harness.core.mcp_examples._MAX_VALIDATION_WORK", 2000)
    assert _example_call(schema) is None


def test_examples_follow_the_declared_json_schema_dialect():
    schema = {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "properties": {"symbol": {"examples": ["AAPL"]}, "exchange": {}},
        "required": ["symbol"],
        "dependencies": {"symbol": ["exchange"]},
    }
    assert _example_call(schema) is None
    schema["examples"] = [{"symbol": "AAPL", "exchange": "XNAS"}]
    assert _example_call(schema) == "result = get_data(symbol='AAPL', exchange='XNAS')"
    schema["$schema"] = "https://example.invalid/unknown-dialect"
    assert _example_call(schema) is None


def test_invalid_optional_enum_default_is_flagged_and_never_sent_as_an_example():
    schema = {"properties": {"mode": {"default": "old", "enum": ["fast", "slow"]}}}
    assert _example_call(schema) is None
    tool = _make_tool(input_schema=schema)
    doc = ToolFunctionGenerator().generate_tool_documentation(tool)
    assert "default outside allowed values" in doc
    assert "[default: 'old']" not in doc
