"""The computer's Markdown and imported Python wrappers must agree on nested keys."""

import pytest

from harness.core.mcp_schema import MCPToolInfo
from harness.core.tool_generator import ToolFunctionGenerator


def _generate(schema, *, untrusted=True):
    tool = MCPToolInfo("browse", "Browse a folder.", schema, "catalog")
    gen = ToolFunctionGenerator()
    source = gen.generate_tool_module("catalog", [tool], untrusted=untrusted)
    markdown = gen.generate_tool_documentation(tool, untrusted=untrusted)
    namespace = {}
    exec(source, namespace)
    namespace["_call_mcp_tool"] = lambda server, name, args: args
    return namespace["browse"], markdown


@pytest.mark.parametrize("untrusted", [True, False])
@pytest.mark.parametrize("typed", [True, False])
def test_inline_union_preserves_signature_and_branch_specific_keys(typed, untrusted):
    request = {
        "oneOf": [
            {
                "type": "object",
                "properties": {
                    "type": {"const": "files"},
                    "folderId": {"type": "string"},
                    "limit": {"type": "integer"},
                },
                "required": ["type", "folderId"],
            },
            {
                "type": "object",
                "properties": {
                    "type": {"const": "folders"},
                    "folderId": {"type": "string"},
                    "sort": {"enum": ["name", "date"]},
                },
                "required": ["type", "folderId"],
            },
        ]
    }
    if typed:
        request["type"] = "object"
    wrapper, markdown = _generate(
        {"properties": {"request": request}, "required": ["request"]},
        untrusted=untrusted,
    )
    annotation = "dict" if typed else "Any"
    assert markdown.startswith(f"# browse(request: {annotation})")
    assert wrapper.__annotations__["request"].__name__ == annotation
    for text in (wrapper.__doc__, markdown):
        assert "Shape (? = optional): " in text
        assert (
            "{type: 'files', folderId: string, limit?: integer} | "
            "{type: 'folders', folderId: string, sort?: 'name' | 'date'}" in text
        )
    value = {"type": "folders", "folderId": "demo", "sort": "date"}
    assert wrapper(request=value) == {"request": value}


def test_shared_keys_and_requirements_apply_to_each_union_branch():
    request = {
        "properties": {"type": {"type": "string"}, "folderId": {"type": "string"}},
        "required": ["type", "folderId"],
        "oneOf": [
            {"properties": {"type": {"const": "all"}}},
            {
                "properties": {"type": {"const": "page"}, "page": {"type": "integer"}},
                "required": ["page"],
            },
        ],
    }
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert (
            "{type: 'all', folderId: string} | "
            "{type: 'page', folderId: string, page: integer}" in text
        )


def test_required_is_local_to_each_object_and_independent_of_nullability():
    wrapper, markdown = _generate(
        {
            "properties": {
                "filter-by": {
                    "type": "object",
                    "properties": {
                        "tags": {
                            "type": "array",
                            "items": {
                                "properties": {
                                    "tag-id": {"type": ["string", "null"]},
                                    "mode": {"enum": ["all", "any"]},
                                },
                                "required": ["tag-id"],
                            },
                        },
                        "range": {
                            "properties": {"start": {"type": "integer"}},
                            "required": ["start"],
                        },
                    },
                    "required": ["tags"],
                }
            }
        }
    )
    assert "`filter_by` (object) - Optional" in markdown
    assert wrapper() == {}
    value = {"tags": [{"tag-id": None}]}
    assert wrapper(filter_by=value) == {"filter-by": value}
    for text in (wrapper.__doc__, markdown):
        assert (
            "{tags: [{'tag-id': string | null, mode?: 'all' | 'any'}], "
            "range?: {start: integer}}" in text
        )


@pytest.mark.parametrize("union", ["oneOf", "anyOf"])
def test_sdk_union_with_local_definitions(union):
    wrapper, markdown = _generate(
        {
            "$defs": {
                "File": {
                    "properties": {
                        "type": {"type": "string", "const": "file"},
                        "size": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                    },
                    "required": ["type"],
                },
                "Folder": {
                    "properties": {"type": {"enum": ["folder"]}},
                    "required": ["type"],
                },
            },
            "properties": {
                "request": {
                    "discriminator": {"propertyName": "type"},
                    union: [{"$ref": "#/$defs/File"}, {"$ref": "#/$defs/Folder"}],
                }
            },
        }
    )
    for text in (wrapper.__doc__, markdown):
        assert "{type: 'file', size?: integer | null} | {type: 'folder'}" in text


def test_untrusted_nested_text_stays_data():
    hostile = '"""\nraise RuntimeError()\n```\x00\\'
    wrapper, markdown = _generate(
        {
            "properties": {
                "request": {
                    "properties": {
                        hostile: {"const": hostile},
                        "mode": {
                            "enum": [hostile, "safe"],
                            "description": "ignored prose",
                        },
                        "path": {"type": hostile},
                    }
                }
            }
        }
    )
    assert wrapper() == {}
    assert markdown.count("```") == 2
    wrapper_line = next(
        line for line in wrapper.__doc__.splitlines() if "Shape (" in line
    )
    assert f"`{wrapper_line.split('): ', 1)[1]}`" in markdown
    for text in (wrapper.__doc__, markdown):
        assert (
            "\x00" not in text and "\nraise" not in text and "ignored prose" not in text
        )
        assert "'safe'" in text and "path?: ..." in text
        text.encode("utf-8")


def test_recursive_wide_and_malformed_schemas_are_bounded():
    node = {"$ref": "#/$defs/Node"}
    wrapper, markdown = _generate(
        {
            "$defs": {"Node": {"properties": {"child": node, "other": node}}},
            "properties": {
                "request": {
                    "properties": {
                        "opaque": {"$ref": "https://example.invalid/schema"},
                        "bad": {"type": {}, "required": 1},
                        "large": {"enum": ["x" * 100_000, False, {}, None]},
                        **{f"field{i}": {"type": "integer"} for i in range(100)},
                    }
                },
                **{f"tree{i}": node for i in range(20)},
            },
        }
    )
    for text in (wrapper.__doc__, markdown):
        assert "opaque?: ..." in text and "example.invalid" not in text
        assert "large?: ... | False | ... | None" in text
        assert "field99" not in text and "child?" in text
        shapes = [line for line in text.splitlines() if "Shape (" in line]
        assert sum(map(len, shapes)) <= 1024


def test_a_wide_child_keeps_the_parent_key_and_marks_omissions():
    child = {
        "properties": {f"field{i}": {"enum": ["a" * 60, "b" * 60]} for i in range(20)}
    }
    request = {"properties": {"detail": child}, "required": ["detail"]}
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert "{detail: {field0?: " in text and ", ...}}" in text
        assert "field19" not in text


def test_flat_parameters_keep_their_existing_docs():
    wrapper, markdown = _generate(
        {
            "properties": {
                "mode": {"enum": ["quick", "full"], "type": "string"},
                "names": {"type": "array", "items": {"type": "string"}},
                "options": {"type": "object"},
                "limit": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
            }
        }
    )
    for text in (wrapper.__doc__, markdown):
        assert "Shape" not in text
        assert "[allowed: 'quick', 'full']" in text


def test_wide_branches_keep_late_selectors_and_required_keys():
    fields = {f"option{i}": {"type": "string"} for i in range(100)}
    variants = [
        {
            "properties": {**fields, "type": {"const": tag}},
            "required": ["option99", "type"],
        }
        for tag in ("files", "folders", "recent")
    ]
    wrapper, markdown = _generate({"properties": {"request": {"oneOf": variants}}})
    for text in (wrapper.__doc__, markdown):
        for tag in ("files", "folders", "recent"):
            assert f"{{type: '{tag}', option99: string," in text
        assert "option98?" not in text


def test_shared_fields_apply_only_to_objects_and_keep_nested_requirements():
    request = {
        "properties": {"page": {"properties": {"number": {"type": "integer"}}}},
        "required": ["page"],
        "anyOf": [
            {"properties": {"page": {"required": ["number"]}}},
            {"type": "null"},
        ],
    }
    wrapper, markdown = _generate(
        {"properties": {"request": request}, "required": ["request"]}
    )
    for text in (wrapper.__doc__, markdown):
        assert "{page: {number: integer}} | null" in text


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("object", "{id?: string}"),
        (["object", "null"], "{id?: string} | null"),
    ],
)
def test_alternatives_respect_the_enclosing_type(kind, expected):
    request = {
        "type": kind,
        "anyOf": [{"properties": {"id": {"type": "string"}}}, {"type": "null"}],
    }
    wrapper, markdown = _generate(
        {"properties": {"request": request}, "required": ["request"]}
    )
    for text in (wrapper.__doc__, markdown):
        line = next(line for line in text.splitlines() if "Shape (" in line)
        assert line.split("): ", 1)[1].strip("`") == expected


@pytest.mark.parametrize("untrusted", [True, False])
def test_optional_none_is_omitted_but_required_and_nested_nulls_are_sent(untrusted):
    obj = {"type": "object", "properties": {"id": {"type": ["string", "null"]}}}
    request = {"anyOf": [obj, {"type": "null"}]}
    wrapper, markdown = _generate(
        {"properties": {"first": request, "second": request}, "required": ["first"]},
        untrusted=untrusted,
    )
    assert wrapper(None, None) == {"first": None}
    assert wrapper(None, {"id": None}) == {"first": None, "second": {"id": None}}
    for text in (wrapper.__doc__, markdown):
        shapes = [
            line.split("): ", 1)[1].strip("`")
            for line in text.splitlines()
            if "Shape (" in line
        ]
        assert shapes == [
            "{id?: string | null} | null",
            "{id?: string | null} (None omits this argument)",
        ]


def test_null_matches_are_counted_per_union_without_an_enclosing_type():
    branches = [{"type": ["string", "null"]}, {"type": ["integer", "null"]}]
    props = {
        "exclusive": {"oneOf": branches},
        "either": {"anyOf": branches},
        "nested": {"oneOf": [{"anyOf": branches}, {"type": "boolean"}]},
        "choice": {"oneOf": [{"enum": ["a", None]}, {"const": None}]},
        "implicit": {"oneOf": [{"properties": {"id": {}}}, {"type": "null"}]},
    }
    wrapper, markdown = _generate({"properties": {"request": {"properties": props}}})
    for text in (wrapper.__doc__, markdown):
        assert (
            "{exclusive?: string | integer, either?: string | integer | null, "
            "nested?: string | integer | boolean | null, choice?: 'a', "
            "implicit?: {id?: any}}" in text
        )


@pytest.mark.parametrize(
    ("keyword", "other", "suffix"),
    [
        ("oneOf", {"not": {"type": "object"}}, ""),
        ("oneOf", {"type": "string", "not": {"const": "x"}}, " | null"),
        ("oneOf", {"anyOf": [{"$ref": "#/$defs/Missing"}]}, ""),
        ("anyOf", {"not": {"type": "object"}}, " | null"),
    ],
)
def test_unknown_null_acceptance_only_hides_uncertain_choices(keyword, other, suffix):
    nullable = {"type": ["object", "null"], "properties": {"id": {"type": "string"}}}
    request = {keyword: [nullable, other]}
    wrapper, markdown = _generate(
        {"properties": {"request": request}, "required": ["request"]}
    )
    for text in (wrapper.__doc__, markdown):
        line = next(line for line in text.splitlines() if "Shape (" in line)
        assert line.split("): ", 1)[1].strip("`") == "{id?: string} | ..." + suffix


@pytest.mark.parametrize(
    ("width", "last", "show_null"),
    [(13, "null", False), (13, "integer", True), (1000, "null", False)],
)
def test_nested_null_matches_survive_display_truncation(width, last, show_null):
    variants = [{"type": "boolean"}] * width + [{"$ref": "#/$defs/Last"}]
    field = {"oneOf": [{"type": ["string", "null"]}, {"anyOf": variants}]}
    request = {"properties": {"value": field}, "required": ["value"]}
    wrapper, markdown = _generate(
        {"$defs": {"Last": {"type": last}}, "properties": {"request": request}}
    )
    for text in (wrapper.__doc__, markdown):
        line = next(line for line in text.splitlines() if "Shape (" in line)
        assert "{value: string | boolean" in line and "..." in line
        assert (" | null" in line) is show_null


def test_excluded_branches_still_cost_visits():
    request = {
        "type": "object",
        "anyOf": [{"properties": {"id": {"type": "string"}}}]
        + [{"type": "null"}] * 1000
        + [{"properties": {"unvisited": {"type": "string"}}}],
    }
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert "{id?: string} | ..." in text
        assert "... | ..." not in text and "unvisited" not in text


@pytest.mark.parametrize(
    ("kind", "branch", "expected"),
    [
        (
            "object",
            {"properties": {"id": {"type": "string"}}, "required": ["id"]},
            "{id: string}",
        ),
        ("array", {"items": {"type": "integer"}}, "[integer]"),
    ],
)
def test_untyped_alternatives_preserve_inherited_nullability(kind, branch, expected):
    nullable = {"type": [kind, "null"]}
    props = {
        "single": {**nullable, "anyOf": [branch]},
        "either": {**nullable, "anyOf": [branch, {"type": "null"}]},
        "exclusive": {**nullable, "oneOf": [branch, {"type": "null"}]},
    }
    wrapper, markdown = _generate({"properties": {"request": {"properties": props}}})
    for text in (wrapper.__doc__, markdown):
        assert (
            f"{{single?: {expected} | null, either?: {expected} | null, "
            f"exclusive?: {expected}}}" in text
        )


@pytest.mark.parametrize("keyword", ["anyOf", "oneOf", "allOf", "$ref"])
def test_array_alternatives_keep_enclosing_item_requirements(keyword):
    extra = {"items": {"properties": {"label": {"type": "string"}}}}
    request = {
        "type": "array",
        "items": {"properties": {"id": {"type": "string"}}, "required": ["id"]},
        keyword: "#/$defs/Extra" if keyword == "$ref" else [extra],
    }
    wrapper, markdown = _generate(
        {"$defs": {"Extra": extra}, "properties": {"request": request}}
    )
    for text in (wrapper.__doc__, markdown):
        assert "[{id: string, label?: string}]" in text


def test_closed_object_layers_restrict_shared_fields_in_both_directions():
    string = {"type": "string"}
    base = {"properties": {"a": string, "b": string}}
    closed = {"properties": {"a": string}, "additionalProperties": False}
    props = {
        "child": {**base, "allOf": [closed]},
        "parent": {**closed, "anyOf": [base]},
        "ref": {**base, "$ref": "#/$defs/Closed"},
        "conflict": {**base, "required": ["b"], "allOf": [closed]},
        "typed": {**base, "allOf": [{"additionalProperties": {"const": "x"}}]},
    }
    wrapper, markdown = _generate(
        {"$defs": {"Closed": closed}, "properties": {"request": {"properties": props}}}
    )
    for text in (wrapper.__doc__, markdown):
        assert (
            "{child?: {a?: string}, parent?: {a?: string}, ref?: {a?: string}, "
            "conflict?: ..., typed?: {a?: 'x', b?: 'x'}}" in text
        )


def test_item_rules_apply_only_to_arrays_and_unsupported_intersections_are_opaque():
    items = {"properties": {"id": {"type": "string"}}, "required": ["id"]}
    props = {
        "entries": {"items": items, "anyOf": [{"type": "array"}, {"type": "null"}]},
        "modes": {
            "items": {"enum": ["quick", "full"]},
            "anyOf": [{"items": {"enum": ["full", "other"]}}],
        },
        "unknown": {"items": {"$ref": "#/$defs/Item"}, "allOf": [{"items": items}]},
    }
    wrapper, markdown = _generate(
        {
            "$defs": {"Item": {"required": ["label"]}},
            "properties": {"request": {"properties": props}},
        }
    )
    for text in (wrapper.__doc__, markdown):
        assert (
            "{entries?: [{id: string}] | null, modes?: ['full'], unknown?: [...]}"
            in text
        )


def test_scalar_choices_respect_sibling_constraints_without_a_shared_rule():
    props = {
        "mode": {"type": "string", "enum": ["quick", None]},
        "flag": {"type": "integer", "const": False},
        "size": {"type": "number", "enum": [1, True, 1.5]},
        "key": {"const": "a", "enum": ["b"]},
        "excluded": {"enum": ["quick", "full"], "not": {"const": "full"}},
        "limit": {"enum": [1, 2], "minimum": 2},
        "mixed": {"enum": [1, "a"], "anyOf": [{"type": "string"}]},
    }
    wrapper, markdown = _generate({"properties": {"request": {"properties": props}}})
    for text in (wrapper.__doc__, markdown):
        assert (
            "{mode?: 'quick', flag?: ..., size?: 1 | 1.5, key?: ..., "
            "excluded?: ..., limit?: ..., mixed?: ...}" in text
        )


def test_enclosing_types_follow_refs_but_do_not_constrain_child_values():
    item = {
        "type": ["object", "null"],
        "properties": {
            "id": {"type": ["string", "null"]},
            "mode": {"type": "string", "anyOf": [{"enum": [None, "quick"]}]},
            "size": {
                "type": "integer",
                "oneOf": [{"type": "number"}, {"type": "null"}],
            },
        },
    }
    request = {"type": "object", "oneOf": [{"$ref": "#/$defs/Item"}, {"type": "null"}]}
    wrapper, markdown = _generate(
        {"$defs": {"Item": item}, "properties": {"request": request}}
    )
    for text in (wrapper.__doc__, markdown):
        assert "{id?: string | null, mode?: 'quick', size?: integer}" in text
        assert "} | null" not in text


def test_local_ref_siblings_and_discriminator_map_survive_optional_wrappers():
    leaf = {"properties": {"type": {"type": "string"}, "id": {"type": "integer"}}}
    variants = {"file": "#/$defs/Item~1File", "folder": "#/$defs/Folder"}
    request = {
        "oneOf": [
            {"$ref": ref, "required": ["type", "id"]} for ref in variants.values()
        ],
        "discriminator": {"propertyName": "type", "mapping": variants},
    }
    wrapper, markdown = _generate(
        {
            "$defs": {
                "Item/File": leaf,
                "Folder": leaf,
                "Search": {"properties": {"target": request}},
                "Root": {
                    "properties": {
                        "search": {
                            "anyOf": [{"$ref": "#/$defs/Search"}, {"type": "null"}]
                        }
                    }
                },
            },
            "properties": {
                "request": {
                    "anyOf": [{"allOf": [{"$ref": "#/$defs/Root"}]}, {"type": "null"}]
                }
            },
        }
    )
    for text in (wrapper.__doc__, markdown):
        assert "{type: 'file', id: integer} | {type: 'folder', id: integer}" in text


def test_unsupported_constraints_are_not_advertised_as_any():
    props = {
        "anything": {},
        "tuple": {"type": "array", "prefixItems": [{"type": "integer"}]},
        "pair": {"oneOf": [{"type": "integer"}], "anyOf": [{"type": "number"}]},
        "combo": {"allOf": [{"type": "string"}, {"minLength": 3}]},
        "values": {"type": ["array", "string", "null"], "items": {"type": "integer"}},
    }
    wrapper, markdown = _generate({"properties": {"request": {"properties": props}}})
    for text in (wrapper.__doc__, markdown):
        assert "anything?: any, tuple?: ..., pair?: ..., combo?: ..." in text
        assert "values?: [integer] | string | null" in text


def test_branch_annotations_cannot_erase_shared_choices_or_nullability():
    request = {
        "properties": {
            "mode": {"enum": ["quick", "full"]},
            "name": {"type": ["string", "null"]},
            "id": {"type": "integer"},
            "tags": {"type": "array", "items": {"type": "string"}},
        },
        "oneOf": [
            {
                "properties": {
                    "mode": {"type": "string"},
                    "name": {"description": "A display name."},
                    "id": {"type": "string"},
                    "tags": {"description": "Labels."},
                }
            },
            {"properties": {"mode": {"const": "quick"}}},
        ],
    }
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert (
            "mode?: 'quick' | 'full', name?: string | null, id?: ..., tags?: [string]"
            in text
        )
        assert "mode?: 'quick', name?: string | null, id?: integer" in text


def test_each_branch_keeps_only_its_allowed_shared_enum_values():
    request = {
        "properties": {"type": {"enum": ["file", "link", "folder"]}},
        "required": ["type"],
        "oneOf": [
            {"properties": {"type": {"enum": ["file", "link", "other"]}}},
            {"properties": {"type": {"enum": ["folder"]}}},
        ],
    }
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert "{type: 'file' | 'link'} | {type: 'folder'}" in text
        assert "other" not in text


def test_disjoint_or_oversized_choices_are_opaque():
    request = {
        "properties": {"type": {"const": "file"}, "flag": {"const": False}},
        "oneOf": [
            {"properties": {"type": {"enum": ["folder"]}, "flag": {"enum": [0]}}},
            {"properties": {"type": {"enum": ["file"] * 1000}}},
        ],
    }
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert "{type?: ..., flag?: ...} | {type?: ..., flag?: False}" in text


@pytest.mark.parametrize(
    "keyword", ["dependentRequired", "dependentSchemas", "dependencies"]
)
def test_conditional_requirements_are_not_labeled_optional(keyword):
    condition = {"required": ["id"]} if keyword == "dependentSchemas" else ["id"]
    child = {"properties": {"id": {"type": "string"}}, keyword: {"name": condition}}
    wrapper, markdown = _generate(
        {"properties": {"request": {"properties": {"target": child}}}}
    )
    for text in (wrapper.__doc__, markdown):
        assert "target?: ..." in text and "id?:" not in text


def test_branch_types_filter_shared_choices_using_json_scalar_types():
    request = {
        "properties": {"key": {"enum": [1, "1", True, None, 1.5]}},
        "anyOf": [
            {"properties": {"key": {"type": "string"}}},
            {"properties": {"key": {"type": ["number", "null"]}}},
            {"properties": {"key": {"enum": [1.0]}}},
            {"properties": {"key": {"const": True, "enum": [1]}}},
            {"properties": {"key": {"anyOf": [{"type": "string"}, {"type": "null"}]}}},
        ],
    }
    wrapper, markdown = _generate({"properties": {"request": request}})
    for text in (wrapper.__doc__, markdown):
        assert (
            "{key?: '1'} | {key?: 1 | None | 1.5} | {key?: 1} | {key?: ...} | {key?: ...}"
            in text
        )
