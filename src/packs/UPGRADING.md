# Upgrading a pack across contract versions

`CONTRACT.txt` beside this file lists everything a pack may rely on in the base, and its `version` line is `CONTRACT_VERSION` in `src/packs/__init__.py`.
A change that removes or alters a line of that catalog raises the version, and gets a section here.
So does an added line that asks something of a pack written before it: a newly reserved name, or a `required` or `implement` member of a class or web part the catalog already listed.
A variant bringing itself onto a newer base runs `python scripts/variant/contract.py --since <its pin>`, which prints the lines that changed and then the sections below for every version after the pin's.
Each version from 2 on has a `## <version>` section with at least one line in it: what changed in the contract, and what a pack does about it.
One sentence per line.

## 9

A wakeup on a timer may carry a check, a look taken before it wakes the agent.
`src.server.pack_api.wakeup_rows.WAKEUP_COLUMNS` now ends with `check_spec` and `check_log`: what the check looks at, NULL for a wakeup with none, and what each look found.
A pack that reads its rows by name changes nothing.
One that reads them by position takes two more columns where it unpacks a whole row, counts from the end, or selects columns of its own after `WAKEUP_COLUMNS`.
`WakeupOut.state` in `src.server.pack_api.wakeup_listing` may now be `checking`, while a check runs: a pack that handles every state adds it, as one still pending.
The outbox hook type `wakeup_check` is now the base's.
A pack whose alerts or report kinds used that name renames its own before it runs on this base, which refuses the pack at load otherwise.
So is the subagent name `checker`, which a wakeup's check runs: a pack with a subagent of that name renames its own.

## 8

Five names the base had no need of are gone from the public harness modules.
`LLMDefinition` is removed from `harness`, `harness.config` and `harness.config.agent`, with the `llm_definition` field of `AgentConfig`: setting it never chose a model, so a pack deletes it and names the model in `llm.name`, or passes a client to `AgentConfig.create(llm=...)`.
`ConfigContext` is removed from `harness.config` and `harness.config.file_utils`, with the `context` argument of `load_from_files`, `load_core_from_files`, `find_config_file` and `get_config_search_paths`: it had one value, which nothing read, so a pack drops the import and the argument and the same files are searched.
`generate_config_template` is removed from `harness.config` and `harness.config.loaders`, with the `auto_generate` argument of `load_from_files`: a pack that wrote a starting `agent_config.yaml` ships its own file, or copies the one at the root of this repository and keeps in `subagents.enabled` only the subagents its deployment has, since the loader refuses a name that no installed pack brings.
`configure_logging` is removed from `harness.config`: call `configure_structlog` from the same module, which is the same function.
`_DaytonaRetryPolicy` is removed from `harness.core.sandbox`: import `RetryPolicy` from the same module, which is the same class.
Members this catalog never listed went with them, in case a pack uses one:
- `AgentConfig.daytona` and `CoreConfig.daytona`: read `sandbox.daytona`.
- `MCPConfig.tool_discovery_enabled`, `lazy_load` and `cache_duration`, `LoggingConfig.file`, and the `AgentConfig.create` arguments for them: nothing acted on them, so delete the read or the argument.
- `Session.get_sandbox()`: await `initialize()`, then read `sandbox`.
- `SessionManager.stop_session()` and `stop_all()`: take the session from `SessionManager.get_cached_session(key)`, skip it when that is None, call `remove_session(key)`, which returns nothing, and then await `stop()` on the session; in that order a failed stop leaves nothing cached and a session opened meanwhile stays. `stop_all()` also caught and logged each session's error.
- `SessionManager.cleanup_all()`: await `cleanup_session(key)` for each session the pack opened.
- `SessionManager.get_active_sessions()` and `get_session_count()`: no replacement.
- `Sandbox.setup()` and `async with Sandbox(...)`: await `setup_sandbox_workspace()`, then `setup_tools_and_mcp()`, and `cleanup()` at the end.
- `Sandbox.refresh_tools()`: await `sync_sandbox_assets(force_refresh=True, reusing_sandbox=True)`, and read `refreshed_modules` on the result.
- `Sandbox.stop_preview_server()`, and `Sandbox.proxy_domain` and the runtime's: no replacement.
- The `virtual_mode` argument of `SandboxBackend`: drop it; paths are read as they were with `True`, its default.
- `SandboxLayout.memory_user`: call `layout.join(layout.MEMORY_USER_DIR)`.
- `WorkspaceLayout.as_constants()`: read `SandboxLayout.default().as_constants()["WorkspaceLayout"]`.
- `SandboxLayout.mcp_manifest`, `skills_manifest`, `MCP_MANIFEST_FILE` and `SKILLS_MANIFEST_FILE`: no replacement.
- `get_tool_info()` on the MCP registries: look the tool up by its `name` in the lists of `get_all_tools()`, which maps each server's name to its tools.
- `harness.utils`: no replacement.
- `scan_keys()` and `delete_pattern()` on the cache client: where `enabled` is true and `client` is not None, loop with `async for` over `scan_iter(match=...)` on its `client`. For `scan_keys()`, collect the keys and decode them, as they come as bytes; for `delete_pattern()`, await `delete` on each key. The client raises Redis errors, where these two and `clear_all()` caught them and returned an empty list, 0 or False.
- `clear_all()` on the cache client: delete the keys matching `ohlcv:*`, `snapshot:*`, `fmp:*` and `market:*` as for `delete_pattern()`; it never flushed the database, which holds other data too.
- `health_check()` on the cache client: count it as down unless `enabled` is true, `client` is not None and awaiting its `ping()` succeeds; a `client` stays set after a failed start, with `enabled` false.
- `get_stats()`, `reset_stats()` and `stats` on the cache client: no replacement.
- `CONFIG_TEMPLATE` in `harness.config.loaders`: as for `generate_config_template` above.
- `get_default_config_dir` and `ConfigContext` in `harness.config.loaders`: import the first from `harness.config`, and drop the second.
- `MCP_REQUIRED_FIELDS` and `FILESYSTEM_REQUIRED_FIELDS` in `harness.config.utils`: no field of those sections is required any more, so delete the check.
- `DEFAULT_LAYOUT` in `harness.core.paths`: call `SandboxLayout.default()`.
- `INSTALL_REFUSALS` in `harness.core.sandbox.browser_runtime.protocol`: call `typing.get_args(InstallRefusal)`.
- `get_config()` in `src.config.settings`: call `get_nested_config()`, whose first argument is named `key_path`, not `key`; both lost the `config_path` argument, which did nothing.
- On `ToolBuild.tasks`, `get_task_by_task_id(id)`: await `get_by_task_id(id)`.
- On `ToolBuild.tasks`, `get_pending_tasks()`: keep the tasks of `await get_all_tasks()` whose `is_pending` is true.
- On `ToolBuild.tasks`, `task_count`: call `len(await get_all_tasks())`.
- On `ToolBuild.tasks`, `current_turn_index`, and `spawned_turn_index` on a task: no replacement; `current_run_id` and `spawned_run_id` name the run.
- `web_fetch()` lost `use_cache`, its fourth argument, and now takes `include_sitemap` by keyword only: for a page fetched afresh, `response = await get_fetch_service().fetch(FetchRequest(urls=[url], mode="full", max_age_seconds=0))` from `src.tools.web.fetch` gives the page itself, not the model's reading of it, as `markdown` on `response.results[0]`, and a failure as its `error`.
- `ScraplingCrawler()` lost `timeout`, `disable_resources` and `network_idle`, its first three arguments, and now takes the two that are left by keyword only; its `crawl(url)` is gone, so read `markdown` on `await crawl_with_metadata(url)`, and so is `shutdown()`, which did nothing.

Some packages no longer pass on names from the modules inside them, and some helpers nobody called are gone.
The layer test lets a pack kept outside `src` import only the modules `src.server.pack_api` lists in `PUBLIC_MODULES` and `ALSO_PUBLIC`, and the harness's public modules, so the lines on other modules under `src` are for a variant's own code inside the base:
- `harness.agent`: import `AgentBuilder`, `SandboxBackend` and `DaytonaBackend` from `harness`, `SessionProvider` and `build_agent_graph` from `harness.agent.graph`, `SubagentDefinition` from `harness.agent.subagents.definition`, and the config names from `harness.config`; `SubagentCompiler` and `SubagentRegistry` are the harness's own.
- `src.tools`: import `get_web_search_tool` and `web_fetch_tool` from `src.server.pack_api.web`, and `web_fetch` from `src.tools.web.fetch`.
- `src.tools.market_data`: import the tools from `src.tools.market_data.tool`.
- `src.tools.market_data.implementations`: import each fetch function from the module beside it that defines it (`company`, `market_overview`, `prices`, `quotes`, `screener`); `fetch_earnings_transcript` has no replacement.
- `src.tools.utils`: `validate_image_url` has no replacement.
- `src.data_client`: `PriceDataProvider` and `get_price_provider()` become `MarketDataSource` and `await get_market_data_provider()`, whose `get_daily_with_source()` and `get_intraday_with_source()` return `(bars, source, truncated)` when awaited.
- `src.data_client.fmp.price_adapter` and `src.data_client.langalpha_data.price_adapter`: import `FMPDataSource` in place of `FMPPriceProvider`, and `LangAlphaDataSource` in place of `LangAlphaDataPriceProvider`, from the `data_source` module in the same package.
- `src.utils.storage`: read the file or decode the base64 text first and call `upload_bytes(key, data, content_type)` in place of `upload_file`, `upload_base64`, `upload_image` and `upload_chart`; it returns true or false, where the last two made the key and returned a URL, which `get_public_url(key)` now gives; call `get_provider_id()` in place of `get_provider_name()`; `verify_connection` has no replacement.
- `src.utils.cache`: await `init_cache()` before and `close_cache()` after, in a `finally`, in place of `cache_context`, and take the client from `get_cache_client()`; `CacheKeyBuilder` has no replacement.
- `src.utils.tracking`: make a `PerCallTokenTracker` from `src.utils.tracking.per_call_token_tracker` in place of `TokenTrackingManager`, and read its `get_per_call_records()`.
- `src.llms`: `parse_structured_output`, `repair_json_output`, `should_enable_caching`, `ResultLogger`, `get_result_logger`, `TokenUsageRecord`, `TokenUsageTracker`, `get_global_tracker` and `reset_global_tracker` have no replacement; `extract_token_usage` still reads one response's usage.
- `src.observability`: `safe_span` has no replacement.

## 7

`src.server.pack_api.wakeup_rows.WAKEUP_COLUMNS` now ends with `price_unit`: `USD` marks prices recorded in dollars for a commodity quoted in US cents, and NULL says nothing about the unit.
A pack that reads its rows by name changes nothing.
One that reads them by position takes one more column where it unpacks a whole row, counts from the end, or selects columns of its own after `WAKEUP_COLUMNS`.

## 6

The outbox hook types `bot_call` and `bot_call_fallback` are now the base's: they carry a group chat's call to a bot, and the answer posted when the bot's turn ends without one, where the message calls several bots, a teammate's bot or a workspace's bot.
A pack whose alerts or report kinds used either name renames its own before it runs on this base, which refuses the pack at load otherwise.

## 5

The pack names `general` and `all` are now the base's: they name the agent profiles a bot runs with that carry no pack and every running pack.
A pack named either renames its folder before it runs on this base, which refuses it at load otherwise.

## 4

The outbox hook types `bot_mention` and `mention_fallback` are now the base's: the first delivers a member's message in a shared workspace's group chat that calls a bot to that bot's own conversation, and the second posts the bot's answer there when its turn ends without one.
A pack whose alerts or report kinds used either name renames its own before it runs on this base, which refuses the pack at load otherwise.

## 3

The outbox hook types `agent_message` and `automation_stopped` are now the base's: one carries a message an agent sent to another conversation, the other tells a thread that an automation saved from it stopped.
A pack whose alerts or report kinds used either name renames its own before it runs on this base, since the base's entry for the name is the one installed.

## 2

`AgentPart.job_outbox` and `ServerPart.command_outbox` now return a mapping from each kind of outbox record to its taker, where each used to be the one taker of every line.
A job's outbox is split by the kind each line names under `"kind"`, and each taker gets its own kinds' lines in the order written; one given several kinds is called once with all of them.
A pack that took the outbox returns `{kind: taker}` from the same field, and its sandbox code writes each record with `job_outbox.publish(kind, record)`.
A part or pack that still gives one taker there is refused where parts are installed, with a message that names this section.
A line that names no kind is read as a chart layer (`chartkit.protocol.OUTBOX_KIND`), as chartkit writes layers, so a pack whose code wrote other records with no kind now writes them with `job_outbox.publish`.
A line of a kind nothing running takes is reported in the result as not published, where it used to reach the one taker or nothing.
A kind two agent parts take is refused where they are installed, and a kind two packs on disk take in `command_outbox` is refused whether or not they run, so `command_outbox` is called for a pack that does not run too.
Only the staging of the chart-layer kind gives the `entries` a command's caption draws; another kind's are dropped, and its report says so.
A staging that is only text can be `src.server.pack_api.commands.StagedReport`.
`StagedOutbox.emit` is now called by the finalize once the command's end has committed, for each staging whose `prepare` and store did not raise, whether or not it stored anything or gave entries.
