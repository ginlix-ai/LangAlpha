from src.llms.patches import (
    _patch_anthropic_api_key_header,
    _patch_langchain_anthropic_cache_scope,
    _patch_langchain_anthropic_compaction_block,
    _patch_langchain_anthropic_context_management,
    _patch_langchain_anthropic_header_betas,
    _patch_langchain_anthropic_input_transformations,
    _patch_langchain_anthropic_usage_metadata,
    _patch_langchain_openai_compaction_trigger,
    _patch_langchain_openai_input_transformations,
    _patch_langchain_openai_reasoning_status,
    _patch_langchain_openai_tool_strictness,
    _patch_openai_error_text,
)
from src.llms.extension.responses_stream import install_responses_stream_hook
_patch_anthropic_api_key_header()
_patch_langchain_anthropic_usage_metadata()
_patch_langchain_anthropic_context_management()
_patch_langchain_anthropic_header_betas()
_patch_langchain_anthropic_cache_scope()
_patch_langchain_anthropic_compaction_block()
_patch_langchain_anthropic_input_transformations()
_patch_langchain_openai_compaction_trigger()
_patch_langchain_openai_input_transformations()
_patch_langchain_openai_reasoning_status()
_patch_langchain_openai_tool_strictness()
_patch_openai_error_text()
# Here rather than at first client construction: the hook rewrites a module
# global, so installing it lazily would let two workers disagree about whether
# a Responses stream reports its reasoning, names its failures and survives a
# null output.
install_responses_stream_hook()
from src.llms.persistent_items import install as _install_persistent_items

_install_persistent_items()

from .llm import LLM, ModelConfig, create_llm, get_llm_by_type, get_configured_llm_models, get_input_modalities, should_enable_caching
from .api_call import (
    make_api_call,
    parse_structured_output,
    create_messages,
    maybe_disable_streaming,
)
from .content_utils import (
    get_message_content,
    format_llm_content,
    repair_json_output,
    extract_json_from_content
)
from .token_counter import (
    TokenUsageTracker,
    TokenUsageRecord,
    get_global_tracker,
    reset_global_tracker,
    extract_token_usage
)
from .result_logger import (
    ResultLogger,
    get_result_logger
)


__all__ = ['LLM', 'ModelConfig', 'create_llm', 'get_llm_by_type', 'get_configured_llm_models', 'get_input_modalities', 'should_enable_caching',
           'make_api_call', 'parse_structured_output', 'maybe_disable_streaming',
           'create_messages', 'get_message_content', 'format_llm_content', 'repair_json_output', 'extract_json_from_content',
           'extract_token_usage',
           'TokenUsageTracker', 'TokenUsageRecord',
           'get_global_tracker', 'reset_global_tracker',
           'ResultLogger', 'get_result_logger',
           ]