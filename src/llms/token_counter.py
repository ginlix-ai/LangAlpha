"""Token usage extraction for LLM API calls."""

from typing import Any, Dict, Optional


def cached_input_tokens(details: Dict[str, Any]) -> Optional[int]:
    """Cached tokens in a LangChain input_token_details dict, which names them
    after the service tier on one of OpenAI's (``flex_cache_read``)."""
    for key in ("cache_read", "flex_cache_read", "priority_cache_read"):
        if details.get(key) is not None:
            return details[key]
    return None


def extract_cache_from_details(details: Dict[str, Any]) -> Dict[str, Any]:
    """Extract cache token counts from a LangChain input_token_details dict.

    Handles three formats produced by different providers/versions:
    - Flat: ephemeral_5m_input_tokens / ephemeral_1h_input_tokens at top level
    - Dict: cache_creation dict with ephemeral keys nested inside
    - Int:  cache_creation as total int (legacy, pre-TTL breakdown)

    Returns dict with keys cached_tokens, cache_5m_tokens, cache_1h_tokens
    (only present when value is not None and > 0).
    """
    if not details:
        return {}

    result = {}

    # Cache reads
    cache_read = cached_input_tokens(details)
    if cache_read is not None and cache_read > 0:
        result['cached_tokens'] = cache_read

    # Cache creation — try flat ephemeral keys first (primary format)
    cache_5m = details.get('ephemeral_5m_input_tokens')
    cache_1h = details.get('ephemeral_1h_input_tokens')

    # Override from cache_creation field if present (dict or int)
    written = next(
        (k for k in ('cache_creation', 'flex_cache_creation', 'priority_cache_creation') if k in details),
        None,
    )
    if written is not None:
        cache_creation = details[written]
        if isinstance(cache_creation, dict):
            cache_5m = cache_creation.get('ephemeral_5m_input_tokens', cache_5m)
            cache_1h = cache_creation.get('ephemeral_1h_input_tokens', cache_1h)
        elif isinstance(cache_creation, int) and cache_creation > 0:
            # Legacy int format — assign to 5m if no TTL breakdown available
            if not cache_5m and not cache_1h:
                cache_5m = cache_creation

    if cache_5m is not None and cache_5m > 0:
        result['cache_5m_tokens'] = cache_5m
    if cache_1h is not None and cache_1h > 0:
        result['cache_1h_tokens'] = cache_1h

    return result


def extract_token_usage(response: Any) -> Dict[str, Any]:
    """Extract token usage information from a response object.
    
    Args:
        response: Response object from LangChain
        
    Returns:
        Dictionary containing comprehensive token usage information
    """
    token_info = {}
    
    # Try to get usage_metadata (primary source for Response API)
    if hasattr(response, 'usage_metadata'):
        usage = response.usage_metadata
        if isinstance(usage, dict):
            token_info['input_tokens'] = usage.get('input_tokens', 0)
            token_info['output_tokens'] = usage.get('output_tokens', 0)
            token_info['total_tokens'] = usage.get('total_tokens', 0)
            
            # Extract cache tokens from input_token_details (LangChain normalized format)
            if 'input_token_details' in usage:
                details = usage['input_token_details']
                token_info.update(extract_cache_from_details(details))
                if details and 'audio' in details:
                    audio = details.get('audio')
                    if audio is not None:
                        token_info['audio_input_tokens'] = audio

            # Extract output token details
            if 'output_token_details' in usage:
                details = usage['output_token_details']
                if details and 'reasoning' in details:
                    reasoning = details.get('reasoning')
                    if reasoning is not None:
                        token_info['reasoning_tokens'] = reasoning
                if details and 'audio' in details:
                    audio = details.get('audio')
                    if audio is not None:
                        token_info['audio_output_tokens'] = audio
    
    # Also check response_metadata for additional details (Standard API)
    if hasattr(response, 'response_metadata'):
        metadata = response.response_metadata
        if isinstance(metadata, dict) and 'token_usage' in metadata:
            token_usage = metadata['token_usage']

            # Fallback if usage_metadata was not available or had incomplete data
            if 'input_tokens' not in token_info or token_info.get('input_tokens', 0) == 0:
                token_info['input_tokens'] = token_usage.get('prompt_tokens', 0)
                token_info['output_tokens'] = token_usage.get('completion_tokens', 0)
                token_info['total_tokens'] = token_usage.get('total_tokens', 0)
            
            # Extract prompt token details (Standard API format)
            if 'prompt_tokens_details' in token_usage:
                details = token_usage['prompt_tokens_details']
                if details and 'cached_tokens' in details:
                    # Prefer this over cache_read if both exist
                    cached_tokens = details.get('cached_tokens')
                    if cached_tokens is not None:
                        token_info['cached_tokens'] = cached_tokens
                if details and 'audio_tokens' in details:
                    audio_tokens = details.get('audio_tokens')
                    if audio_tokens is not None:
                        token_info['audio_input_tokens'] = audio_tokens

            # Extract completion token details (Standard API format)
            if 'completion_tokens_details' in token_usage:
                details = token_usage['completion_tokens_details']
                if details and 'reasoning_tokens' in details:
                    reasoning_tokens = details.get('reasoning_tokens')
                    if reasoning_tokens is not None:
                        token_info['reasoning_tokens'] = reasoning_tokens
                if details and 'accepted_prediction_tokens' in details:
                    accepted = details.get('accepted_prediction_tokens')
                    if accepted is not None:
                        token_info['accepted_prediction_tokens'] = accepted
                if details and 'rejected_prediction_tokens' in details:
                    rejected = details.get('rejected_prediction_tokens')
                    if rejected is not None:
                        token_info['rejected_prediction_tokens'] = rejected
                if details and 'audio_tokens' in details:
                    audio_tokens = details.get('audio_tokens')
                    if audio_tokens is not None:
                        token_info['audio_output_tokens'] = audio_tokens

    # Check for Anthropic format (response_metadata.usage)
    if hasattr(response, 'response_metadata'):
        metadata = response.response_metadata
        if isinstance(metadata, dict) and 'usage' in metadata:
            usage = metadata['usage']

            # Extract basic tokens (fallback if not already set or if set to 0)
            if 'input_tokens' not in token_info or token_info.get('input_tokens', 0) == 0:
                token_info['input_tokens'] = usage.get('input_tokens', 0)
                token_info['output_tokens'] = usage.get('output_tokens', 0)
                token_info['total_tokens'] = token_info['input_tokens'] + token_info['output_tokens']

            # Anthropic: cache_read_input_tokens (cache hits & refreshes)
            if 'cache_read_input_tokens' in usage:
                cache_read = usage.get('cache_read_input_tokens')
                if cache_read is not None:
                    token_info['cached_tokens'] = cache_read

            # Anthropic: cache creation with ephemeral breakdown
            if 'cache_creation' in usage:
                cache_creation = usage['cache_creation']
                if cache_creation:
                    # 5-minute cache writes
                    cache_5m = cache_creation.get('ephemeral_5m_input_tokens')
                    if cache_5m is not None and cache_5m > 0:
                        token_info['cache_5m_tokens'] = cache_5m
                    # 1-hour cache writes
                    cache_1h = cache_creation.get('ephemeral_1h_input_tokens')
                    if cache_1h is not None and cache_1h > 0:
                        token_info['cache_1h_tokens'] = cache_1h

            # Fallback: if cache_creation_input_tokens exists but no breakdown
            elif 'cache_creation_input_tokens' in usage:
                cache_creation_tokens = usage.get('cache_creation_input_tokens')
                if cache_creation_tokens is not None and cache_creation_tokens > 0:
                    token_info['cache_creation_tokens'] = cache_creation_tokens

    return token_info
