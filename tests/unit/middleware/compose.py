"""Runs a stack of middleware the way the agent does, for the request tests."""

from langchain.agents.middleware.types import ModelRequest, ModelResponse


def compose_middleware(middlewares, final_handler):
    """One callable over ``middlewares``, the first outermost and so run first."""

    async def chain(request: ModelRequest) -> ModelResponse:
        return await final_handler(request)

    for mw in reversed(middlewares):
        outer = chain

        async def wrapper(req, *, _mw=mw, _h=outer):
            return await _mw.awrap_model_call(req, _h)

        chain = wrapper

    return chain
