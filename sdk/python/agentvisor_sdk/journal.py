import functools
import hashlib
import inspect
import json
from collections.abc import Callable, Sequence
from typing import Any

from langchain_core.callbacks import CallbackManagerForLLMRun
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import BaseMessage, message_to_dict, messages_from_dict
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.runnables import Runnable

from agentvisor_sdk.errors import UncertainToolCall
from agentvisor_sdk.log import log
from agentvisor_sdk.session import current_session

TOOL_KEY = "task_id = %s AND scope = %s AND step = %s AND tool_name = %s AND args_hash = %s AND occurrence = %s"
FIND_TOOL = f"SELECT status, result FROM tool_journal WHERE {TOOL_KEY}"
INTEND_TOOL = """
INSERT INTO tool_journal (task_id, scope, step, tool_name, args_hash, occurrence, epoch, status)
VALUES (%s, %s, %s, %s, %s, %s, %s, 'intended')
ON CONFLICT (task_id, scope, step, tool_name, args_hash, occurrence) DO UPDATE
    SET epoch = EXCLUDED.epoch, status = 'intended', error = NULL, updated_at = now()
"""
FINISH_TOOL = f"UPDATE tool_journal SET status = %s, result = %s, error = %s, updated_at = now() WHERE {TOOL_KEY}"

FIND_LLM = "SELECT response FROM llm_journal WHERE task_id = %s AND scope = %s AND step = %s AND call_index = %s"
SAVE_LLM = """
INSERT INTO llm_journal (task_id, scope, step, call_index, epoch, response) VALUES (%s, %s, %s, %s, %s, %s)
"""


def _hash(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def agentvisor_tool(idempotent: bool = False, uses_idempotency_key: bool = False) -> Callable:
    def decorate(tool: Callable) -> Callable:
        if inspect.iscoroutinefunction(tool):
            raise TypeError(f"{tool.__name__} is async: agentvisor_tool supports only sync tools")
        signature = inspect.signature(tool)
        if uses_idempotency_key and "idempotency_key" not in signature.parameters:
            raise TypeError(f"{tool.__name__} needs an idempotency_key parameter")

        @functools.wraps(tool)
        def call(*args, **kwargs):
            session = current_session()
            placeholder = {"idempotency_key": None} if uses_idempotency_key else {}
            bound = signature.bind(*args, **kwargs, **placeholder)
            bound.apply_defaults()
            arguments = {k: v for k, v in bound.arguments.items() if k != "idempotency_key"}
            args_hash = _hash(arguments)
            step, scope, attempt = session.position()
            name = tool.__name__
            occurrence = session.next_index("tool", scope, step, attempt, name, args_hash)
            key = (session.task_id, scope, step, name, args_hash, occurrence)

            row = session.read(FIND_TOOL, key)
            if row and row["status"] == "completed":
                session.count("tools_replayed")
                log("tool_replayed", tool=name, step=step)
                return row["result"]
            if row and not (idempotent or uses_idempotency_key):
                raise UncertainToolCall(
                    f"{name} at step {step} was started before but its outcome is unknown ({row['status']})"
                )

            session.write(INTEND_TOOL, (*key, session.epoch))
            if uses_idempotency_key:
                kwargs = {**kwargs, "idempotency_key": _hash(key)}
            try:
                result = json.dumps(tool(*args, **kwargs))
            except Exception as error:
                session.write(FINISH_TOOL, ("failed", None, repr(error), *key))
                raise
            session.write(FINISH_TOOL, ("completed", None if result == "null" else result, None, *key))
            return json.loads(result)

        visible = [p for name, p in signature.parameters.items() if name != "idempotency_key"]
        call.__signature__ = signature.replace(parameters=visible)
        call.__annotations__ = {k: v for k, v in tool.__annotations__.items() if k != "idempotency_key"}
        return call

    return decorate


class JournaledChatModel(BaseChatModel):
    inner: Runnable

    @property
    def _llm_type(self) -> str:
        return "agentvisor-journaled"

    def bind_tools(self, tools: Sequence, **kwargs: Any) -> Runnable:
        return JournaledChatModel(inner=self.inner.bind_tools(tools, **kwargs))

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        session = current_session()
        step, scope, attempt = session.position()
        index = session.next_index("llm", scope, step, attempt)
        key = (session.task_id, scope, step, index)

        row = session.read(FIND_LLM, key)
        if row:
            log("llm_replayed", step=step)
            reply = messages_from_dict([row["response"]])[0]
        else:
            reply = self.inner.invoke(messages, stop=stop, **kwargs)
            session.write(SAVE_LLM, (*key, session.epoch, json.dumps(message_to_dict(reply))))
        return ChatResult(generations=[ChatGeneration(message=reply)])
