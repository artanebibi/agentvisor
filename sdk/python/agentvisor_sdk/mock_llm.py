import hashlib
import json
import time
from typing import Any

from langchain_core.callbacks import CallbackManagerForLLMRun
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult


class MockChatModel(BaseChatModel):
    latency_seconds: float = 0.0

    @property
    def _llm_type(self) -> str:
        return "agentvisor-mock"

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        time.sleep(self.latency_seconds)
        prompt = json.dumps([[m.type, m.content] for m in messages], sort_keys=True)
        digest = hashlib.sha256(prompt.encode()).hexdigest()[:16]
        reply = AIMessage(content=f"mock-reply-{digest}")
        return ChatResult(generations=[ChatGeneration(message=reply)])
