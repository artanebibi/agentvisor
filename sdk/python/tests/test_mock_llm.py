import subprocess
import sys
import time

from langchain_core.messages import HumanMessage, SystemMessage

from agentvisor_sdk import MockChatModel


def test_same_prompt_gives_the_same_reply():
    assert MockChatModel().invoke("hello").content == MockChatModel().invoke("hello").content


def test_different_prompts_give_different_replies():
    llm = MockChatModel()
    assert llm.invoke("hello").content != llm.invoke("goodbye").content


def test_message_role_is_part_of_the_prompt():
    llm = MockChatModel()
    human = llm.invoke([HumanMessage("hello")]).content
    system = llm.invoke([SystemMessage("hello")]).content
    assert human != system


def test_reply_is_the_same_in_another_process():
    code = "from agentvisor_sdk import MockChatModel; print(MockChatModel().invoke('hello').content)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == MockChatModel().invoke("hello").content


def test_latency_delays_the_reply_without_changing_it():
    start = time.monotonic()
    slow = MockChatModel(latency_seconds=0.3).invoke("hello").content
    assert time.monotonic() - start >= 0.29
    assert slow == MockChatModel().invoke("hello").content
