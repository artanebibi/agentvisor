class AgentStop(BaseException):
    pass


class StaleOwner(AgentStop):
    pass


class UncertainToolCall(AgentStop):
    pass
