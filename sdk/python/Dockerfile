FROM python:3.12-slim
RUN pip install --no-cache-dir uv
WORKDIR /src
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --no-cache
COPY agentvisor_sdk ./agentvisor_sdk
USER 1000
CMD [".venv/bin/python", "-m", "agentvisor_sdk.migrate"]
