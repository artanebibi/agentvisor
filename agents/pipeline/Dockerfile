FROM python:3.12-slim
RUN pip install --no-cache-dir uv
WORKDIR /src/agents/pipeline
COPY --from=sdk pyproject.toml /src/sdk/python/
COPY --from=sdk agentvisor_sdk /src/sdk/python/agentvisor_sdk
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache
COPY main.py baseline.py pipeline.py ./
USER 1000
CMD [".venv/bin/python", "main.py"]
