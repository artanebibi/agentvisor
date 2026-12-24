FROM python:3.12-slim
RUN pip install --no-cache-dir uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache
COPY app.py ./
USER 1000
EXPOSE 8080
CMD [".venv/bin/uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080"]
