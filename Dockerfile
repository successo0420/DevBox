FROM python:3.14-slim

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends openssh-client \
    && apt-get clean
RUN pip install --no-cache-dir uv
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev
COPY src ./src
CMD [".venv/bin/uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8085"]
