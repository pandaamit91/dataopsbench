# DataOpsBench episode sandbox. One container per episode; see dataopsbench/sandbox.py.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp
# pyiceberg 0.8.1 has no prebuilt Linux ARM wheel and compiles a small Cython extension.
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/dataopsbench
COPY pyproject.toml README.md ./
COPY dataopsbench ./dataopsbench
RUN pip install --no-cache-dir ".[dev]"
COPY tasks ./tasks
COPY tests ./tests
# Containers run as the host user's uid: make the code readable regardless of host file modes
RUN chmod -R a+rX /opt/dataopsbench
