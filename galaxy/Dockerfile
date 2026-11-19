# Build from the repo root, with the message-broker checkout as a named context:
#   docker buildx build --build-context broker=../message-broker -f galaxy/Dockerfile -t <tag> .
FROM python:3.12-slim
RUN pip install --no-cache-dir flwr==1.43.0
COPY --from=broker pyproject.toml /tmp/mb/pyproject.toml
COPY --from=broker src /tmp/mb/src
RUN pip install --no-cache-dir /tmp/mb && rm -rf /tmp/mb
COPY app /app
COPY galaxy/run.py /opt/flower/run.py
