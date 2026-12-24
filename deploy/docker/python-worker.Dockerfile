# The Python worker (ADR 0027), for a cluster that mixes Go and Python
# workers. The build context is the Python package:
# docker build -f deploy/docker/python-worker.Dockerfile python
FROM python:3.13-slim
COPY pyproject.toml /src/
COPY mapreduce_reloaded /src/mapreduce_reloaded
RUN pip install --no-cache-dir "/src[compression]" && rm -r /src
# The user of the Go image (distroless nonroot), so that either kind of worker
# can write to the output volume and to a job's output.
USER 65532:65532
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "mapreduce_reloaded.worker"]
