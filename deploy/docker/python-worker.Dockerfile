# Python beside Go: the Python worker (ADR 0027), with mr to run Go job files,
# and the Go worker, which runs Python job files here (ADR 0029). The build
# context is the Python package, and a second one is the Go module:
# docker build -f deploy/docker/python-worker.Dockerfile --build-context go=go python
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY --from=go go.mod go.sum ./
RUN go mod download
COPY --from=go . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags=-s -o /dist/ ./cmd/worker ./cmd/mr

FROM python:3.13-slim
COPY pyproject.toml /src/
COPY mapreduce_reloaded /src/mapreduce_reloaded
RUN pip install --no-cache-dir "/src[compression]" && rm -r /src
COPY --from=build /dist/worker /dist/mr /usr/local/bin/
# The user of the Go image (distroless nonroot), so that either kind of worker
# can write to the output volume and to a job's output.
USER 65532:65532
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "mapreduce_reloaded.worker"]
