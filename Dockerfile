# Local runtime for the pipeline: pinned Java + Python + Spark/Delta.
# Why Docker: Spark 4.x needs Java 17/21 and a Linux-like filesystem; this
# keeps laptop runs identical to CI regardless of the host's Python/Java.
FROM python:3.12-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    REQUIRE_SPARK=1

WORKDIR /app

# Install dependencies first (cached layer), then the source.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install ".[spark,ml,aws,dev]"

COPY . .
RUN pip install --no-deps -e .

CMD ["pytest", "-q"]
