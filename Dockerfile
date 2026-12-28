FROM python:3.11-slim-bookworm

# Java pour PySpark
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 \
    SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY pyproject.toml README.md ./
COPY playlistique ./playlistique
COPY sql ./sql
COPY orchestration ./orchestration
RUN pip install --no-cache-dir --no-deps -e .

ENTRYPOINT ["playlistique"]
CMD ["tout"]
