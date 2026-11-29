FROM flink:1.18.1-scala_2.12-java11

LABEL maintainer="Smart Grid KSA Streaming Team"
LABEL project="Saudi Smart Grid Digital Twin"
LABEL compliance="NCA ECC-1:2018 / Sovereign Cloud"

# Install Python3, curl, and dependencies for PyFlink + Kafka connector JAR
USER root
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
      python3 \
      python3-pip \
      python3-dev \
      build-essential \
      curl && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /opt/flink/usrlib

COPY requirements.txt .
RUN PIP_BREAK_SYSTEM_PACKAGES=1 pip3 install --no-cache-dir -r requirements.txt

COPY --chown=flink:flink . /opt/flink/usrlib/streaming

ENV PYTHONPATH=/opt/flink/usrlib \
    PYTHONUNBUFFERED=1

# Switch back to flink unprivileged user
USER flink

ENTRYPOINT ["/docker-entrypoint.sh"]
CMD ["help"]
