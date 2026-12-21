FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless python3 python3-venv ca-certificates curl && rm -rf /var/lib/apt/lists/*
ADD packages/flink-1.20.3-bin-scala_2.12.tgz /opt/
RUN ln -s /opt/flink-1.20.3 /opt/flink && python3 -m venv /opt/pyflink
ARG PIP_INDEX_URL=https://mirrors.huaweicloud.com/repository/pypi/simple
RUN /opt/pyflink/bin/pip install --no-cache-dir --timeout 60 --retries 3 --index-url "$PIP_INDEX_URL" apache-flink==1.20.3 kafka-python==2.2.15
COPY packages/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/
COPY config.yaml /opt/flink/conf/config.yaml
RUN useradd -u 1000 -m flink && chown -R flink:flink /opt/flink-1.20.3
ENV FLINK_HOME=/opt/flink PATH=/opt/pyflink/bin:$PATH
USER flink
