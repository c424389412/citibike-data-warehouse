
FROM ubuntu:22.04

RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        openjdk-8-jdk-headless \
        ca-certificates \
        curl \
        iputils-ping \
        iproute2 \
        procps \
        python3 \
        tini && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH=${JAVA_HOME}/bin:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${PATH}

ADD hadoop-3.3.6.tar.gz /opt/

RUN ln -s /opt/hadoop-3.3.6 /opt/hadoop && \
    groupadd -g 1000 hadoop && \
    useradd -m -u 1000 -g hadoop -s /bin/bash hadoop && \
    mkdir -p /data/hdfs/namenode \
             /data/hdfs/datanode \
             /data/hdfs/checkpoint \
             /data/tmp/hadoop \
             /data/logs/hadoop && \
    chown -R hadoop:hadoop /opt/hadoop-3.3.6 /data

COPY conf/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY conf/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml
COPY conf/hadoop-env.sh /opt/hadoop/etc/hadoop/hadoop-env.sh

COPY entrypoint.sh /usr/local/bin/entrypoint.sh

RUN chmod +x /usr/local/bin/entrypoint.sh

USER hadoop

WORKDIR /home/hadoop

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/entrypoint.sh"]

CMD ["namenode"]
