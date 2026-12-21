FROM bike-hadoop:3.3.6

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-numpy tzdata \
    && rm -rf /var/lib/apt/lists/*

ADD spark-3.5.8-bin-hadoop3.tgz /opt/

RUN ln -s /opt/spark-3.5.8-bin-hadoop3 /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH=${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}
ENV PYSPARK_PYTHON=/usr/bin/python3

RUN mkdir -p /data/spark/local /data/spark/work \
    && chown -R hadoop:hadoop \
        /opt/spark-3.5.8-bin-hadoop3 \
        /data/spark

USER hadoop

WORKDIR /home/hadoop

ENTRYPOINT ["/usr/bin/tini", "--"]

CMD ["bash"]