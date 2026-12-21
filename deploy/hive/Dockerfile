FROM bike-hadoop:3.3.6

USER root

ADD apache-hive-3.1.3-bin.tar.gz /opt/

RUN ln -s /opt/apache-hive-3.1.3-bin /opt/hive

ENV HIVE_HOME=/opt/hive
ENV HIVE_CONF_DIR=/opt/hive/conf
ENV PATH=${HIVE_HOME}/bin:${PATH}

COPY mysql-connector-j-8.4.0.jar /opt/hive/lib/

RUN chown -R hadoop:hadoop /opt/apache-hive-3.1.3-bin

USER hadoop

WORKDIR /home/hadoop

ENTRYPOINT ["/usr/bin/tini", "--"]

CMD ["bash"]