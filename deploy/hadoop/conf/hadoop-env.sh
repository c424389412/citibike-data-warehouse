
#!/bin/bash

export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64

export HADOOP_HOME=/opt/hadoop

export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop

export HADOOP_LOG_DIR=/data/logs/hadoop

export HDFS_NAMENODE_OPTS="-Xms256m -Xmx768m"

export HDFS_DATANODE_OPTS="-Xms256m -Xmx768m"

export HDFS_SECONDARYNAMENODE_OPTS="-Xms128m -Xmx512m"
