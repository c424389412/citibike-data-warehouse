
#!/bin/bash

set -e

case "$1" in

    namenode)

        if [ ! -f /data/hdfs/namenode/current/VERSION ]; then

            echo "NameNode is not initialized."
            echo "Please format the new NameNode first."
            exit 1

        fi

        echo "Starting NameNode..."

        hdfs --daemon start secondarynamenode

        exec hdfs namenode

        ;;

    datanode)

        echo "Starting DataNode..."

        exec hdfs datanode

        ;;

    *)

        exec "$@"

        ;;

esac
