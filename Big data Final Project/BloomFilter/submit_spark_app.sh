#!/bin/bash
cd ~/cluster
spark-submit \
    --class cn.spark.study.streaming.DistributedTransformBlacklist \
    --master spark://master-node:7077 \
    --deploy-mode client \
    --driver-memory 1g \
    --executor-memory 1g \
    --num-executors 2 \
    --executor-cores 1 \
    --conf spark.driver.host=master-node \
    --conf spark.driver.bindAddress=0.0.0.0 \
    target/spark-streaming-blacklist-1.0-SNAPSHOT.jar