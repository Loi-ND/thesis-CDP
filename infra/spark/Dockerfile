# FROM python:3.12.3
FROM loind31/spark:v0

# RUN mkdir /workspace
# RUN mkdir -p /workspace/spark-events
# WORKDIR /workspace

RUN pip install sqlalchemy==2.0.48 --no-cache-dir &&\
    pip install starrocks==1.3.3 --no-cache-dir
# COPY java /workspace/java
# ENV JAVA_HOME=/workspace/java
# ENV PATH=$PATH::$JAVA_HOME/bin

# COPY spark /workspace/spark
# COPY aws-java-sdk-bundle-1.12.262.jar /workspace/spark/jars/aws-java-sdk-bundle-1.12.262.jar
# COPY hadoop-aws-3.3.4.jar /workspace/spark/jars/hadoop-aws-3.3.4.jar
# ENV SPARK_HOME=/workspace/spark
# ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
# ENV CLASSPATH=$CLASSPATH:/workspace/spark/jars/*
# ENV PYTHONPATH=$PYTHONPATH:$SPARK_HOME/python/lib/pyspark.zip:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip