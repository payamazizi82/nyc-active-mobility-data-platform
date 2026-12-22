FROM apache/spark:4.1.3-scala2.13-java17-python3-ubuntu

ARG HADOOP_VERSION=3.4.2
ARG DELTA_VERSION=4.3.0
ARG AWS_SDK_BUNDLE_VERSION=2.35.4

USER root

# Hadoop AWS / S3A
RUN wget -q \
    "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
    -O "${SPARK_HOME}/jars/hadoop-aws-${HADOOP_VERSION}.jar"

RUN wget -q \
    "https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_BUNDLE_VERSION}/bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
    -O "${SPARK_HOME}/jars/bundle-${AWS_SDK_BUNDLE_VERSION}.jar"

# Delta Lake (Scala 2.13)
RUN wget -q \
    "https://repo1.maven.org/maven2/io/delta/delta-spark_2.13/${DELTA_VERSION}/delta-spark_2.13-${DELTA_VERSION}.jar" \
    -O "${SPARK_HOME}/jars/delta-spark_2.13-${DELTA_VERSION}.jar"

RUN wget -q \
    "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
    -O "${SPARK_HOME}/jars/delta-storage-${DELTA_VERSION}.jar"


# Install Python dependencies for GX + Spark
RUN pip install --no-cache-dir \
    great_expectations==1.24.0 \
    pyspark==4.1.3 \
    pandas \
    pyarrow

USER 185

