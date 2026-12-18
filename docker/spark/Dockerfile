# Image commune du cluster : Spark Master, 2 Spark Workers, Spark History Server et Jupyter.
# Le driver (Jupyter) et les executors (Workers) partagent ainsi exactement la même version de
# Spark (3.5.10), de Java (17) et de Python (3.10) : pas d'erreur
# « Python in worker has different version than that in driver ».
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

# Connecteurs ajoutés au classpath Spark (/opt/spark/jars) :
#  - hadoop-aws + aws-java-sdk-bundle : accès S3A à MinIO (même version que le Hadoop 3.3.4 embarqué)
#  - spark-sql-kafka + dépendances    : source/sink Kafka pour Structured Streaming (Parties 4-5)
#  - delta-spark + delta-storage      : Delta Lake pour la couche Gold (Partie 5)
ARG SPARK_VERSION=3.5.10
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG DELTA_VERSION=3.2.1
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/spark/jars; \
    for path in \
      org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar \
      com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
      io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar ; do \
        curl -fsSL --retry 3 -O "${MAVEN}/${path}"; \
    done

# Environnement Python du driver ET des executors (Jupyter, pandas pour l'affichage, client Kafka)
RUN pip3 install --no-cache-dir \
      "jupyterlab>=4.2,<5" ipykernel nbconvert \
      "numpy<2" "pandas==2.2.3" "pyarrow==16.1.0" \
      "kafka-python>=2.0.3"

ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:${PATH} \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN mkdir -p /opt/spark-events /opt/workspace && chmod 777 /opt/spark-events /opt/workspace

# ---------------------------------------------------------------- Jalon 2 (Parties 4 à 6)
#  - GraphFrames 0.9.3 : artefact « spark3_2.12 » = compilé pour Spark 3.5.x et Scala 2.12 (il s'appuie
#    sur le GraphX livré avec Spark, déjà présent dans /opt/spark/jars) + son enveloppe Python
#    graphframes-py de même version ;
#  - delta-spark (API Python DeltaTable) : --no-deps pour ne pas réinstaller PySpark depuis PyPI,
#    la version de Spark reste celle de l'image ;
#  - networkx + matplotlib : dessin du sous-graphe suspect (Partie 6).
ARG GRAPHFRAMES_VERSION=0.9.3
RUN set -eux; cd /opt/spark/jars; \
    curl -fsSL --retry 3 -O \
      "${MAVEN}/io/graphframes/graphframes-spark3_2.12/${GRAPHFRAMES_VERSION}/graphframes-spark3_2.12-${GRAPHFRAMES_VERSION}.jar"
RUN pip3 install --no-cache-dir --no-deps \
      "graphframes-py==${GRAPHFRAMES_VERSION}" "delta-spark==${DELTA_VERSION}" \
 && pip3 install --no-cache-dir importlib_metadata "networkx>=3.2,<3.5" "matplotlib>=3.8,<3.10"

WORKDIR /opt/workspace
