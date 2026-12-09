FROM apache/spark:3.5.10-java17-python3
USER root
ENV M=https://repo1.maven.org/maven2
# Iceberg, PostgreSQL (catalogue JDBC), Kafka, Elasticsearch
ADD --chmod=644 $M/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.2/iceberg-spark-runtime-3.5_2.12-1.10.2.jar /opt/spark/jars/
ADD --chmod=644 $M/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar /opt/spark/jars/
ADD --chmod=644 $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=644 $M/org/elasticsearch/elasticsearch-spark-30_2.12/8.19.23/elasticsearch-spark-30_2.12-8.19.23.jar /opt/spark/jars/
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY start.sh /opt/start.sh
RUN sed -i 's/\r$//' /opt/start.sh /opt/spark/conf/spark-defaults.conf && chmod +x /opt/start.sh \
 && chown -R spark:spark /opt/spark/conf
USER spark
