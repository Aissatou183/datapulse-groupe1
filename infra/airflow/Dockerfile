FROM apache/airflow:3.3.0
USER root
ENV M=https://repo1.maven.org/maven2
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*
# Mêmes JAR que l'image Spark du groupe (Iceberg + pilote PostgreSQL du catalogue JDBC)
ADD --chmod=644 $M/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.2/iceberg-spark-runtime-3.5_2.12-1.10.2.jar /opt/jars/
ADD --chmod=644 $M/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar /opt/jars/
USER airflow
# PySpark en version 3.5.x comme le cluster ; si 3.5.10 est introuvable sur PyPI, mettre 3.5.8
RUN pip install --no-cache-dir pyspark==3.5.10
USER root
RUN chmod 755 /opt/jars
USER airflow
