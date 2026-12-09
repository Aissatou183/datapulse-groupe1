# Image Hadoop construite à partir de la distribution Apache (amd64 et arm64)
FROM eclipse-temurin:11-jre-jammy
ARG TARGETARCH
ARG HADOOP_VERSION=3.4.3

RUN apt-get update && apt-get install -y --no-install-recommends curl python3 procps \
 && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    suffixe=""; [ "$TARGETARCH" = "arm64" ] && suffixe="-aarch64"; \
    f="hadoop-${HADOOP_VERSION}${suffixe}.tar.gz"; \
    chemin="hadoop/common/hadoop-${HADOOP_VERSION}/$f"; \
    curl -fL --retry 3 -o /tmp/$f "https://dlcdn.apache.org/$chemin" \
      || curl -fL --retry 3 -o /tmp/$f "https://archive.apache.org/dist/$chemin"; \
    attendu=$(curl -fsL "https://archive.apache.org/dist/$chemin.sha512" | awk '{print $NF}'); \
    echo "$attendu  /tmp/$f" | sha512sum -c -; \
    mkdir -p /opt/hadoop; tar -xzf /tmp/$f -C /opt/hadoop --strip-components=1; \
    rm -rf /tmp/$f /opt/hadoop/share/doc

ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:$PATH
COPY core-site.xml hdfs-site.xml mapred-site.xml /opt/hadoop/etc/hadoop/
COPY start-namenode.sh /opt/start-namenode.sh

RUN useradd -m -u 1000 hadoop \
 && echo "export JAVA_HOME=$JAVA_HOME" >> /opt/hadoop/etc/hadoop/hadoop-env.sh \
 && sed -i 's/\r$//' /opt/start-namenode.sh && chmod +x /opt/start-namenode.sh \
 && mkdir -p /data/name /data/data /opt/hadoop/logs \
 && chown -R hadoop:hadoop /data /opt/hadoop/logs
USER hadoop
