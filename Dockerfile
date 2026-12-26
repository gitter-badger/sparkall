# Reproduces the evaluation of Squerall, see evaluation/README.md
# Build it from the root of the repository: docker build -t squerall .

# ---- Squerall and the data loader, built from this repository ----
FROM maven:3.9-eclipse-temurin-11 AS build-squerall
WORKDIR /build
COPY pom.xml .
COPY src/main src/main
RUN mvn -B -ntp package

FROM maven:3.9-eclipse-temurin-11 AS build-loader
WORKDIR /build
COPY evaluation/SQLtoNOSQL .
RUN mvn -B -ntp package

# ---- Downloads, one stage each so that they run in parallel ----
FROM ubuntu:20.04 AS downloader
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

FROM downloader AS hadoop
ARG HADOOP_VERSION=2.9.2
RUN mkdir /hadoop && \
    curl -fsSL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz | \
    tar xz -C /hadoop --strip-components=1 --exclude='*/share/doc'

FROM downloader AS hive
ARG HIVE_VERSION=3.1.1
ARG MYSQL_CONNECTOR_VERSION=8.0.13
RUN mkdir /hive && \
    curl -fsSL https://archive.apache.org/dist/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz | \
    tar xz -C /hive --strip-components=1 && \
    curl -fsSL -o /hive/lib/mysql-connector-java.jar \
    https://repo1.maven.org/maven2/mysql/mysql-connector-java/${MYSQL_CONNECTOR_VERSION}/mysql-connector-java-${MYSQL_CONNECTOR_VERSION}.jar

FROM downloader AS presto
ARG PRESTO_VERSION=304
RUN mkdir /presto && \
    curl -fsSL https://repo1.maven.org/maven2/io/prestosql/presto-server/${PRESTO_VERSION}/presto-server-${PRESTO_VERSION}.tar.gz | \
    tar xz -C /presto --strip-components=1 && \
    curl -fsSL -o /presto/presto \
    https://repo1.maven.org/maven2/io/prestosql/presto-cli/${PRESTO_VERSION}/presto-cli-${PRESTO_VERSION}-executable.jar && \
    chmod +x /presto/presto

FROM downloader AS spark
# Has to match spark.version in pom.xml
ARG SPARK_VERSION=3.5.10
RUN mkdir /spark && \
    curl -fsSL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz | \
    tar xz -C /spark --strip-components=1

# BSBM data. Only 03Producer, 04Product, 08Offer, 09Person and 10Review are used
FROM maven:3.9-eclipse-temurin-11 AS bsbm
RUN curl -fsSL -o /tmp/bsbm.zip https://sourceforge.net/projects/bsbmtools/files/latest/download && \
    cd /tmp && jar xf bsbm.zip && \
    cd bsbmtools-0.2 && \
    bash ./generate -fc -pc 1000 -s sql -fn /data/input && \
    cd /data/input && \
    rm 01* 02* 05* 06* 07*

# ---- The image itself ----
FROM ubuntu:20.04

LABEL org.opencontainers.image.authors="Mohamed Nadjib Mami"

ENV DEBIAN_FRONTEND=noninteractive

# Java 11 runs everything but Hadoop, Hive and Presto, which need Java 8
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates curl gnupg less vim time procps \
        openjdk-8-jdk-headless openjdk-11-jdk-headless \
        openssh-server openssh-client python3 python-is-python3 && \
    update-alternatives --set java /usr/lib/jvm/java-11-openjdk-amd64/bin/java && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Install MongoDB, Cassandra and MySQL (user and password: root)
RUN curl -fsSL https://pgp.mongodb.com/server-4.4.asc | gpg --dearmor -o /usr/share/keyrings/mongodb.gpg && \
    echo "deb [arch=amd64 signed-by=/usr/share/keyrings/mongodb.gpg] https://repo.mongodb.org/apt/ubuntu focal/mongodb-org/4.4 multiverse" \
        > /etc/apt/sources.list.d/mongodb.list && \
    curl -fsSL https://downloads.apache.org/cassandra/KEYS | gpg --dearmor -o /usr/share/keyrings/cassandra.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/cassandra.gpg] https://debian.cassandra.apache.org 41x main" \
        > /etc/apt/sources.list.d/cassandra.list && \
    apt-get update && \
    apt-get install -y --no-install-recommends mongodb-org-server mongodb-org-shell cassandra mysql-server && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /data/db && \
    service mysql start && \
    mysql -u root -e "ALTER USER 'root'@'localhost' IDENTIFIED WITH mysql_native_password BY 'root'" && \
    service mysql stop

# Hadoop starts its daemons through SSH
RUN ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa && \
    cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys && \
    chmod 0600 ~/.ssh/authorized_keys && \
    printf 'Host *\n  StrictHostKeyChecking no\n  LogLevel ERROR\n' > ~/.ssh/config

# Install Hadoop
ENV HADOOP_HOME=/usr/local/hadoop
ENV HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
COPY --from=hadoop /hadoop $HADOOP_HOME
RUN sed -i 's@^export JAVA_HOME=.*@export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64@' $HADOOP_CONF_DIR/hadoop-env.sh && \
    echo '<configuration><property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property></configuration>' \
        > $HADOOP_CONF_DIR/core-site.xml && \
    echo '<configuration><property><name>dfs.replication</name><value>1</value></property></configuration>' \
        > $HADOOP_CONF_DIR/hdfs-site.xml

# Install Hive
ENV HIVE_HOME=/usr/local/hive
COPY --from=hive /hive $HIVE_HOME
COPY evaluation/Hive_files/hive-site.xml $HIVE_HOME/conf/

# Install Presto (Server and CLI)
ENV PRESTO_HOME=/usr/local/presto
COPY --from=presto /presto $PRESTO_HOME
COPY evaluation/Presto_files/config/ $PRESTO_HOME/etc/
COPY evaluation/Presto_files/catalog/ $PRESTO_HOME/etc/catalog/
# If you change it, also change it in node.properties config file
RUN mkdir -p /var/lib/presto

# Install Spark
COPY --from=spark /spark /usr/local/spark

# Install Squerall, along with its input
COPY --from=build-squerall /build/target/squerall-1.0.0.jar /usr/local/Squerall/
COPY --from=build-loader /build/target/sqltonosql_2.12-1.0.0.jar /usr/local/Squerall/
COPY --from=bsbm /data/input /root/data/input
COPY evaluation/input_files /root/input
COPY evaluation/scripts /root

RUN echo "bash /root/welcome.sh" >> /root/.profile

WORKDIR /root
CMD ["/bin/bash", "--login"]
