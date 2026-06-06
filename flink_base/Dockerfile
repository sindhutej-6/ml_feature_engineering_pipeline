FROM flink:1.18.1-java11

# Install Python 3 and pip
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip python3-dev curl wget && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# Install PyFlink
RUN pip3 install --no-cache-dir --default-timeout=1000 apache-flink==1.18.1 kafka-python

# Download Flink Kafka SQL Connector
RUN wget -q -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar


