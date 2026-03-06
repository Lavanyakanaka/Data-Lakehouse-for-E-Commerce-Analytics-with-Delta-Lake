FROM apache/spark:3.5.1

USER root

WORKDIR /opt/app

COPY requirements.txt /opt/app/requirements.txt
RUN pip install --no-cache-dir -r /opt/app/requirements.txt

RUN mkdir -p /opt/app/jars && \
	curl -fL --retry 8 --retry-delay 5 -o /opt/app/jars/delta-spark_2.12-3.2.0.jar https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar && \
	curl -fL --retry 8 --retry-delay 5 -o /opt/app/jars/delta-storage-3.2.0.jar https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar && \
	curl -fL --retry 8 --retry-delay 5 -o /opt/app/jars/antlr4-runtime-4.9.3.jar https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar && \
	curl -fL --retry 8 --retry-delay 5 -o /opt/app/jars/hadoop-aws-3.3.4.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
	curl -fL --retry 8 --retry-delay 5 -o /opt/app/jars/aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
	curl -fL --retry 8 --retry-delay 5 -o /opt/app/jars/wildfly-openssl-1.0.7.Final.jar https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar

COPY src /opt/app/src
COPY data /opt/app/data

ENV PYTHONUNBUFFERED=1

USER spark
