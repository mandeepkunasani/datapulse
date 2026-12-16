FROM apache/spark:3.5.3-python3
USER root
# Kafka + S3A connectors baked in so the job starts offline
RUN cd /opt/spark/jars && \
    for u in \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ; \
    do curl -fsSLO "$u"; done
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 pytest==8.3.4
COPY jobs /opt/datapulse/jobs
COPY tests /opt/datapulse/tests
USER spark
WORKDIR /opt/datapulse
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/opt/datapulse/jobs/streaming_job.py"]
