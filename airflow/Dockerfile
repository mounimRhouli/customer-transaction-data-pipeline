FROM eclipse-temurin:17-jre-jammy AS java
FROM apache/spark:3.5.0 AS spark
FROM apache/airflow:2.8.1-python3.11
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
RUN pip install --no-cache-dir 'psycopg2-binary==2.9.9'
