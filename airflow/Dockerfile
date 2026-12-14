FROM eclipse-temurin:17-jre-jammy@sha256:fd8fcfc0a08450cb9989b780d5c2d4e62d10d94bb7a0624e41d5431dc09fbaf9 AS java
FROM apache/spark:3.5.10@sha256:d79ec39f0552167c9f706ba372458a41b608ffe2f7227dd9e692f653361b377a AS spark
FROM apache/airflow:2.8.1-python3.11@sha256:fbe7985140238825cb3040b26254f8a65ec89e9f99e05254a5d550f774129a59
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ADD --checksum=sha256:69020b3bd20984543e817393f2e6c01a890ef2e37a77dd11d6d8508181d079ab https://jdbc.postgresql.org/download/postgresql-42.7.5.jar /opt/spark/jars/postgresql-42.7.5.jar
USER root
RUN chmod 644 /opt/spark/jars/postgresql-42.7.5.jar
USER airflow
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
RUN pip install --no-cache-dir 'psycopg2-binary==2.9.9'
