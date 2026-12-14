FROM eclipse-temurin:17-jre-jammy@sha256:fd8fcfc0a08450cb9989b780d5c2d4e62d10d94bb7a0624e41d5431dc09fbaf9 AS java
FROM apache/spark:3.5.10@sha256:d79ec39f0552167c9f706ba372458a41b608ffe2f7227dd9e692f653361b377a AS spark
FROM apache/airflow:slim-2.8.1-python3.11@sha256:751babd58a83e44ae23c393fe1552196c25f3e2683c97db1a6d98b7d15e7a0e8
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ADD --checksum=sha256:69020b3bd20984543e817393f2e6c01a890ef2e37a77dd11d6d8508181d079ab https://jdbc.postgresql.org/download/postgresql-42.7.5.jar /opt/spark/jars/postgresql-42.7.5.jar
USER root
RUN chmod 644 /opt/spark/jars/postgresql-42.7.5.jar
COPY requirements.txt /tmp/pipeline-requirements.txt
RUN PIP_USER=false python -m pip install --no-cache-dir -r /tmp/pipeline-requirements.txt
USER airflow
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
# The older python-daemon bundled with Airflow imports pkg_resources at startup.
RUN python -m pip install --no-cache-dir 'apache-airflow==2.8.1' \
        'apache-airflow-providers-postgres==5.10.0' 'python-daemon==3.1.2' \
    && python -m pip check
