# Airflow only starts commands. Spark, dbt and the model live in their own environment (/opt/pipeline),
# because Airflow and dbt need different versions of the same libraries.
FROM eclipse-temurin:17-jre@sha256:7b3f930567d8ba7b2abb76dda6a57a4ee8d626e561358e59913dd10a86284acf AS java

FROM apache/airflow:3.4.1-python3.11@sha256:63b669918abcfc0588dbf7c90328d049919094faa58b268881552aef331a8a5b
USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
RUN install -d -o airflow -g 0 /opt/pipeline /opt/lakehouse /data
USER airflow
ENV JAVA_HOME=/opt/java/openjdk

RUN python -m venv /tmp/uv && /tmp/uv/bin/pip install --no-cache-dir uv==0.12.18
WORKDIR /opt/lakehouse
COPY --chown=airflow:0 pyproject.toml uv.lock README.md ./
RUN UV_PROJECT_ENVIRONMENT=/opt/pipeline UV_LINK_MODE=copy \
    /tmp/uv/bin/uv sync --locked --no-dev --no-install-project --no-cache

# The Delta JARs are part of the image, so nothing is downloaded when a job starts.
ADD --chown=airflow:0 --checksum=sha256:2b764b00df8992ed9443aa7bd2a22c8de3ac09678ffa5b64875fa5f7fbbe8f14 \
    https://repo1.maven.org/maven2/io/delta/delta-spark_4.3_2.13/4.5.0/delta-spark_4.3_2.13-4.5.0.jar /tmp/jars/
ADD --chown=airflow:0 --checksum=sha256:995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e \
    https://repo1.maven.org/maven2/io/delta/delta-storage/4.5.0/delta-storage-4.5.0.jar /tmp/jars/
RUN cp /tmp/jars/*.jar /opt/pipeline/lib/python3.11/site-packages/pyspark/jars/ \
    && /opt/pipeline/bin/python -c "import duckdb; duckdb.sql('INSTALL delta')"

COPY --chown=airflow:0 src ./src
RUN UV_PROJECT_ENVIRONMENT=/opt/pipeline UV_LINK_MODE=copy \
    /tmp/uv/bin/uv sync --locked --no-dev --no-editable --no-cache
COPY --chown=airflow:0 dbt ./dbt
COPY --chown=airflow:0 dags /opt/airflow/dags

ENV LAKEHOUSE_ROOT=/data/lake LAKEHOUSE_ARCHIVE=/source/online_retail_ii.zip LAKEHOUSE_DBT=/opt/lakehouse/dbt
WORKDIR /opt/airflow
