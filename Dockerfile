# syntax=docker/dockerfile:1
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 etl \
    && install -d -o etl -g etl /state
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src/ src/
RUN pip install --no-cache-dir '.[local]'
COPY --chmod=644 examples/orders* examples/
ADD --chmod=644 --checksum=sha256:39ea09e6c03550a300b9d9ab498949836d2d434e441da4c12a943a086e396940 \
    https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar \
    /opt/iceberg/runtime.jar
RUN chmod 755 /app/examples /opt/iceberg
USER etl
ENV SPARK_LOCAL_IP=127.0.0.1 ICEBERG_RUNTIME_JAR=/opt/iceberg/runtime.jar
ENTRYPOINT ["iceberg-etl"]
