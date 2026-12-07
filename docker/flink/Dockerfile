FROM flink:1.20.4-scala_2.12-java17 AS flink-base

FROM eclipse-temurin:17-jdk-jammy AS udf-builder
WORKDIR /build
COPY --from=flink-base /opt/flink/lib/flink-table-api-java-uber-1.20.4.jar /build/flink-table-api.jar
COPY docker/flink/udf/HmacPseudonymizeFunction.java /build/src/com/fintech/lakehouse/flink/HmacPseudonymizeFunction.java
RUN mkdir -p /build/classes \
    && javac -cp /build/flink-table-api.jar -d /build/classes /build/src/com/fintech/lakehouse/flink/HmacPseudonymizeFunction.java \
    && jar cf /build/fintech-udfs.jar -C /build/classes .

FROM flink-base

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        python3 \
        python-is-python3 \
        python3-grpcio \
        python3-ruamel.yaml \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/flink/opt/python_lib /opt/flink/usrlib /opt/flink/jobs \
    && python3 -m zipfile -e /opt/flink/opt/python/pyflink.zip /opt/flink/opt/python_lib \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/lib/ \
    && chmod +x /opt/flink/opt/python_lib/pyflink/bin/*.sh

COPY docker/flink/install_jars.py /tmp/install_jars.py
COPY --from=udf-builder /build/fintech-udfs.jar /opt/flink/usrlib/fintech-udfs.jar

RUN python3 /tmp/install_jars.py \
    && rm -f /tmp/install_jars.py \
    && chown -R flink:flink \
        /opt/flink/opt/python_lib \
        /opt/flink/lib/hadoop-client-*.jar \
        /opt/flink/lib/flink-s3-fs-hadoop-*.jar \
        /opt/flink/usrlib \
        /opt/flink/jobs

COPY --chown=flink:flink streaming/jobs/ /opt/flink/jobs/

ENV PYFLINK_CLIENT_EXECUTABLE=python3 \
    PYFLINK_PYTHON=python3 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/opt/flink/jobs:/opt/flink/opt/python_lib:/opt/flink/opt/python/py4j-0.10.9.7-src.zip:/opt/flink/opt/python/cloudpickle-2.2.0-src.zip

USER flink
