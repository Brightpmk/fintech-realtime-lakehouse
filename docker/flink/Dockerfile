FROM flink:1.20.4-scala_2.12-java17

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
