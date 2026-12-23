ARG BASE_IMAGE=python:3.11.14-slim-bookworm@sha256:65a93d69fa75478d554f4ad27c85c1e69fa184956261b4301ebaf6dbb0a3543d
FROM ${BASE_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
COPY requirements.txt requirements-spark.txt requirements-f02.txt requirements-f02.lock /tmp/requirements/
RUN python -m pip install --no-cache-dir -c /tmp/requirements/requirements-f02.lock -r /tmp/requirements/requirements-f02.txt && python -m pip check
COPY deployment/f02/resolve_jars.py /tmp/resolve_jars.py
RUN python /tmp/resolve_jars.py && python -m pip freeze --all > /opt/freewaypulse/python-resolved.txt
ENV PYTHONPATH=/workspace/src PYSPARK_PYTHON=/usr/local/bin/python PYTHONUNBUFFERED=1
COPY src/ /workspace/src/
COPY deployment/f02/ /workspace/deployment/f02/
CMD ["python", "deployment/f02/smoke.py"]
