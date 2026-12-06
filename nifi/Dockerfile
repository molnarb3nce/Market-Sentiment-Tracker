# NiFi with the project's Python pipeline installed, so ExecuteStreamCommand can
# run `python -m mst_pipeline <step>`. The repository is bind-mounted at /opt/mst
# (see docker-compose.yml), so code changes need no rebuild; dependency changes do.
ARG NIFI_VERSION=2.13.0
FROM apache/nifi:${NIFI_VERSION}

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*
COPY pipeline/requirements.txt pipeline/requirements-nlp.txt /tmp/mst/
# CPU-only torch wheel: the default Linux wheel bundles CUDA (several GB).
RUN python3 -m venv /opt/mst-venv \
 && /opt/mst-venv/bin/pip install --no-cache-dir -r /tmp/mst/requirements.txt \
 && /opt/mst-venv/bin/pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu \
 && /opt/mst-venv/bin/pip install --no-cache-dir -r /tmp/mst/requirements-nlp.txt
USER nifi
