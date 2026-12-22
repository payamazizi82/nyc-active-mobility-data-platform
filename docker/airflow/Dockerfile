FROM docker:cli AS docker-cli

FROM apache/airflow:3.0.6

USER root

# Docker CLI
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

# Python dependencies
COPY docker/airflow/requirements.txt /requirements.txt

RUN chown airflow:root /requirements.txt

USER airflow

RUN pip install --no-cache-dir -r /requirements.txt
