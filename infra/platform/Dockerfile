FROM mirror.gcr.io/apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79
# build-certs/ may hold the CA bundle of a TLS-intercepting proxy (ca-bundle.crt); without it, the system trust store
# is copied in its place. It stays in the image at /opt/build-certs, but only pip uses it: PIP_CERT is reset at the end
USER root
COPY build-certs/ /opt/build-certs/
RUN [ -s /opt/build-certs/ca-bundle.crt ] || cp /etc/ssl/certs/ca-certificates.crt /opt/build-certs/ca-bundle.crt
USER airflow
ENV PIP_CERT=/opt/build-certs/ca-bundle.crt
# dbt lives in its own venv to avoid dependency clashes with Airflow; Cosmos calls it via dbt_executable_path
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core~=1.9.0" "dbt-postgres~=1.9.0"
RUN pip install --no-cache-dir "apache-airflow==2.10.5" "astronomer-cosmos~=1.10.0" boto3 minio pandas pyarrow
# DataHub: Airflow plugin (listener based "v2" plugin; 1.6+ of the plugin require Airflow 3, so 1.5.0.19 is the newest for 2.10.5) in the main env; the ingestion CLI (1.9.0.3, matches the server) in its own venv
RUN pip install --no-cache-dir "acryl-datahub-airflow-plugin==1.5.0.19" "apache-airflow==2.10.5" \
 && python -m venv /home/airflow/datahub-venv \
 && /home/airflow/datahub-venv/bin/pip install --no-cache-dir "acryl-datahub[dbt,postgres,datahub-rest]==1.9.0.3"
ENV PIP_CERT=""
