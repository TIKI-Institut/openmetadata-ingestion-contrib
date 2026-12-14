ARG OPENMETADATA_INGESTION_IMAGE_VERSION
FROM openmetadata/ingestion:${OPENMETADATA_INGESTION_IMAGE_VERSION}

# patch-service-specs configuration
ARG PATCH_SPECS_CONFIG=config.example.yaml

# Optional additional CA certificates
# Provide them via the `ca-certs` build context, e.g. `--build-context ca-certs=./local-openmetadata-stack/ca-certs`.
USER root
COPY --from=ca-certs . /usr/local/share/ca-certificates/
RUN update-ca-certificates
ENV REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt
USER airflow

RUN mkdir ./ingestion_contrib
COPY --chown=airflow ./src ./ingestion_contrib/src
COPY --chown=airflow pyproject.toml ./ingestion_contrib
COPY --chown=airflow ${PATCH_SPECS_CONFIG} ./ingestion_contrib/config.yaml

RUN cd ingestion_contrib && pip install .

RUN cd ingestion_contrib && patch-service-specs
