# openmetadata-ingestion-contrib

Framework for customizing existing connectors of the OpenMetadata platform.
Simply it allows replacing or extending the original implementation while still using the OpenMetadata UI integration of the connectors.

Existing connectors will be shadowed by the newly developed solutions.

## Installation

Installations is similar to adding a custom connector, see [Prepare the Ingestion Image
](https://docs.open-metadata.org/latest/connectors/custom-connectors#step-4-prepare-the-ingestion-image)

Additionally a config file needs to be provided, which enables the patching / shadowing of the existing connector.

```yaml
patch-service-specs:
   # <contrib implementation name>: <target connector>
   "mariadb_example": mariadb
   "kafka_example": kafka
```

Finally the patching can be executed with
```bash
patch-service-specs
```

For a whole example see [Dockerfile](./Dockerfile)

## Project structure
- `./src` contains the connector implementations like in the official [OpenMetadata repository](https://github.com/open-metadata/OpenMetadata/tree/main/ingestion/src/metadata/ingestion/source).
The package structure needs to be identical except for the last connector name. `service_spec.py` files should point the new customized implementation.
It also provides some example connectors.

- `local-openmetadata-stack` contains a Docker Compose file to deploy a Open Metadata instance locally (PostgreSQL +
OpenSearch). It is derived from the upstream `docker-compose-postgres.yml` release
asset of the targeted OpenMetadata version. It should be started using the `Makefile` in the root directory.

## Configuration

The patch process can be configured with the [config.yaml](./config.example.yaml).
The `config.yaml` file needs to exist where the command `patch-service-specs` is executed.

`patch-service-specs` contains a list of connectors whose `service_spec.py` files should be patched. 

```yaml
patch-service-specs:
   # <contrib implementation name>: <target connector>
   "mariadb_example": mariadb
   "kafka_example": kafka
```
The modules names are derived from the directory in which the `service_spec.py` files are placed (for 
`src/ingestion_contrib/ingestion/source/database/mariadb_example/service_spec.py` the config entry is `mariadb_example`).

## Local Dev Stack

1. Setup a virtual environment for Python and install dependencies with 
    ```shell
    pip install -e .
    ```
2. (Optional) To reach endpoints signed by a corporate CA, place the CA certificates (`*.crt`) in
   `local-openmetadata-stack/ca-certs/`. They are added to the CA bundle of the ingestion image.
   When building the [Dockerfile](./Dockerfile) without Docker Compose, pass the folder as build context:
   `docker build --build-context ca-certs=./local-openmetadata-stack/ca-certs ...`
3. Start local Docker containers with 
   ```shell
   make local-openmetadata-stack
   ```
4. Set up a new service and ingestion in the Open Metadata dashboard at http://localhost:8585 to test custom connectors. 
Refer to the [documentation for the various connectors](https://docs.open-metadata.org/latest/connectors) for a step-by-step guide how to set them up.

### Connecting to services outside the local stack

Connectors run inside the ingestion container, so `localhost` does not point to your machine. Use `host.docker.internal`
instead, e.g. to reach a service in a Kubernetes cluster through a port-forward:

```shell
kubectl port-forward svc/my-kafka-connect 8083:8083
```

and set the host of the service in Open Metadata to `http://host.docker.internal:8083`. With Docker Engine on Linux
(without Docker Desktop) the port-forward also has to listen on the Docker bridge, e.g. by adding `--address 0.0.0.0`,
which exposes the port to your network.

Port-forwards do not work for Kafka brokers, because clients reconnect to the advertised broker addresses. Use an external
listener, or the local broker (`make local-kafka`, reachable as `kafka:9092` within the stack).

### Updating the ingestion container

Run ```make update-ingestion-container``` to restart the local Open Metadata stack with a rebuild of the ingestion container.
