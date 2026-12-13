# kawa

A Kafka gateway that sits between Kafka clients and a Kafka cluster. RBAC, virtual topics and governance are optional modules you switch on or off; authentication is set per listener.

[![build](https://img.shields.io/github/actions/workflow/status/kawa-platform/kawa-gateway/maven.yml?branch=main&label=build)](https://github.com/kawa-platform/kawa-gateway/actions/workflows/maven.yml)
[![release](https://img.shields.io/github/v/release/kawa-platform/kawa-gateway)](https://github.com/kawa-platform/kawa-gateway/releases/latest)
[![coverage](https://img.shields.io/codecov/c/github/kawa-platform/kawa-gateway)](https://codecov.io/gh/kawa-platform/kawa-gateway)
[![ghcr.io](https://img.shields.io/badge/ghcr.io-kawa--platform%2Fkawa--gateway-blue?logo=docker)](https://github.com/kawa-platform/kawa-gateway/pkgs/container/kawa-gateway)
[![Java 27](https://img.shields.io/badge/Java-27-orange?logo=openjdk)](https://openjdk.org/projects/jdk/27/)
[![license](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

![kawa between Kafka clients and a Kafka cluster](docs/img/kawa-gateway.svg)

## Documentation

- Docs: https://kawa-platform.github.io/kawa-docs/
- Demo: https://github.com/kawa-platform/kawa-demo, runs the whole stack with Docker Compose or Kubernetes.

## Development

Prerequisites: Java 27 and Docker. The repo pins the JDK in `.sdkmanrc`, so use `sdk env` with SDKMAN (enable `sdkman_auto_env` to load it on entering the repo). Docker is needed for the Compose stack and the integration tests.

**Build** (gateway jar, no Docker):

```shell
make build
```

**Run**:

```shell
make help
make up      # Kafka and the gateway in Docker Compose (always rebuilds)
make debug   # gateway on the host with a debug agent on :5005, Kafka in Docker
make down    # stop the stack
```

The SASL and SASL_SSL variants are `make up-sasl` and `make up-sasl-ssl`. `make help` lists every target.

**Test**:

```shell
./mvnw test     # unit tests
./mvnw verify   # adds the integration tests (Testcontainers, needs Docker) and the coverage report
```

## License

kawa is licensed under the GNU Affero General Public License v3.0 only (AGPL-3.0-only), see [LICENSE](LICENSE).
