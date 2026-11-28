# Dependency Reference

Every third-party version payload-manager builds against, and — more importantly
— where each one is pinned. The numbers below are a snapshot; the file paths are
the contract. When they disagree, the file wins.

Versions current as of 2026-11-27, on **Ubuntu 26.04 LTS (Resolute Raccoon)**,
which is the base for every image and every C++ CI job.

## 1. Where versions are pinned

There is no single manifest. Each ecosystem owns its own file, and a few numbers
are deliberately repeated in more than one place:

| Ecosystem | Source of truth |
|---|---|
| C++ system libraries | `docker/Dockerfile*`, `.github/actions/setup-cpp-deps/action.yml` |
| Arrow | `ARROW_VERSION` build arg, defaulted in each Dockerfile |
| Arrow minimum for CMake | `PAYLOAD_MANAGER_ARROW_MIN_VERSION` in `CMakeLists.txt` |
| Go | `gateway/go.mod` |
| Python client | `client/python/setup.py` |
| Python example images | `docker/Dockerfile.examples.python{,.cuda}` |
| UI | `ui/package.json` |
| Code generation | `scripts/codegen.sh` |
| CI actions | `.github/workflows/ci.yml` |

Every pin here is bumped by hand; Dependabot version updates are switched off
because their PRs crowded out CI. Section 9 lists the couplings to keep in step
when changing one.

## 2. Ubuntu 26.04 system packages

Installed by `docker/Dockerfile` and by `setup-cpp-deps` for the C++ CI jobs.
These are Ubuntu's own builds; they move with Ubuntu security updates, so treat
the versions as "what 26.04 ships today", not as pins. Only the Arrow packages
carry an `=version`; everything else installs unversioned, so a fresh image or
CI run picks up Ubuntu's updates without a change here. The table was refreshed
from `apt-get update` + `apt-cache policy` in a clean `ubuntu:26.04`.

The project stays on 26.04 LTS. 26.10 is out but is an interim release with
nine months of support.

| Package | Version | Used for |
|---|---|---|
| `build-essential` | 12.12ubuntu2.26.04.2 | gcc/g++ toolchain |
| `cmake` | 4.2.3-2ubuntu2 | build system (project requires ≥ 3.20) |
| `ninja-build` | 1.13.2-1 | build driver |
| `pkg-config` | 2.5.1-4 | dependency discovery |
| `git` | 1:2.53.0-1ubuntu1.1 | source control |
| `protobuf-compiler` / `libprotobuf-dev` | 3.21.12-15ubuntu1.1 | C++ protobuf runtime and `protoc` |
| `protobuf-compiler-grpc` / `libgrpc++-dev` / `libgrpc-dev` | 1.51.1-8ubuntu1 | C++ gRPC |
| `libyaml-cpp-dev` | 0.8.0+dfsg-9 | config parsing |
| `libpqxx-dev` | 7.10.0-2build1 | PostgreSQL metadata backend |
| `libpq-dev` | 18.6-0ubuntu0.26.04.1 | libpq, under libpqxx |
| `libspdlog-dev` | 1:1.15.3+ds-1build1 | logging |
| `libjemalloc-dev` | 5.3.0-4 | allocator (`-DPAYLOAD_MANAGER_ENABLE_JEMALLOC=ON`) |
| `opentelemetry-cpp-dev` | 1.23.0-3build1 | metrics and tracing |
| `libcurl4-openssl-dev` | 8.18.0-1ubuntu2.8 | OTLP/HTTP exporter |
| `libgtest-dev` | 1.17.0-1build1 | unit tests |
| `libssl-dev` | 3.5.5-1ubuntu3.7 | TLS |
| `libre2-dev` | 20250805-1build3 | Arrow dependency |
| `libutf8proc-dev` | 2.10.0-2 | Arrow dependency |
| `libxml2-dev` | 2.15.2+dfsg-0.1ubuntu0.3 | Arrow dependency |
| `zlib1g-dev` | 1:1.3.dfsg+really1.3.1-1ubuntu3.2 | compression |
| `liblz4-dev` | 1.10.0-8 | compression |
| `libzstd-dev` | 1.5.7+dfsg-3 | compression |
| `libsnappy-dev` | 1.2.2-2 | compression |
| `libbrotli-dev` | 1.2.0-3ubuntu0.1 | compression |
| `libbz2-dev` | 1.0.8-6ubuntu0.1 | compression |

`opentelemetry-cpp-dev` and the Arrow dependencies live in **universe**, which
the `ubuntu:26.04` base image does not enable; every build enables it by
rewriting `Components:` in `/etc/apt/sources.list.d/ubuntu.sources`.

## 3. Apache Arrow

**26.0.1-1**, pinned as `libarrow-dev=${ARROW_VERSION}-1` and
`libarrow-s3-dev=${ARROW_VERSION}-1` (runtime: `libarrow2600`,
`libarrow-s3-2600`).

The version appears in twelve places: every Dockerfile's `ARG` default, the
`ARROW_VERSION` env of `ci.yml` and `codeql.yml`, and the `setup-cpp-deps`
action's default. `scripts/check-arrow-version.sh` fails CI unless they all
agree, and `scripts/check-arrow-version.sh --set X.Y.Z` bumps them together.
The runtime package names carry the SO version (`2600`), so a major bump also
means renaming those in the Dockerfiles.

Arrow 26 moved the S3 filesystem out of `libarrow` into `libarrow_s3`, its own
package and CMake package (`ArrowS3`). `ArrowOptions.cmake` still reports
`ARROW_S3=ON`, but `libarrow.so.2600` exports no S3 symbols, so without the
extra package the object tier and the client fail to link on
`arrow::fs::EnsureS3Initialized`. `CMakeLists.txt` finds `ArrowS3` and links
it, and refuses to configure against Arrow 26+ without it. On a version bump,
the runtime package names (`libarrow2600`, `libarrow-s3-2600`,
`libarrow-cuda2600`) carry the ABI number and change too.

Not from Ubuntu. Universe carries 23.0.1-9, built with `ARROW_S3=OFF`, which
cannot link the object tier or the client, and has no CUDA build. Every image
and CI job installs the Apache Arrow apt repository instead:

```
https://apache.jfrog.io/artifactory/arrow/ubuntu/apache-arrow-apt-source-latest-resolute.deb
```

`CMakeLists.txt` sets `PAYLOAD_MANAGER_ARROW_MIN_VERSION` to 23.0 and enforces
it after `find_package(Arrow REQUIRED)` rather than through it —
`ArrowConfigVersion.cmake` declares `SameMajorVersion`, so asking for 23.0
*rejects* 25.x instead of treating it as a floor.

The `resolute` in that URL is the Ubuntu 26.04 codename, so it changes with the
base image.

## 4. Go — the gRPC gateway

`gateway/go.mod`. Language version `go 1.26.0` (grpc 1.85 requires it), `toolchain go1.27.4`.

| Module | Version |
|---|---|
| `github.com/grpc-ecosystem/grpc-gateway/v2` | v2.34.0 |
| `google.golang.org/grpc` | v1.85.0 |
| `google.golang.org/protobuf` | v1.36.12 |
| `google.golang.org/genproto/googleapis/api` | v0.0.0-20261123191846-1e707ab9fbc2 |
| `golang.org/x/net` (indirect) | v0.63.0 |
| `golang.org/x/sys` (indirect) | v0.50.0 |
| `golang.org/x/text` (indirect) | v0.44.0 |
| `google.golang.org/genproto/googleapis/rpc` (indirect) | v0.0.0-20261123191846-1e707ab9fbc2 |

CI resolves the compiler through `setup-go`'s `go-version-file: gateway/go.mod`,
so it builds on the `toolchain` line — 1.27.4, which `scripts/codegen.sh` also
uses to build the protoc plugins. The release image builds on
`golang:1.27-trixie`, the same minor, on the Debian release the
`distroless/static-debian13` runtime comes from.

A dependency bump that raises the `go` line above the `toolchain` line makes
`go mod tidy` delete the `toolchain` line, and `scripts/codegen.sh` refuses to
run without it; that is what failed Dependabot PR #130. Put the line back at a
release at or above the new `go` version, then rerun `scripts/codegen.sh go`
and commit the regenerated stubs. CI runs `govulncheck` on the gateway.

## 5. Python client

`client/python/setup.py` holds the real floors. They are dictated by the
committed stubs under `client/python/payload/`, not chosen: the `*_pb2` modules
call `ValidateProtobufRuntimeVersion` against their protoc gencode version, and
the `*_pb2_grpc` modules raise on a grpcio older than the `grpcio-tools` that
produced them.

| Package | Floor |
|---|---|
| `grpcio` | ≥ 1.85.4 |
| `protobuf` | ≥ 7.35.1 |
| `pyarrow` | ≥ 14 |
| `opentelemetry-api` (extra `otel`) | ≥ 1.20 |

The example images install the same floors plus a pinned pyarrow:

- `docker/Dockerfile.examples.python` — `python:3.15-slim`, `pyarrow==26.0.1`,
  `numpy>=1.25`, `googleapis-common-protos>=1.56`. pyarrow comes from the
  published wheel, so this image needs no compiler.
- `docker/Dockerfile.examples.python.cuda` — builds Arrow C++ and pyarrow from
  source with `PYARROW_WITH_CUDA=1`, because no published wheel or deb ships
  `pyarrow.cuda`.

CI's Python jobs run on **3.15**, matching the example image's base. The CUDA
example image uses Ubuntu 26.04's own interpreter (3.14). The client supports
3.10 and up (`python_requires`).

## 6. UI

`ui/package.json`.

| Package | Version |
|---|---|
| `svelte` | ^5.59.2 |
| `vite` | ^8.4.0 |
| `@sveltejs/vite-plugin-svelte` | ^7.3.2 |
| `@playwright/test` | ^1.65.1 |
| `svelte-check` | ^4.7.8 |
| `typescript` | ^6.0.3 |

`npm run check` runs `svelte-check`, which CI makes blocking. TypeScript stays
on 6.x: TypeScript 7 is out, but svelte-check 4.7.8 (the latest) declares
`typescript: ^5 || ^6` and crashes on 7. Move both together once svelte-check
supports 7. The app talks to the gateway through the hand-written
`src/lib/api.js`.

## 7. Container base images

Bumped by hand, like everything else here.

| Image | Base | Used by |
|---|---|---|
| `Dockerfile` | `ubuntu:26.04` | server |
| `Dockerfile.payloadctl` | `ubuntu:26.04` | CLI |
| `Dockerfile.test`, `Dockerfile.test.s3` | `ubuntu:26.04` | test stacks |
| `Dockerfile.examples.cpp` | `ubuntu:26.04` | C++ examples |
| `Dockerfile.cuda`, `Dockerfile.examples.cuda`, `Dockerfile.examples.python.cuda` | `nvidia/cuda:13.5.0-{devel,runtime}-ubuntu26.04` | GPU builds |
| `Dockerfile.examples.python` | `python:3.15-slim` | Python examples |
| `Dockerfile.gateway` | `node:26-alpine` → `golang:1.27-trixie` → `gcr.io/distroless/static-debian13:nonroot` | gateway + UI |
| `Dockerfile.e2e` | `mcr.microsoft.com/playwright:v1.65.1-noble` | Playwright |

`ARROW_VERSION` is an `ARG`, not a `FROM`. Eight
Dockerfiles declare `ARG ARROW_VERSION=26.0.1`; `Dockerfile.examples.python`
spells the same number `PYARROW_VERSION`, since it installs the wheel rather
than building Arrow. All nine must be changed by hand, together.

## 8. GitHub Actions

Every `uses:` is pinned to a full commit SHA, with the tag in a trailing comment.
Bump both together, and check the SHA against the tag (`git ls-remote --tags`).

| Action | Version |
|---|---|
| `actions/checkout` | v7.0.1 |
| `actions/setup-go` | v7.1.0 |
| `actions/setup-node` | v7.1.0 |
| `actions/setup-python` | v7.1.0 |
| `actions/upload-artifact` | v7.0.2 |
| `actions/download-artifact` | v8.0.2 |
| `docker/setup-buildx-action` | v4.4.1 |
| `docker/login-action` | v4.8.0 |
| `docker/metadata-action` | v6.2.0 |
| `docker/build-push-action` | v7.4.0 |
| `codecov/codecov-action` | v7.1.1 |
| `github/codeql-action` (`init`, `analyze`) | v4.39.5 |

Tools CI runs at a pinned version rather than through an action:

| Tool | Version | Where |
|---|---|---|
| `gotestsum` | v1.13.0 | `ci.yml`, `go run` |
| `govulncheck` | v1.10.0 | `ci.yml`, `go run` |
| Trivy | 0.76.2 (by digest) | `ci.yml` image scan |
| Syft | v1.57.2 (by digest) | `ci.yml` SBOM |
| Node | 26 (LTS) | `ci.yml` `node-version` |
| Python lint/test tools | `requirements-dev.txt` | pytest, ruff, mypy, pip-audit, stubs |

## 9. Code generation, and what must move together

`scripts/codegen.sh` regenerates the committed Go and Python stubs and pins
every input, because CI fails when regenerating produces a diff:

| Tool | Pin |
|---|---|
| `buf` | v1.75.0 |
| `protoc-gen-go` | v1.36.12 |
| `protoc-gen-go-grpc` | v1.6.2 |
| `protoc-gen-grpc-gateway` / `protoc-gen-openapiv2` | v2.34.0 |
| `grpcio-tools` | 1.85.4 |

The Go toolchain that *compiles* those plugins is read out of `gateway/go.mod`
rather than taken from the machine, because building the same plugin under a
different Go changes its output.

These couplings are not enforced by any tool. Each has already broken once:

- **`client/python/setup.py` floors ↔ the two Python example Dockerfiles.**
  Three copies of the same two numbers. The Dockerfiles drifted below the
  stubs' gencode guard and every example died on import.
- **`scripts/codegen.sh` pins ↔ `gateway/go.mod`.** Bumping the module does not
  touch the shell variables, so the committed stubs are generated by
  plugin versions that may lag the declared dependencies. Changing a pin means
  regenerating and committing the result in the same change.
- **`Dockerfile.e2e`'s Playwright tag ↔ `@playwright/test`.** The image bundles
  browsers matched to one Playwright version.
- **grpc-gateway's runtime ↔ `gateway/main_test.go`.** Since v2.33 its
  `DefaultHeaderMatcher` no longer forwards `Grpc-Metadata-*` headers, a
  security fix the gateway keeps. The header tests pin which headers do and
  do not reach the server, so read the release notes when bumping it.
- **`ci.yml`'s `python-version` ↔ `Dockerfile.examples.python`'s base.** Testing
  the client on a different interpreter than the image ships is how a
  version-specific failure reaches a published image.
- **`ARROW_VERSION` across the eight Dockerfiles that declare it,
  `PYARROW_VERSION` in `Dockerfile.examples.python`, `setup-cpp-deps`'
  `arrow-version` default, and the codename in the Arrow apt URL.**

## 10. Service images in the compose stacks

| Image | Version | Used by |
|---|---|---|
| `postgres` | 19.0 | catalog in every Postgres stack, CI services |
| `chrislusf/seaweedfs` | 4.55 | object tier (S3) |
| `grafana/alloy` | v1.22.0 | observability stack |
| `prom/prometheus` | v3.16.0 | observability stack |
| `grafana/grafana` | 13.3.2 | observability stack |
| `grafana/tempo` | 3.1.1 | observability stack |

A Postgres major bump needs a new data volume, because one major cannot open
another's files; see `docker/README.md`. The client library is still Ubuntu's
libpq 18, which talks to a 19 server without trouble.
