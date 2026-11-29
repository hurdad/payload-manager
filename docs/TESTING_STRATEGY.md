# Testing

This describes the test suites that exist, how they are labelled, how to run
them, and which CI job runs which. For writing a new test, the short version is
at the end.

## Suites

| Suite | Where | What it covers | Needs |
|---|---|---|---|
| C++ unit | `tests/unit/` | Services, the payload manager core, tiering and spill, storage stores, the repositories, auth and TLS, config loading, observability, the gRPC servers in-process, and the C++ client (`tests/unit/client/`) against an in-process server | Nothing; RAM and ring tests need `/dev/shm` (CI uses `--shm-size=1g`) |
| Repository parity | `tests/integration/repository_parity_test.cpp` | One set of repository behaviours run against both the memory and Postgres backends | `PAYLOAD_TEST_POSTGRES_URI` for the Postgres half |
| API integration | `tests/integration/api_integration_test.cpp` | The public gRPC API against a running server, plaintext and TLS | A live server at `PAYLOAD_MANAGER_ENDPOINT` |
| Object tier | `tests/integration/object_*_test.cpp` | Spill to and import from S3-compatible storage, including compression | A server plus SeaweedFS (`S3_ENDPOINT`, `S3_BUCKET`) |
| Fuzz | `tests/fuzz/` | Config, label, page-token and request parsers. Each target is also built as a corpus replay test | clang with libFuzzer to fuzz; the replay runs anywhere |
| CLI smoke | `tests/cli/cli_smoke_test.sh` | `payloadctl` against a server the script starts | A built `payload-manager` and `payloadctl` |
| Python client | `tests/unit/python/` | `payload_manager_client.py`, including the ring helpers. The gRPC stubs are mocked; real shared-memory segments stand in for the server's | `pip install ./client/python`, `pytest` |
| Gateway | `gateway/*_test.go` | Middleware, download handling, telemetry, and Go fuzz targets | Go (see `gateway/README.md`) |
| UI end-to-end | `ui/tests/` | The web UI through the gateway against a real server | `docker/docker-compose.e2e.yml` |
| GPU | `tests/unit/cuda_integration_test.cpp` and other `gpu`-labelled tests | The GPU tier and CUDA IPC | An NVIDIA device; skipped without one |
| Benchmarks | `tests/benchmarks/` | Allocate/commit, concurrent reads, snapshot cache, spill | Built, never registered with ctest |

## Labels

Every ctest test carries a suite label plus subject labels:

- **`unit`**: everything that runs with no external service, including the
  fuzz corpus replays and the CLI smoke test.
- **`integration`**: the suites in `tests/integration/`. `live` marks the ones
  that need a running server, `s3` those that need object storage, and
  `parity` the repository parity suite.
- **Subject labels** such as `stream`, `ring`, `tiering`, `spill`, `lease`,
  `db`, `tls`, `client`, `concurrency`, `gpu`. A change to one area can run
  just its tests: `ctest -L stream`.

Name tests after what they check, never after the change or audit that added
them.

## Running locally

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build -L unit --output-on-failure

# Parity against Postgres as well as memory
PAYLOAD_TEST_POSTGRES_URI=postgresql://payload:payload@localhost:5432/payload_manager \
  ctest --test-dir build -L parity --output-on-failure

# One area
ctest --test-dir build -L ring --output-on-failure

# Python client
pip install -e client/python && python -m pytest tests/unit/python -v
```

The live suites are easiest through compose, which builds the server and the
test image together and exits with the suite's result:

```bash
docker compose -f docker/docker-compose.postgres.yml \
               -f docker/docker-compose.test.yml \
               up --build --exit-code-from integration-test
```

`docker/README.md` lists the TLS and SeaweedFS variants.

## CI

`.github/workflows/ci.yml` runs on every push and pull request. All the jobs
before `images` gate publishing.

| Job | Runs |
|---|---|
| `format` | clang-format check over the C++ sources |
| `tidy` | clang-tidy over the sources, with generated headers present |
| `generated` | Regenerates the Go stubs and fails if the committed ones differ; builds, vets and tests the gateway, and fuzzes its targets for 20 s each |
| `build-test` | Debug build with coverage, every non-integration ctest test, then `-L parity` against a Postgres service; uploads coverage |
| `sanitizers` | Two builds: ASan + UBSan over every test, and TSan with a few client and OTLP suites excluded (gRPC and the OTLP exporter are not TSan-instrumented); suppressions in `tests/ci/tsan.supp` |
| `fuzz` | Each libFuzzer target for 60 s from its corpus |
| `python` | The Python client tests |
| `python-lint` | ruff and mypy over the client and examples |
| `ui` | `npm run check`, `npm audit`, `npm run build` |
| `integration-api` | The API suite against the Postgres compose stack |
| `integration-api-tls` | The same suite through the TLS and auth overlays |
| `integration-object` | The object-tier suites against SeaweedFS |
| `e2e` | The Playwright suite against the full compose stack |
| `images` / `manifest` | Builds, scans and publishes the images (see `docker/README.md`) |

Two other workflows:

- **`gpu.yml`** runs the `gpu`-labelled tests on the self-hosted GPU runner. It
  does not gate publishing, because that runner's availability says nothing
  about the change; check it before trusting a `-cuda` image.
- **`codeql.yml`** runs CodeQL over C++, Go, Python, JavaScript and the
  workflows on every push and pull request, and weekly.

The native arm64 run of the unit suite is the `ctest` inside the arm64
`docker/Dockerfile` build in `images`.

## Adding a test

- A C++ unit test is one file in `tests/unit/`, registered in
  `tests/unit/CMakeLists.txt` with `payload_manager_add_unit_test(target
  source "subject;labels")`. It links `payload_manager::internal` and GTest.
- Prefer a real server over mocks for anything that crosses gRPC. The client
  tests use an in-process channel (`grpc::Server::InProcessChannel`); the
  subscribe tests start `payload::runtime::Server` on a Unix socket. Shared
  setup is in `tests/unit/support/payload_manager_fixtures.hpp`.
- Repository behaviour belongs in the parity suite, so both backends are held
  to it.
- A test that needs hardware or a service the CI job lacks must skip, not
  fail, when it is absent (`GTEST_SKIP()`), and carry the label that selects it
  where it does run.
