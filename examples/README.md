# Examples

Small, self-contained programs that use the payload-manager client libraries against a running server. There's one per feature, in C++ (`cpp/`) and Python (`python/`). Every example checks its own results, so each one doubles as a smoke test. `run_examples.sh` and `run_python_examples.sh` run them all and exit non-zero if any fails.

## What each example shows

| Example | C++ | Python | What it does |
|---------|:---:|:------:|--------------|
| `stats` | ✓ | ✓ | Per-tier capacity and usage from the admin service |
| `round_trip` | ✓ | ✓ | Allocate, write, commit, read back and verify, delete. The shortest complete lifecycle |
| `allocate` | ✓ | | Allocate and commit a payload of a given size, and print its UUID for `read` and `spill` |
| `read` | ✓ | | Lease an existing payload by UUID and read its bytes |
| `spill` | ✓ | ✓ | Spill a RAM payload to disk, promote it back and verify the bytes survived |
| `list` | ✓ | ✓ | List payloads, optionally filtered by tier |
| `metadata` | ✓ | ✓ | Attach, update and read payload metadata and metadata events |
| `catalog_admin` | ✓ | ✓ | Lineage, pin/unpin, prefetch and the other catalog operations |
| `stream` | ✓ | ✓ | Create a stream, append entries, read them, and commit consumer-group offsets |
| `ring` | ✓ | ✓ | The `TIER_RAM_RING` slot cycle: produce into a slot, consume it, and watch a stale generation get refused |
| `gpu` | ✓ | ✓ | Allocate on the GPU tier and write and verify through CUDA IPC. Needs a GPU, a CUDA build and, for Python, `pyarrow.cuda` |
| `tier_spill_stress` | ✓ | | Fill the GPU and RAM tiers past capacity and watch pressure spill cascade downwards. A load test, not part of the run scripts |

`cpp/example_util.hpp` holds the helpers the C++ examples share. `cpp/otel_tracer.{hpp,cpp}` and `cpp/traced_channel.hpp` add OpenTelemetry tracing when the build has it, and compile to no-ops otherwise.

## Arguments

Every example takes the server address first, defaulting to `localhost:50051`. `read` and `spill` take a payload UUID first and the address second. The C++ examples also take an OTLP endpoint as the last argument (default `localhost:4317`); pass `""` to turn tracing off.

```
stats_example          [endpoint] [otlp]
list_example           [endpoint] [ram|disk|gpu|all] [otlp]
allocate_example       [endpoint] [size_bytes] [otlp]     # prints the UUID
read_example           <uuid> [endpoint] [otlp]
spill_example          <uuid> [endpoint] [otlp]
ring_example           [endpoint] [ring_id] [otlp]        # ring_id defaults to "example"
tier_spill_stress      [endpoint] [payload_mb] [gpu_payloads] [ram_payloads] [poll_ms] [otlp]
```

The Python examples follow the same order, without the OTLP argument.

The `ring` example needs a ring declared in the server's config, because rings are static and can't be created over the API. Every `config/runtime-docker-*.yaml` and `config/runtime-with-gpu.yaml` declares the `example` ring:

```yaml
storage:
  ring:
    rings:
      - ring_id: "example"
        n_slots: 4
        slot_size_bytes: 65536
```

## Running them

### In Docker (easiest)

Each examples compose file is an overlay on a base stack. The run exits with the examples' status:

```bash
# C++ examples against payload-manager + Postgres
docker compose -f docker/docker-compose.postgres.yml \
               -f docker/docker-compose.examples.yml \
               up --build --exit-code-from cpp-examples

# Python examples
docker compose -f docker/docker-compose.postgres.yml \
               -f docker/docker-compose.examples.python.yml \
               up --build --exit-code-from python-examples

# With traces sent to an OTel collector
docker compose -f docker/docker-compose.postgres.yml \
               -f docker/docker-compose.otel.yml \
               -f docker/docker-compose.examples.yml \
               up --build --exit-code-from cpp-examples

# GPU: the CUDA service plus the CUDA examples image, which adds gpu_example
docker compose -f docker/docker-compose.gpu.postgres.yml \
               -f docker/docker-compose.examples.cuda.yml \
               up --build --exit-code-from cpp-examples
```

To run them against a TLS and token-authenticated server, add `docker/docker-compose.tls.yml` and then `docker/docker-compose.tls.examples.yml` (or `docker-compose.tls.examples.python.yml`) after the examples overlay. First generate the certificates with `scripts/gen-dev-certs.sh`.

### Locally

C++ examples are built with the client (`PAYLOAD_MANAGER_BUILD_EXAMPLES`, on by default) and land in the build tree as `payload_manager_example_<name>`:

```bash
cmake -S . -B build -G Ninja && cmake --build build
build/examples/cpp/payload_manager_example_round_trip localhost:50051 ""
```

`gpu_example` is built only with `-DPAYLOAD_MANAGER_CLIENT_ENABLE_CUDA=ON` and a CUDA toolkit.

The Python examples import the client straight from `client/python`, so they need only its dependencies installed (`pip install -e client/python`):

```bash
python3 examples/python/round_trip_example.py localhost:50051
python3 examples/python/list_example.py localhost:50051 ram
```

### The run scripts

`run_examples.sh` and `run_python_examples.sh` are written for the example images, with binaries under `/app`. They read the address from `PAYLOAD_MANAGER_ENDPOINT` (default `localhost:50051`). They run every standalone example, then allocate a payload and feed its UUID to `read` and `spill`. `gpu` runs only if it was built.

## Connecting to a secured server

The clients read the connection settings from the environment, so every example works unchanged against a TLS or authenticated deployment:

| Variable | Meaning |
|----------|---------|
| `PAYLOAD_MANAGER_TLS_CA` | PEM CA bundle. Set this to connect over TLS |
| `PAYLOAD_MANAGER_TOKEN_FILE` | File holding the bearer token to send |

See [SECURITY.md](../SECURITY.md) for the server side.
