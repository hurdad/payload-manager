# Python client (`client/python`)

This folder contains the Python `PayloadClient` and generated protobuf/gRPC stubs.
The client mirrors the C++ API surface and provides convenience helpers for mapping
payload descriptors to Arrow buffers.

## Install

From the repository root:

```bash
pip install -e client/python
```

Optional extras:

- `pip install -e 'client/python[otel]'` to enable OpenTelemetry trace-context propagation.
- `pip install -e 'client/python[cuda]'` for GPU-tier payloads. It adds nothing
  the base install lacks; it records that the environment is CUDA-capable, and
  GPU reads need a pyarrow built with CUDA.

## Basic usage

```python
from payload_manager_client import PayloadClient, make_channel

channel = make_channel("localhost:50051")
client = PayloadClient(channel)

# 1) Allocate writable buffer
writable = client.AllocateWritableBuffer(size_bytes=1024)
view = memoryview(writable.buffer)
view[:4] = b"PMGR"

# 2) Commit payload
client.CommitPayload(writable.descriptor.payload_id)

# 3) Acquire readable buffer
readable = client.AcquireReadableBuffer(writable.descriptor.payload_id)
print(bytes(memoryview(readable.buffer)[:4]))

# 4) Release lease
client.Release(readable.lease_id)

# 5) Close mappings when done
readable.mmap_obj.close()
writable.mmap_obj.close()
```

### Disk payloads

For `TIER_DISK_HOT` and `TIER_DISK_COLD` the client opens the service's own
file, by the absolute path in the descriptor. A client in another container
needs the disk tier's root mounted at the same path, and permission to the
files (`storage.data_mode`, `storage.data_group`). Without that the call fails;
promote the payload to RAM to read it through shared memory instead.

## Running examples

Examples are in `examples/python/`:

- `round_trip_example.py`: allocate, write, commit, lease, read, release
- `list_example.py`: listing payloads, optionally by tier
- `metadata_example.py`: metadata and metadata events
- `catalog_admin_example.py`: lineage, promote, spill, delete
- `spill_example.py`: spill a RAM payload to disk, promote it back, verify
- `stats_example.py`: admin `Stats`
- `stream_example.py`: streams, subscribe and consumer offsets
- `ring_example.py`: ring producer and consumer
- `gpu_example.py`: GPU-tier payloads (CUDA environments)

The ring helpers follow a server restart the same way the C++ ones do: the next
acquire or lease notices the old segment was unlinked and maps the ring again.

`RingProducer.acquire()` returns `None` when the ring is full
(`RESOURCE_EXHAUSTED`) and `RingConsumer.lease()` returns `None` for a stale
generation (`FAILED_PRECONDITION`): both are expected at capture rate. Every
other failed call raises its `grpc.RpcError` (an unreachable service, a refused
credential, a ring that is not configured), so a broken channel does not look
like a full ring.

### Object-tier payloads

Pass `object_fs` (a `pyarrow.fs.FileSystem`) to `PayloadClient` for an
S3-compatible store behind its own endpoint (MinIO, SeaweedFS) or for
credentials outside the default chain. Uploads, reads and cleanup all go
through it. Without one, the filesystem is resolved from each object's URI
with pyarrow's defaults.

## Connecting to a TLS or authenticated deployment

`make_channel()` reads the same environment variables as the C++ client, so a
deployment configures both languages identically:
`PAYLOAD_MANAGER_TLS_CA` (its presence enables TLS), `PAYLOAD_MANAGER_TOKEN` or
`PAYLOAD_MANAGER_TOKEN_FILE`, `PAYLOAD_MANAGER_TLS_CERT`/`_KEY` for mutual TLS,
and `PAYLOAD_MANAGER_TLS_SERVER_NAME` when the address dialled is not a name
the certificate carries.

```python
from payload_manager_client import PayloadClient, make_channel

client = PayloadClient(make_channel("localhost:50051"))
```

Keyword arguments override any of them. A token without TLS and a client
certificate without a CA are both refused rather than connected.

## Development checks

From the repository root, the same checks CI runs (`ruff.toml` and `mypy.ini` hold the settings):

```bash
pip install ./client/python pytest ruff mypy pip-audit pyarrow-stubs types-protobuf
python -m pytest tests/unit/python
ruff check . && ruff format --check .
mypy client/python/payload_manager_client.py
pip-audit
```

The generated `*_pb2.py` modules ship with `*_pb2.pyi` type stubs, so mypy and IDEs see the real message fields and enum types. Regenerate both together with `scripts/codegen.sh python`.
