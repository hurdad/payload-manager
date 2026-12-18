# C++ client (`client/cpp`)

This folder contains the C++ `payload::manager::client::PayloadClient` implementation.
It wraps the service gRPC stubs and provides convenience methods for working with
Arrow buffers backed by payload-manager storage tiers.

## Build

The client library is built by CMake as `payload_manager::client`.

```bash
cmake -S . -B build
cmake --build build -j
```

Optional flags:

- `-DPAYLOAD_MANAGER_CLIENT_ENABLE_CUDA=ON` enables GPU-tier payloads. It needs
  Arrow built with CUDA (`libarrow-cuda-dev`) and the CUDA toolkit, and implies
  the next flag.
- `-DPAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA=ON` enables GPU registration of
  ring slots (`register_for_gpu`, below) and nothing else. It needs only the
  CUDA toolkit (`cudart`), not Arrow CUDA: this is the one to set on a Jetson,
  where there is no Arrow CUDA package and the GPU tier does not work.
- `-DPAYLOAD_MANAGER_CLIENT_ENABLE_OTEL=ON` enables W3C trace-context propagation.

## Basic usage

```cpp
#include <cstring>

#include "client/cpp/channel.h"
#include "client/cpp/client.h"

using payload::manager::client::PayloadClient;

auto channel = payload::client::MakeChannel("localhost:50051");
PayloadClient client(channel);

// 1) Allocate writable memory
ARROW_ASSIGN_OR_RAISE(auto writable, client.AllocateWritableBuffer(1024));
std::memset(writable.buffer->mutable_data(), 0x2A, writable.buffer->size());

// 2) Commit so readers can resolve/acquire it
ARROW_RETURN_NOT_OK(client.CommitPayload(writable.descriptor.payload_id()));

// 3) Acquire readable view
ARROW_ASSIGN_OR_RAISE(auto readable, client.AcquireReadableBuffer(writable.descriptor.payload_id()));
// ... consume readable.buffer ...

// 4) Release read lease
ARROW_RETURN_NOT_OK(client.Release(readable.lease_id));
```

### Disk payloads

For `TIER_DISK_HOT` and `TIER_DISK_COLD` the client opens the service's own
file, by the absolute path in the descriptor. A client in another container
needs the disk tier's root mounted at the same path, and permission to the
files (`storage.data_mode`, `storage.data_group`). Without that the call fails;
promote the payload to RAM to read it through shared memory instead.

## Use from an external CMake project (`add_subdirectory`)

If your app vendors this repository (or just the `client/cpp` tree with required
project targets), you can consume the client target directly with
`add_subdirectory`.

```cmake
cmake_minimum_required(VERSION 3.20)
project(my_app LANGUAGES CXX)

# Path where payload-manager is checked out in your source tree.
add_subdirectory(third_party/payload-manager)

add_executable(my_app src/main.cpp)
target_link_libraries(my_app PRIVATE payload_manager::client)
```

If you need optional features, set them **before** `add_subdirectory`:

```cmake
set(PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA ON CACHE BOOL "" FORCE)
set(PAYLOAD_MANAGER_CLIENT_ENABLE_OTEL ON CACHE BOOL "" FORCE)
add_subdirectory(third_party/payload-manager)
```

## Ring tier (`ring.h`)

`ring.h` adds the producer / consumer helpers for `TIER_RAM_RING`, layered on
`PayloadClient`'s ring RPCs. Unlike the UUID-addressed tiers above, ring slots
are pre-allocated by PM and addressed by position, so both sides work through
handles that own a **server-side reservation**. An uncommitted slot or an
unreleased lease keeps its slot out of rotation until PM reclaims it, which it
does only once the ring is otherwise exhausted, and only after
`slot_write_timeout_ms` (default 30 s) or `lease_ttl_ms` (default 60 s). That
is a crash safety net, not something to rely on. Both handles are move-only and
release on destruction; do not bypass them.

Both helpers follow a server restart on their own. The server recreates each
slot segment, and the next `Acquire` / `Lease` notices that the segment it had
mapped was unlinked and maps the ring again. A `Lease` or `Slot` already held
across the restart stays valid to read or drop, and a `RingSlotRef` from before
the restart is refused as stale.

Producer:

```cpp
#include "client/cpp/ring.h"

using payload::manager::client::RingProducer;

// One per process, like RingConsumer: it maps each ring's slots once and
// reuses them, rather than mapping and unmapping on every capture.
RingProducer producer(&client, RingProducer::Options{.log_prefix = "radio"});

auto slot = producer.Acquire("radio_iq");
if (!slot.valid()) return;              // ring full — apply your drop policy
slot.Append(samples.data(), samples.size());
slot.Commit(event.mutable_ring_slot());
// Leaving the scope before the commit is safe: the slot is committed empty
// so PM can recycle it.
```

A full ring (`RESOURCE_EXHAUSTED`) is the documented steady state under
`RING_EXHAUSTION_POLICY_DROP_NEW`, not an error. It surfaces as
`arrow::Status::CapacityError` on the raw `AcquireRingSlot` call, and as
`!slot.valid()` through the helper — count it, don't log it per capture.

Consumer:

```cpp
using payload::manager::client::RingConsumer;

RingConsumer consumer(&client, {.register_for_gpu = false, .log_prefix = "spectral ring"});

// Per capture, from the RingSlotRef carried on the upstream event:
auto lease = consumer.LeaseAndOpen(ref.ring_id(), ref.slot_idx(),
                                   ref.generation(), ref.size_bytes());
if (!lease) return;                     // stale generation — skip this capture
DoWork(lease->host_va, lease->size_bytes);
// Releases at scope exit; lease->Release() releases early.
```

Rings are mapped lazily on first sight of a `ring_id` and cached for the
consumer's lifetime, so the per-capture path is one `LeaseRingSlot` RPC and a
pointer lookup. A refused lease means the producer already recycled the slot
(`arrow::Status::Invalid`) — expected when the consumer falls behind, and again
not an error. Every `Lease` must be destroyed before the `RingConsumer` that
issued it.

Setting `register_for_gpu` on a build with `-DPAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA=ON`
(or `-DPAYLOAD_MANAGER_CLIENT_ENABLE_CUDA=ON`, which implies it and also needs Arrow CUDA)
additionally `cudaHostRegister`s each slot once at map time and populates
`lease->dev_va` for zero-copy device reads. On a non-CUDA build the option is
inert and slots stay mapped read-only.

## More examples

See complete end-to-end examples in `examples/cpp/`:

| Example | Shows |
|---|---|
| `round_trip_example.cpp` | Allocate, write, commit, lease, read, release |
| `allocate_example.cpp`, `read_example.cpp` | The two halves of that as separate programs |
| `list_example.cpp` | Listing payloads, optionally by tier |
| `metadata_example.cpp` | Metadata and metadata events |
| `catalog_admin_example.cpp` | Lineage, promote, spill, delete |
| `spill_example.cpp` | Spill a RAM payload to disk, promote it back, verify the bytes |
| `stats_example.cpp` | Admin `Stats` |
| `stream_example.cpp` | Streams: append, read, subscribe, consumer offsets |
| `ring_example.cpp` | `RingProducer` / `RingConsumer` against the `example` ring |
| `gpu_example.cpp` | GPU-tier allocation (CUDA builds) |
| `tier_spill_stress.cpp` | Fills GPU, then RAM, to watch automatic eviction cascade down the tiers |

## Connecting to a TLS or authenticated deployment

`payload::client::MakeChannel` (`client/cpp/channel.h`) reads its settings from
the environment, so the same code connects to a plaintext or a secured
deployment without changing:

| Variable | Meaning |
| --- | --- |
| `PAYLOAD_MANAGER_TLS_CA` | PEM CA bundle. Its presence is what enables TLS. |
| `PAYLOAD_MANAGER_TOKEN` | Bearer token, sent on every RPC. |
| `PAYLOAD_MANAGER_TOKEN_FILE` | A file holding the token, instead of the above. Preferred: a token in an environment variable is visible in `/proc` and in `docker inspect`. |
| `PAYLOAD_MANAGER_TLS_CERT` / `_KEY` | Client certificate, for a server configured with `client_ca_file`. |
| `PAYLOAD_MANAGER_TLS_SERVER_NAME` | Name to verify against, when the address dialled is not one the certificate carries — a pod IP, or a Unix socket, which has no hostname at all. |

Pass a `ChannelOptions` explicitly to override any of them. Two combinations
are refused rather than connected: a token without TLS, and a client
certificate without a CA.

`PayloadClient`, `RingProducer` and `RingConsumer` take a channel and are
credential-agnostic, so none of this changes how they are constructed.
