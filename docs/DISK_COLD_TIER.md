# Cold disk tier (`TIER_DISK_COLD`)

An optional second local durable level, for hosts with two classes of storage:
fast media (NVMe) for warm payloads and slow, cheap media (HDD, a large network
mount) for bulk that has gone cold. With it configured the demotion chain is

```
GPU → RAM → DISK_HOT (nvme) → DISK_COLD (hdd) → OBJECT
```

so payloads age onto local bulk storage before they leave the box. Without it
nothing changes: hot disk demotes straight to object storage.

## Enabling it

Add a `disk_cold` block next to `disk_hot`. It is the same message
(`DiskTierConfig`), with the same fields:

```yaml
storage:
  disk_hot:
    root_path: "/mnt/nvme/payload-manager/payloads"
    capacity_bytes: 536870912000      # 500 GiB
    fsync: true
    eviction_high_water_pct: 80
  disk_cold:
    root_path: "/mnt/hdd/payload-manager/payloads"
    capacity_bytes: 8796093022208     # 8 TiB
    fsync: false
    eviction_high_water_pct: 90
```

| Field | Meaning |
|---|---|
| `root_path` | Directory for payload files. **Empty or absent disables the tier**; there is no default path, so a cold tier never lands somewhere unexpected. |
| `capacity_bytes` | Cap the tier is managed against. |
| `eviction_high_water_pct` | Occupancy, as a percentage of the cap, above which the tiering loop starts demoting the least-recently-used payloads onward. |
| `fsync` | Fsync each file and its directory before the catalog records it. Slow on HDD; usually off for the cold level. |

A complete file is in [`config/runtime-hot-cold-disk.yaml`](../config/runtime-hot-cold-disk.yaml).
`storage.data_mode` / `data_group`, when set, apply to cold files exactly as to
hot ones.

## Behaviour

- **Demotion.** Under hot-disk pressure the LRU evictable payload moves to cold
  disk; under cold-disk pressure, to object storage. A payload whose
  `EvictionPolicy.spill_target` is `TIER_VOID` is deleted instead, from either
  level.
- **Floors.** `EvictionPolicy.min_residency_tier = TIER_DISK_HOT` keeps a
  payload off cold media; it is skipped (reason `policy`) rather than demoted.
  `require_durable` is satisfied by either disk level.
- **Direct placement.** A payload can be allocated on the cold tier
  (`AllocatePayload` with `TIER_DISK_COLD`, `payloadctl allocate <size>
  tier=disk-cold`), and moved there or back with `Spill` / `Promote`.
- **Reads.** A cold payload is read like a hot one: the descriptor carries a
  `DiskLocation`, and both clients open the file directly. Nothing promotes a
  payload back up on access unless the reader asks: a read lease with
  `min_tier = TIER_DISK_HOT` (or higher) and a `BLOCKING` promotion policy moves
  it up before the lease is granted. The gateway's download endpoint asks for
  exactly that, because it can only read files under the hot root, so
  downloading a cold payload copies it back onto hot disk.
- **Removing the tier.** Dropping `disk_cold` from the config while payloads
  live there leaves them in the catalog described as disk payloads; they stay
  readable only if their files are still reachable. Promote or spill them off
  before removing it.

## Where it shows up

| Surface | Name |
|---|---|
| Tier enum | `TIER_DISK_COLD = 7` |
| Metrics `tier` label | `disk_cold` (see [Metrics](./METRICS.md)) |
| Admin `Stats` | `payloads_disk_cold`, `bytes_disk_cold` |
| `payloadctl` | `disk-cold` |
| Web UI | "Cold" tier tab and badge |

## Compatibility

`TIER_DISK_COLD = 7` is an appended enum value and `disk_cold = 6` an appended
config field, so both are wire compatible, and existing catalog rows need no
migration. An older client that receives `tier = 7` keeps the number but has no
name for it. Tier ordering (for `min_residency_tier` and promotion) uses an
explicit speed rank, not the enum value, so the cold tier ranks between hot disk
and object storage as expected.

## Not in scope

- **Several devices within one level.** Each level is one `root_path`. Because
  both levels share `DiskTierConfig`, adding a device list later would apply
  to both.
- **Promote on access.** Hot payloads that cooled stay cold until promoted
  explicitly or read through a lease with a `min_tier`.
