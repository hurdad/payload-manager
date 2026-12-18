# payload-manager Helm chart

Runs one payload-manager server on Kubernetes, with its HTTP gateway and web UI beside it if wanted.

```bash
helm install pm oci://ghcr.io/hurdad/charts/payload-manager --version 0.1.0
```

As it comes, the catalog is in memory and the disk tier is an `emptyDir`: enough to try it, and nothing survives a restart. A real deployment sets three things.

**The config.** `config` holds the server's runtime config, as [`config/README.md`](../../config/README.md) describes it. Your values need only name what differs from the chart's: Helm merges the rest in, and `memory: null` takes the memory catalog out. It may also be one text, to give a file from [`config/`](../../config) as it is.

**The secrets.** They do not go in the config. Leave the password out of the database URI and give it in `PGPASSWORD`; the object tier's S3 keys come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` when its `credentials_kind` is `S3_CREDENTIALS_KIND_DEFAULT`. Both from Secrets, through `env`:

```yaml
config:
  database:
    memory: null
    postgres:
      connection_uri: "postgresql://payload@postgres:5432/payload_manager"
      max_connections: 32
  storage:
    disk_hot: {capacity_bytes: 53687091200}
    object:
      root_path: "s3://payloads"
      filesystem: FILE_SYSTEM_S3
      filesystem_options:
        s3: {endpoint_override: "seaweedfs-s3:8333", scheme: "http", credentials_kind: S3_CREDENTIALS_KIND_DEFAULT}
env:
  - {name: PGPASSWORD, valueFrom: {secretKeyRef: {name: payload-db, key: password}}}
  - {name: AWS_ACCESS_KEY_ID, valueFrom: {secretKeyRef: {name: payload-s3, key: access-key}}}
  - {name: AWS_SECRET_ACCESS_KEY, valueFrom: {secretKeyRef: {name: payload-s3, key: secret-key}}}
persistence: {enabled: true, size: 60Gi}
```

**The volume.** `persistence.enabled` puts the disk tier on a PersistentVolumeClaim. Keep `storage.disk_hot.capacity_bytes` under its size, and `storage.ram.capacity_bytes` under `shm.sizeLimit`.

## One server

There is no replica count. The server owns its RAM and disk tiers, so the Deployment has one pod and replaces it by stopping the old one first. The server makes and updates the catalog's tables itself when it starts.

## Shared memory

The RAM tier is POSIX shared memory, which clients on the same machine map instead of copying. By default the server has a `/dev/shm` of its own (`shm.sizeLimit`), shared only with the gateway; other pods then get RAM payloads over gRPC. With `shm.hostIPC: true` it uses the host's, and so does every client pod that sets `hostIPC` and runs on the same node.

## Gateway and UI

`gateway.enabled: true` adds the gateway as a second container, at port 8080 of the same Service, and `gateway.ingress.host` an Ingress for it. The gateway has no login of its own and passes the caller's `Authorization` header on: with `server.auth` off, whoever reaches it can read and delete every payload. See [SECURITY.md](../../SECURITY.md).

## GPU

Set `image.repository` to `ghcr.io/hurdad/payload-manager-cuda`, `runtimeClassName` to the cluster's NVIDIA class, and `nvidia.com/gpu: 1` in `resources.limits`. The CUDA image is amd64 only.

## Values

| Value | Default | |
|---|---|---|
| `image.repository`, `image.tag` | `ghcr.io/hurdad/payload-manager`, the chart's appVersion | amd64 and arm64 |
| `config` | memory catalog, 256 MiB RAM, 8 GiB disk | The runtime config, as a map or one text |
| `env`, `envFrom` | none | The server's environment: secrets, `OTEL_*` |
| `persistence.enabled`, `.size`, `.storageClass`, `.existingClaim` | off, `10Gi` | The disk tier's volume |
| `shm.hostIPC`, `shm.sizeLimit` | `false`, `512Mi` | Whose `/dev/shm` |
| `service.type`, `service.port` | `ClusterIP`, `50051` | gRPC |
| `gateway.enabled`, `gateway.port` | off, `8080` | HTTP and the UI |
| `gateway.diskRoot` | `/var/lib/payload-manager/payloads` | The config's `storage.disk_hot.root_path` |
| `gateway.ingress.host`, `.className`, `.annotations`, `.tlsSecretName` | none | |
| `resources`, `gateway.resources` | small | |
| `runtimeClassName`, `nodeSelector`, `tolerations`, `affinity`, `priorityClassName` | none | |
| `podSecurityContext`, `securityContext` | user 999, read-only root, no capabilities | |
| `extraVolumes`, `extraVolumeMounts` | none | TLS certificates and the like |

## Test and release

`tests/with-k3s.sh` installs the chart on a throwaway k3s in Docker, with the memory catalog and then with PostgreSQL, a volume and the gateway, and runs payloadctl against each. CI runs it for every change under `charts/`.

The chart has its own version. To release one: set `version` in `Chart.yaml`, and push the tag `chart-v<version>`. The workflow `chart.yml` tests it and pushes it to `oci://ghcr.io/hurdad/charts/payload-manager`. `appVersion` is the image tag the chart uses unless told otherwise.
