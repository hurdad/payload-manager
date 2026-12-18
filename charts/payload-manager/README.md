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

**The memory limit.** From server 0.4.0, RAM payloads and ring slots take their memory when they are made, and it counts as the server's. `resources.limits.memory` must cover `storage.ram.capacity_bytes`, the rings, and what the server needs itself, or the pod is killed when the tier fills.

## One server

There is no replica count. The server owns its RAM and disk tiers, so the Deployment has one pod and replaces it by stopping the old one first. The server makes and updates the catalog's tables itself when it starts.

## Shared memory

The RAM tier is POSIX shared memory, which clients on the same machine map instead of copying. By default the server has a `/dev/shm` of its own (`shm.sizeLimit`), shared only with the gateway; other pods then get RAM payloads over gRPC. With `shm.hostIPC: true` it uses the host's, and so does every client pod that sets `hostIPC` and runs on the same node.

## The server's port

`containerPort` (50051) is the port the server listens on in its container, and it must be the port of `config.server.bind_address`: the probes, the Service's target and the gateway's connection all use it. Change the two together. The chart refuses to render a config, given as a map, whose `bind_address` has another port; a config given as one text it cannot check. `service.port` is the port clients use, and may differ.

## Gateway and UI

`gateway.enabled: true` adds the gateway as a second container, at port 8080 of the same Service, and `gateway.ingress.host` an Ingress for it. The gateway has no login of its own and passes the caller's `Authorization` header on: with `server.auth` off, whoever reaches it can read and delete every payload. See [SECURITY.md](../../SECURITY.md).

Downloads read a payload's bytes where the server keeps them, so the gateway mounts the same data volume at the same path, and the same `/dev/shm`. The chart does both. `gateway.diskRoot` is seldom of use: the server names each disk payload's file by its absolute path, and the value is only where a relative one, as servers up to v0.3.0 gave, is looked for.

### TLS

When the server has TLS on (`config.server.tls`), the gateway has to verify its certificate, and may serve HTTPS itself. Both need files in the gateway's container: name the volume once in `extraVolumes` and mount it in the server with `extraVolumeMounts` and in the gateway with `gateway.extraVolumeMounts`. Set `gateway.scheme: https` when the gateway serves TLS, so that its probes use HTTPS; with plain HTTP probes it never becomes ready.

```yaml
config:
  server:
    tls: {cert_file: /etc/pm-tls/tls.crt, key_file: /etc/pm-tls/tls.key}
extraVolumes:
  - {name: tls, secret: {secretName: payload-manager-tls}}   # tls.crt, tls.key, ca.crt
extraVolumeMounts:
  - {name: tls, mountPath: /etc/pm-tls, readOnly: true}
gateway:
  enabled: true
  scheme: https
  env:
    - {name: GRPC_CA, value: /etc/pm-tls/ca.crt}
    - {name: GRPC_SERVER_NAME, value: payload-manager.example}   # a name in the server's certificate
    - {name: TLS_CERT, value: /etc/pm-tls/tls.crt}
    - {name: TLS_KEY, value: /etc/pm-tls/tls.key}
  extraVolumeMounts:
    - {name: tls, mountPath: /etc/pm-tls, readOnly: true}
```

The gateway reaches the server at `localhost`, which a certificate seldom names: `GRPC_SERVER_NAME` is the name to verify instead. An Ingress in front of a gateway that serves HTTPS needs its controller told that the backend is HTTPS, by an annotation in `gateway.ingress.annotations`.

## GPU

Set `image.repository` to `ghcr.io/hurdad/payload-manager-cuda`, `runtimeClassName` to the cluster's NVIDIA class, and `nvidia.com/gpu: 1` in `resources.limits`. The CUDA image is amd64 only.

## Values

| Value | Default | |
|---|---|---|
| `image.repository`, `image.tag` | `ghcr.io/hurdad/payload-manager`, the chart's appVersion | amd64 and arm64 |
| `config` | memory catalog, 256 MiB RAM, 8 GiB disk | The runtime config, as a map or one text |
| `containerPort` | `50051` | The server's port in its container; the port of the config's `server.bind_address` |
| `env`, `envFrom` | none | The server's environment: secrets, `OTEL_*` |
| `persistence.enabled`, `.size`, `.storageClass`, `.existingClaim` | off, `10Gi` | The disk tier's volume |
| `shm.hostIPC`, `shm.sizeLimit` | `false`, `512Mi` | Whose `/dev/shm` |
| `service.type`, `service.port` | `ClusterIP`, `50051` | gRPC |
| `gateway.enabled`, `gateway.port` | off, `8080` | HTTP and the UI |
| `gateway.scheme` | `http` | `https` when the gateway serves TLS; the scheme of its probes |
| `gateway.env` | none | The gateway's environment: `GRPC_CA`, `TLS_CERT`, `CORS_ORIGINS`, `OTEL_*` |
| `gateway.extraVolumeMounts` | none | Volumes of `extraVolumes`, mounted in the gateway |
| `gateway.diskRoot` | `/var/lib/payload-manager/payloads` | Where a relative disk path is looked for; servers after v0.3.0 give absolute ones |
| `gateway.ingress.host`, `.className`, `.annotations`, `.tlsSecretName` | none | |
| `resources`, `gateway.resources` | small | |
| `runtimeClassName`, `nodeSelector`, `tolerations`, `affinity`, `priorityClassName` | none | |
| `podSecurityContext`, `securityContext` | user 999, read-only root, no capabilities | |
| `extraVolumes`, `extraVolumeMounts` | none | TLS certificates and the like; the mounts are the server's |

## Test and release

`tests/with-k3s.sh` installs the chart on a throwaway k3s in Docker, with the memory catalog and then with PostgreSQL, a volume, the server on another port and the gateway serving HTTPS from a mounted Secret, and runs payloadctl against each. CI runs it for every change under `charts/`.

The chart has its own version. To release one: set `version` in `Chart.yaml`, and push the tag `chart-v<version>`. The workflow `chart.yml` tests it and pushes it to `oci://ghcr.io/hurdad/charts/payload-manager`. `appVersion` is the image tag the chart uses unless told otherwise.
