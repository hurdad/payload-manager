#!/usr/bin/env bash
# Installs the chart on a throwaway k3s in Docker, twice: as it comes, with the catalog in memory, and
# with PostgreSQL, a volume and the gateway. Each time payloadctl allocates, commits and resolves a
# payload; the second time the server is also restarted in between, and the gateway is asked for it.
# The second install also moves the server to another port and has the gateway serve HTTPS from a
# mounted Secret, so it only becomes ready if containerPort, gateway.scheme and
# gateway.extraVolumeMounts do what they say.
# Needs Docker, helm and openssl. Images come from ghcr.io, with the tag in PM_TEST_TAG or the chart's
# appVersion.
#   charts/payload-manager/tests/with-k3s.sh
set -euo pipefail
chart=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
tag=${PM_TEST_TAG:-$(sed -n 's/^appVersion: *"\(.*\)"/\1/p' "$chart/Chart.yaml")}
name=pm-k3s-$$
work=$(mktemp -d "$HOME/pm-k3s.XXXXXX")   # not /tmp: helm may be a snap, which has its own
cleanup() {
  docker rm -fv "$name" >/dev/null 2>&1 || true
  rm -rf "${work:?}"
}
trap cleanup EXIT

# What rendering alone can show, before anything is started.
if helm template pm "$chart" --set containerPort=6000 >"$work/render.log" 2>&1; then
  echo "the chart accepted a containerPort that is not the port of config.server.bind_address"; exit 1
fi
grep -q 'containerPort is 6000' "$work/render.log" || { cat "$work/render.log"; exit 1; }
if helm template pm "$chart" --set gateway.enabled=true --set gateway.scheme=ftp >/dev/null 2>&1; then
  echo "the chart accepted gateway.scheme=ftp"; exit 1
fi
if helm template pm "$chart" --set gateway.enabled=true | grep -q 'scheme: HTTPS'; then
  echo "the gateway's probes use HTTPS without gateway.scheme=https"; exit 1
fi
echo "the chart refuses a containerPort or a gateway.scheme that cannot work"

docker run -d --name "$name" --hostname "$name" --privileged --tmpfs /run --tmpfs /var/run -p 127.0.0.1::6443 \
  rancher/k3s:v1.37.3-k3s1 server --disable traefik,metrics-server,servicelb --tls-san 127.0.0.1 >/dev/null
kube() { docker exec -i "$name" kubectl "$@"; }
for i in $(seq 60); do
  if kube get node "$name" >/dev/null 2>&1; then break; fi
  if [ "$i" = 60 ]; then docker logs --tail 30 "$name"; exit 1; fi
  sleep 2
done
kube wait --for=condition=Ready "node/$name" --timeout=120s
port=$(docker port "$name" 6443/tcp | cut -d: -f2)
docker exec "$name" cat /etc/rancher/k3s/k3s.yaml | sed "s/:6443/:$port/" > "$work/kubeconfig"
chmod 600 "$work/kubeconfig"
export KUBECONFIG=$work/kubeconfig

# once <name> <image> <arguments>: runs a pod to its end and prints what it wrote. Not `kubectl run -i`,
# which loses the output of a program that ends before kubectl has attached.
once() {
  local pod=$1-$RANDOM$RANDOM image=$2 phase=
  shift 2
  kube run "$pod" --restart=Never --image="$image" -- "$@" >/dev/null
  for _ in $(seq 150); do
    phase=$(kube get pod "$pod" -o jsonpath='{.status.phase}')
    if [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; then break; fi
    sleep 1
  done
  kube logs "$pod"
  kube delete pod "$pod" --wait=false >/dev/null
  [ "$phase" = Succeeded ]
}
# ctl <release> <payloadctl arguments>: payloadctl against that release's server.
ctl() {
  local release=$1; shift
  once ctl "ghcr.io/hurdad/payload-manager-payloadctl:$tag" "$release-payload-manager:50051" "$@"
}
installed() {   # <release> <helm arguments>
  local release=$1; shift
  if ! helm install "$release" "$chart" --set image.tag="$tag" --set gateway.image.tag="$tag" "$@" --wait --timeout 5m >"$work/helm.log" 2>&1; then
    cat "$work/helm.log"; kube get pods; kube describe pods | tail -30; kube logs "deploy/$release-payload-manager" --all-containers --tail 30 || true
    exit 1
  fi
}
round_trip() {   # <release>: prints the id of a committed payload on disk
  local id
  id=$(ctl "$1" allocate 4096 tier=disk-hot | sed -n 's/^id=//p')
  [ -n "$id" ] || { echo "allocate gave no id" >&2; exit 1; }
  ctl "$1" commit "$id" >/dev/null
  ctl "$1" resolve "$id" >/dev/null
  echo "$id"
}

echo "== as it comes: catalog in memory"
installed plain
id=$(round_trip plain)
echo "payload $id allocated, committed and resolved"
helm uninstall plain --wait >/dev/null

echo "== with PostgreSQL, a volume and the gateway"
kube create secret generic payload-db --from-literal=password=test-password >/dev/null
kube apply -f - >/dev/null <<'YAML'
apiVersion: v1
kind: Service
metadata: {name: postgres}
spec:
  selector: {app: postgres}
  ports: [{port: 5432}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: postgres}
spec:
  selector: {matchLabels: {app: postgres}}
  template:
    metadata: {labels: {app: postgres}}
    spec:
      containers:
        - name: postgres
          image: postgres:19.0
          env:
            - {name: POSTGRES_USER, value: payload}
            - {name: POSTGRES_DB, value: payload_manager}
            - {name: POSTGRES_PASSWORD, valueFrom: {secretKeyRef: {name: payload-db, key: password}}}
          readinessProbe: {exec: {command: [pg_isready, -U, payload, -d, payload_manager]}, periodSeconds: 3}
YAML
kube rollout status deploy/postgres --timeout=300s >/dev/null
# A certificate for the gateway, in a Secret that only gateway.extraVolumeMounts can put in its container.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=full-payload-manager \
  -keyout "$work/tls.key" -out "$work/tls.crt" >/dev/null 2>&1
docker cp "$work/tls.crt" "$name:/tmp/tls.crt" >/dev/null
docker cp "$work/tls.key" "$name:/tmp/tls.key" >/dev/null
kube create secret tls gateway-tls --cert=/tmp/tls.crt --key=/tmp/tls.key >/dev/null
cat > "$work/values.yaml" <<'YAML'
# Only what differs from the chart's config: Helm merges the rest in.
config:
  server:
    bind_address: "0.0.0.0:50061"   # not the default: containerPort must carry it everywhere
  database:
    memory: null
    postgres:
      connection_uri: "postgresql://payload@postgres:5432/payload_manager"
      max_connections: 8
  storage:
    ram: {capacity_bytes: 67108864}
    disk_hot: {capacity_bytes: 8589934592}
env:
  - {name: PGPASSWORD, valueFrom: {secretKeyRef: {name: payload-db, key: password}}}
persistence: {enabled: true, size: 1Gi}
containerPort: 50061
extraVolumes:
  - {name: gateway-tls, secret: {secretName: gateway-tls}}
gateway:
  enabled: true
  scheme: https
  env:
    - {name: TLS_CERT, value: /etc/gateway-tls/tls.crt}
    - {name: TLS_KEY, value: /etc/gateway-tls/tls.key}
  extraVolumeMounts:
    - {name: gateway-tls, mountPath: /etc/gateway-tls, readOnly: true}
YAML
installed full -f "$work/values.yaml"
# Helm must not have rewritten the large number, nor kept the memory catalog.
kube get configmap full-payload-manager -o jsonpath='{.data.payload-manager\.yaml}' > "$work/config.yaml"
grep -q 'capacity_bytes: 8589934592$' "$work/config.yaml" || { cat "$work/config.yaml"; exit 1; }
if grep -q 'memory' "$work/config.yaml"; then cat "$work/config.yaml"; exit 1; fi
id=$(round_trip full)
echo "payload $id allocated, committed and resolved"
kube rollout restart deploy/full-payload-manager >/dev/null
kube rollout status deploy/full-payload-manager --timeout=300s >/dev/null
ctl full resolve "$id" >/dev/null
echo "and resolved again after a restart of the server"

# The pod is ready, so the HTTPS probes passed, against a certificate from the mounted Secret; and the
# gateway reached the server on the moved port, or the payload below would not be found.
[ "$(kube get deploy full-payload-manager -o jsonpath='{.spec.template.spec.containers[0].ports[0].containerPort}')" = 50061 ] \
  || { echo "the server's container port is not containerPort"; exit 1; }
# -k: the certificate is self-signed. The Service port for gRPC stays 50051 (service.port), which is
# what ctl used above.
web() { once web curlimages/curl:8.16.0 -sSk -m 20 -o /dev/null -w '%{http_code}' "https://full-payload-manager:8080$1"; }
code=$(web /healthz)
[ "$code" = 200 ] || { echo "the gateway's /healthz answered $code"; exit 1; }
code=$(web "/v1/payloads/$id/snapshot")
[ "$code" = 200 ] || { echo "the gateway answered $code for the payload"; kube logs deploy/full-payload-manager -c gateway --tail 20; exit 1; }
code=$(web /)
[ "$code" = 200 ] || { echo "the gateway's UI answered $code"; exit 1; }
echo "the gateway answers /healthz, the payload and the UI, over HTTPS"
echo "chart test passed"
