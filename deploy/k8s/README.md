# Running LangAlpha on Kubernetes

These manifests run LangAlpha on a Kubernetes cluster: the backend (the API and
the agent) and the web app, and, if you want them, the routes in front, the SSH
tunnel gateway and a throwaway database for a trial. They are plain Kubernetes
YAML assembled with kustomize, which `kubectl` has built in (`kubectl apply
-k`), so there is no other tool to install.

The layout is a base you do not edit and an overlay you own:

```
deploy/k8s/
  base/                       backend and web Deployments and Services, settings
  components/
    ingress/                  the app's host through an Ingress
      sandbox/                the host cloud sandboxes call back to
      preview/                wildcard host for previews (SSH computers need it)
    gateway-api/              the same three as Gateway API HTTPRoutes
      sandbox/
      preview/
    ssh-gateway/              tunnel gateway for users' machines behind NAT
    try-it-data/              one Postgres and one Redis, NOT FOR PRODUCTION
  examples/production/        a minimal overlay to copy
deploy/Dockerfile.backend     backend image, deploy/openssl.cnf (its TLS groups)
deploy/Dockerfile.web         web image (target serve), deploy/web/Caddyfile
```

Your overlay names the base and the components it wants and sets what belongs
to your deployment: image registry and tags, host names, certificates, config
layered over the image's, replica counts and sizes. Where a build points and
which keys it holds are deployment configuration, kept in your overlay and your
Secret, the same way a `.env` is not part of the source.

This kit runs `HOST_MODE=oss`. `HOST_MODE=platform` is not a switch it
supports: that mode expects a separate sign-in and quota service, which the
kit does not deploy.

## What runs

| Piece | Kind | Port | What it does |
|---|---|---|---|
| `backend` | Deployment, 1 replica | 8000 | API, the agent's turns and their streams, the file mount and the egress relay sandboxes call back to. Migrates the database in an init container before it starts. |
| `web` | Deployment, 1 replica | 8080 | Caddy: serves the app's files and passes the backend's paths (`/api`, `/v1/egress`, `/ws`, `/health`) to the backend, so the `web` Service alone is the whole app on one origin. |
| routes | Ingress or HTTPRoute (components) | 80/443 | The app's host to `web`; the sandbox-facing and preview hosts to `backend`. |
| `ssh-gateway` | Deployment, exactly 1 (component) | 2022, 2023 | Lets a user's machine behind NAT connect out so the backend can reach it. |
| `postgres`, `redis` | StatefulSet, Deployment (component) | 5432, 6379 | Trial only. |

The base exposes nothing outside the cluster.

## Sign-in and exposure

With `HOST_MODE=oss` there is **no sign-in**. Most routes take a request that
reaches the backend for the deployment's one owner, whatever it carries:
their workspaces, threads and files, their model and data keys, their
sandboxes, their connected brokerages, and every setting. Exposing the app's
address to the internet gives all of that to anyone who finds it. So the app's
host must be reachable from your private network alone: a VPN into the
cluster network, an Ingress controller or Gateway listener that only your
network reaches, a load balancer of your cloud's private type in front of the
`web` Service, or `kubectl port-forward`.

### What sandboxes call back to

The agent's computers call the backend at `SERVER_SANDBOX_URL` (unset, the same
as `SERVER_BASE_URL`). From the code, each call and what proves it:

| Caller | Path | Header | Credential |
|---|---|---|---|
| File mount | `/api/v1/livefs/{list,read,write,delete,rename}` | `Authorization: Bearer` | the computer's mount token (`lfs1.`) |
| Drive mount | `/api/v1/livefs/drive/...` | `Authorization: Bearer` | the same mount token |
| Egress relay (connector tools) | `/v1/egress/{grant}` | `Authorization: Bearer` | a relay token signed with `EGRESS_RELAY_SECRET` |
| `la` CLI | any route under `/api/v1/` | `Authorization: Bearer` | the computer's CLI token (`lac1.`) |
| SSH pairing (a user's own machine) | `/api/v1/computers/ssh/pairings/{token}/{script,key,report,tunnel}` | none | the pairing token in the path |

Every route under `/api/v1/livefs` and `/v1/egress` checks its own token and
never takes the caller for the owner. The `la` CLI is different: it needs all
of `/api/v1`, and in `oss` mode most routes there ignore an `Authorization`
header and act as the owner. A router rule that admits "requests carrying a
token" is therefore not a protection: anyone can write `Bearer lac1.` followed
by anything, and the edge cannot check it.

### Which providers need a public address

- **Daytona and E2B** (their cloud services) run sandboxes outside your
  network, so they need `SERVER_SANDBOX_URL` reachable from the internet. A
  self-hosted Daytona or E2B inside your network does not.
- **SSH computers** on your own network or VPN reach the backend privately.
- **Docker** and **This computer** do not fit a cluster (see
  [Limits](#limits)).

Where sandboxes need a public address, give them a host of their own,
separate from the app's, and set `SERVER_SANDBOX_URL` to it. The edge must
enforce on it:

1. Only `/api/v1/livefs` and `/v1/egress`, routed to the `backend` Service
   directly. The `ingress/sandbox` and `gateway-api/sandbox` components are
   exactly this, in plain Ingress and HTTPRoute.
2. On an entry point (controller, load balancer, Gateway listener) that
   serves no route of the app's host. The separation is the entry point, not
   the host name: a client can send any `Host` header, so a public entry
   point that also routes the app's host hands the app to whoever names it.
   No manifest can make an entry point private; that is your controller's or
   load balancer's configuration.

What this leaves out, plainly: the `la` CLI inside Daytona and E2B sandboxes
cannot reach the backend, so the work that uses it there fails (the Chief of
Staff listing, creating and stopping workspaces and threads, an analyst reading
another thread through `la`). Everything else in a turn works. If you also
offer SSH computers and they use the public sandbox host, their pairing script
needs the four pairing paths above, which a path prefix cannot select without
also exposing routes that act as the owner; Traefik can (see
[Routing](#routing)), the generic manifests cannot.

**The preview host** (`ingress/preview`, `gateway-api/preview`) sends every
path to the backend, which answers a preview by the capability in the host
name and its grant, and passes a request for any other host on to the app. Put
it on the app's entry point. It may sit on a public one only where the edge
forwards the host it routed by, as Traefik and an Envoy Gateway do. An
nginx-based controller routes by the host in an absolute request line and
forwards the `Host` header as it was sent, so one request there is routed as
a preview and served as the app. To check an edge, this must not answer with
the app's JSON:

```bash
curl --request-target http://x.preview.example.net/api/v1/features \
  -H 'Host: app.example.net' https://<the entry point's address>/
```

## Prerequisites

- A Kubernetes cluster, 1.27 or later. Single-node k3s works.
- `kubectl` 1.27 or later.
- A machine that builds images (Docker with BuildKit), with Node.js 20.11 or
  later for one script, and a registry the cluster pulls from.
- Postgres 18 and Redis 7 the cluster can reach, sized as in
  [Postgres connections](#postgres-connections). Postgres holds everything
  durable; Redis carries streams and coordination between processes.
- Optional: an S3-compatible bucket for files, attachments and workspace
  snapshots. Without one these bytes are kept in Postgres and relayed through
  the backend's memory.
- A sandbox provider for the agent's computers (above).

## 1. Write your overlay

Copy `examples/production` to a repository of your own and point its
`resources` and `components` paths at this kit (relative paths, or remote
URLs pinned to a release tag). Set the image names, the hosts in
`langalpha-settings` (`SERVER_BASE_URL` and `PUBLIC_APP_URL` for the app,
`SERVER_SANDBOX_URL` for the sandbox host), and the two host patches with your
certificates and controller classes. Leave out `ingress/sandbox` if your
sandboxes run inside your network.

To change the image's `agent_config.yaml` or `config.yaml` (sandbox provider,
storage, packs), add the files and replace the base's empty ones:

```yaml
configMapGenerator:
  - name: langalpha-config-files
    behavior: replace
    files:
      - agent_config.production.yaml
      - config.production.yaml
```

They are layered over the image's at start: maps merge key by key, lists
replace. Every setting the base reads is in `base/settings.env`.

## 2. Build and push the images

Build from a clean clone: the web build reads `web/.env` when one is in the
build context, and a developer's local file would end up in the bundle.

```bash
git clone https://github.com/ginlix-ai/langalpha.git && cd langalpha
REG=registry.example.com/langalpha
TAG=$(git rev-parse --short HEAD)

docker build -f deploy/Dockerfile.backend \
  --build-arg LANGALPHA_BUILD_SHA="$(git rev-parse HEAD)" \
  -t "$REG/backend:$TAG" .
```

The web build takes the packs and the product's name from the config the
server runs, so the app offers what the server runs. `product-env.mjs` prints
the build arguments from `config.yaml` and your overlay's
`config.production.yaml`, if you wrote one in step 1:

```bash
args=()
while IFS= read -r line; do args+=(--build-arg "$line"); done \
  < <(node web/scripts/product-env.mjs config.yaml path/to/overlay/config.production.yaml)

docker build -f deploy/Dockerfile.web --target serve "${args[@]}" -t "$REG/web:$TAG" .
docker push "$REG/backend:$TAG"
docker push "$REG/web:$TAG"
```

Without an overlay config file, drop its path. `--target serve` matters: the
file's default target only holds the build for copying out. On an Arm Mac for
an x86 cluster, add `--platform linux/amd64`. Set the tags in your overlay.

A private registry needs a pull secret: create it in the namespace and add
`imagePullSecrets` to the `backend` and `web` pod templates (and `ssh-gateway`)
with a patch in your overlay.

## 3. Create the namespace and the Secret

Secrets go in one Secret named `langalpha-env`. `examples/production/
secret.env.example` lists every key with what it is for. Copy it to
`secret.env` (ignored by git), fill it in, then:

```bash
kubectl create namespace langalpha
kubectl -n langalpha create secret generic langalpha-env --from-env-file=secret.env
```

The file takes `KEY=value` lines, no quotes, no `export`. `BYOK_ENCRYPTION_KEY`
is required: it encrypts users' keys and the setup step's settings in Postgres,
so generate it once (`openssl rand -hex 32`) and keep it.

A secret manager can create the same Secret instead of a file (External
Secrets Operator, Sealed Secrets, your cloud's CSI driver): the kit only needs
a Secret named `langalpha-env` with those keys. Nothing restarts when it
changes; restart the readers yourself:

```bash
kubectl -n langalpha rollout restart deployment/backend   # and deployment/ssh-gateway
```

## 4. Apply

```bash
kubectl apply -k path/to/overlay
kubectl -n langalpha rollout status deployment/backend --timeout=15m
kubectl -n langalpha rollout status deployment/web
```

The first start migrates an empty database and runs the boot checks, which
can take several minutes. Follow it with
`kubectl -n langalpha logs deployment/backend -c migrate -f`, then `-c backend`.
The backend refuses to start, and says why in its log, on a setting it cannot
run with: a schema behind its build, an unfenced process beside another,
SSH computers offered with no `PREVIEW_PROXY_BASE_URL`.

## 5. Open the app and finish setup

Open the app's host from your network. The first run asks where the agent runs
and which keys to add: a model provider, and optionally market data and web
search. These are saved encrypted in Postgres and reach every backend pod
within a minute. A key also set in the Secret wins and shows read-only.
Choose Daytona or E2B for the agent's computers; Docker is not offered here.
Then send a message in a new chat; the first turn starts a computer.

## Trying it on one machine

For a first look on k3s with no database of your own, use an overlay with the
throwaway Postgres and Redis and **no routing component**:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: langalpha
resources:
  - <path to>/deploy/k8s/base
components:
  - <path to>/deploy/k8s/components/try-it-data
images:
  - name: langalpha-backend
    newName: registry.example.com/langalpha/backend
    newTag: "<tag>"
  - name: langalpha-web
    newName: registry.example.com/langalpha/web
    newTag: "<tag>"
```

Import both images instead of pushing them:

```bash
docker save "$REG/backend:$TAG" | sudo k3s ctr images import -
docker save "$REG/web:$TAG" | sudo k3s ctr images import -
```

In `secret.env`, set `DB_HOST=postgres`, a `DB_USER`, `DB_PASSWORD` and
`DB_NAME` of your choosing, `REDIS_PASSWORD`, and
`REDIS_URL=redis://:<REDIS_PASSWORD>@redis:6379/0`, and leave `DB_SSLMODE`
and `DB_SSLROOTCERT` out (the trial's Postgres has no TLS). Apply, then open
the app through a port-forward only:

```bash
kubectl -n langalpha port-forward service/web 8080:8080   # http://localhost:8080
```

Why no Ingress: k3s's Traefik serves any Ingress on port 80 of every node's
address, and an Ingress with no host and no class matches every request, so
the owner's whole API would be on the node's public address. A port-forward
reaches only the machine that runs it. Cloud sandboxes cannot reach
`localhost`, so in the trial their file mount and connector tools are off;
turns still run.

## Routing

Whatever is in front of the app (an Ingress controller, a Gateway, a load
balancer, Caddy in the `web` pod) must, for this app:

- **not buffer responses** on `/api` (streams) and `/ws`. The backend sends
  `X-Accel-Buffering: no`; Caddy passes each event on as it comes;
- **allow long reads**: streams stay open for minutes to hours with a
  keepalive at least every 45 seconds, so an idle timeout below 60 seconds
  cuts them (the app reconnects from its cursor, but each cut costs one). Set
  300 seconds or more, and no total response timeout;
- **pass websockets** (`/ws`, and previews on the preview host);
- **accept request bodies of at least 256 MiB**, the largest upload the
  backend relays, preferably without buffering them.

The settings for Traefik, which k3s ships and on which the kit is proven:
Traefik does not buffer responses, passes websockets and sets no body limit
by default. The one change is the entry points' read timeout for request
bodies, 60 seconds by default in Traefik 3, which a slow 256 MiB upload can
exceed. On k3s:

```yaml
apiVersion: helm.cattle.io/v1
kind: HelmChartConfig
metadata:
  name: traefik
  namespace: kube-system
spec:
  valuesContent: |-
    ports:
      web:
        transport:
          respondingTimeouts:
            readTimeout: 600s
      websecure:
        transport:
          respondingTimeouts:
            readTimeout: 600s
```

On a k3s node with a public address, Traefik's entry points are public. Use
them for the sandbox-facing host (`ingress/sandbox`) and, if you want it, the
preview host, and give the app's host **no** Ingress there: reach the app
through the `web` Service over a VPN into the cluster network, or a
port-forward. For SSH machines pairing through the public sandbox host, the
four pairing paths are a Traefik `IngressRoute` (Traefik's own resource, in
Traefik 3's syntax; a regular expression is beyond a plain Ingress, and
Gateway API's is an optional feature):

```yaml
apiVersion: traefik.io/v1alpha1
kind: IngressRoute
metadata:
  name: langalpha-ssh-pairing
  namespace: langalpha
spec:
  entryPoints: [websecure]
  routes:
    - match: Host(`sandbox.langalpha.example.com`) && PathRegexp(`^/api/v1/computers/ssh/pairings/[^/]+/(script|key|report|tunnel)$`)
      kind: Rule
      services:
        - name: backend
          port: 8000
  tls:
    secretName: langalpha-sandbox-tls
```

ingress-nginx, long the common choice, is no longer maintained; prefer a
maintained controller. With `gateway-api`, the routes set `timeouts.request:
0s` (no total timeout); point each route's `parentRefs` at your Gateways
(`langalpha-private` for the app, `langalpha-public` for the sandbox host) and
set `hostnames`. Do not use `namePrefix` or `nameSuffix` with `gateway-api` or
with Caddy's default backend address: kustomize renames Services, not the
references in an HTTPRoute or in `LANGALPHA_BACKEND`.

## TLS at the edge

The kit terminates no TLS: the edge in front of it (your Ingress controller,
Gateway or load balancer) holds the certificates for the app's, the sandbox
and the preview hosts. Configure it for:

- **TLS 1.3**, with 1.2 only if a client you serve still needs it.
- **Hybrid post-quantum key exchange, enabled and preferred**:
  `X25519MLKEM768` (RFC 10024; ML-KEM is FIPS 203) first, classical groups
  after it for clients without it.
- **Certificates with ECDSA P-384 or RSA keys of 3072 bits or more.** No
  public CA issues post-quantum (ML-DSA) certificates yet.

For the controllers this README names:

- **Traefik** built with Go 1.24 or later (Traefik 3.4.2 on; k3s's bundled
  Traefik 3.7 is) enables `X25519MLKEM768` by default. Leave
  `curvePreferences` out of your `TLSOption`: a list there replaces Go's
  defaults, and one without the hybrid turns it off. `minVersion:
  VersionTLS13` in the same `TLSOption`.
- **Envoy Gateway**: a `ClientTrafficPolicy` with `tls.minVersion: "1.3"` and
  `tls.ecdhCurves: [X25519MLKEM768, X25519, P-256]`. Set the curves
  explicitly: Envoy Gateway's API documents X25519 and P-256 as its default.
- **AWS ALB** (AWS Load Balancer Controller): the annotation
  `alb.ingress.kubernetes.io/ssl-policy:
  ELBSecurityPolicy-TLS13-1-3-PQ-2025-09` (TLS 1.3 only), or
  `ELBSecurityPolicy-TLS13-1-2-Res-PQ-2025-09` to keep TLS 1.2 clients. The
  controller's default, `ELBSecurityPolicy-2016-08`, has no hybrid. An NLB TLS
  listener takes the same policy names
  (`service.beta.kubernetes.io/aws-load-balancer-ssl-negotiation-policy`).
- **CloudFront** and **Cloudflare** in front negotiate `X25519MLKEM768` over
  TLS 1.3 with clients that offer it, with no setting; Cloudflare also uses
  it towards an origin that supports it.

Gateway API itself has no field for TLS versions or groups; they are set in
the implementation's own resource, as above. To check an edge, from any
OpenSSL 3.5 client (the backend image is one):

```bash
openssl s_client -brief -connect langalpha.example.com:443 </dev/null
# Negotiated TLS1.3 group: X25519MLKEM768
```

The backend image applies the same policy to its own connections out (model
and data providers, object storage, Postgres): `deploy/openssl.cnf`, named by
`OPENSSL_CONF`, offers the hybrids first with a P-384 key share beside
`X25519MLKEM768`, keeps X25519, P-256 and P-521 for servers without them, and
drops finite-field Diffie-Hellman. It covers every client that uses the
image's OpenSSL 3.5 and psycopg's own bundled OpenSSL; `curl_cffi` and
`grpcio` carry BoringSSL and keep their own groups.

**Inside the cluster** these hops are plaintext HTTP: the edge to Caddy (the
`web` pod, port 8080), Caddy to uvicorn and the edge to the backend (port
8000), and, with `try-it-data`, the backend to its Postgres and Redis. The
backend's logins to the SSH gateway's dial port are SSH, with ML-KEM hybrid
key exchange. Where the pod network is shared or untrusted, run a service
mesh with mutual TLS between the pods (Istio, Linkerd, Cilium).

## Postgres connections

Each backend worker process opens up to 25 checkpointer connections, 50 for
app data and 25 for the run fence, plus a few long-held sessions (about 5):
about 105 at most, growing only under load (`POSTGRES_CHECKPOINTER_POOL_MAX`,
`POSTGRES_CONVERSATION_POOL_MAX`, `POSTGRES_WRITER_POOL_MAX` lower them). A
rolling update runs one more pod beside the replicas. So size
`max_connections` to at least

```
(replicas + 1) x BACKEND_WORKERS x 105  +  20   (migrate step, SSH gateway)
```

One replica of one worker needs about 230; Postgres's default of 100 is too
few, and `try-it-data` sets 300. The backend holds session advisory locks for
the migration run, the run fence and each running turn, so put no pooler in
transaction mode between it and Postgres. Session mode works; set the
pooler's keepalives toward its clients under a minute (PgBouncer's
`tcp_keepalive`, `tcp_keepidle`, `tcp_keepintvl`, `tcp_keepcnt`), since a pod
that vanishes with its node keeps its locks, and its turns unrecovered, until
the pooler gives its sessions up.

## Database and Redis transport

The connection to Postgres carries `BYOK_ENCRYPTION_KEY` (a bind parameter
of every query that encrypts or decrypts) and the decrypted secrets, so it
should be TLS that checks the server's
certificate and name. `DB_SSLMODE` defaults to `prefer`, which falls back to
plaintext without a word, and `require` encrypts without checking who
answers. In the Secret:

- `DB_SSLMODE=verify-full`, with `DB_HOST` the name on the server's
  certificate;
- `DB_SSLROOTCERT`, the path of a PEM bundle holding the CA that signed it,
  mounted into the pod. `examples/production` mounts the ConfigMap
  `langalpha-db-ca` at `/etc/langalpha/db-ca` in both backend containers
  (`patches/db-ca.yaml`): create it with `kubectl -n langalpha create configmap
  langalpha-db-ca --from-file=ca.pem=<bundle.pem>`, and patch
  `deployment/ssh-gateway` the same way if you run it. `DB_SSLROOTCERT=system`
  trusts the operating system's CA bundle instead, or certifi's when the
  image has none (and requires `verify-full`). Set
  with `DB_SSLMODE` unset, the mode is `verify-full`.
- `REDIS_URL=rediss://...`, which verifies the server's certificate against
  the image's public CAs; for a private CA, add
  `?ssl_ca_certs=/etc/langalpha/db-ca/ca.pem` with that CA in the bundle.

Both settings apply to every Postgres connection the backend, its migrations,
the SSH gateway and the operator scripts open. A backend that is not
`HOST_MODE=oss` logs a `config.tls |` warning at start when `DB_SSLMODE` is
weaker than `verify-full`, and when `REDIS_URL` reaches a Redis that is not
local over plain `redis://` or with certificate checks turned off.

Root bundles of managed services:

- **Amazon RDS**: `https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem`,
  or the region's `https://truststore.pki.rds.amazonaws.com/<region>/<region>-bundle.pem`.
  RDS Proxy presents certificates from public CAs: `DB_SSLROOTCERT=system`.
- **Supabase**: the CA certificate from the project's Database settings
  (SSL Configuration).

On the server, where you can set them (a parameter group on RDS):

- `ssl_min_protocol_version = 'TLSv1.3'`;
- on PostgreSQL 18 and later, `ssl_groups` (named `ssl_ecdh_curve` before,
  default `X25519:prime256v1`) with a hybrid first when the server's OpenSSL
  is 3.5 or later: `ssl_groups = 'X25519MLKEM768:X25519:prime256v1'`. The
  backend image offers `X25519MLKEM768` first;
- `log_parameter_max_length = 0` and `log_parameter_max_length_on_error = 0`
  for the app's role, so that a logged statement never carries its bind
  parameters, among them the encryption key (`ALTER ROLE langalpha SET
  log_parameter_max_length = 0;` and the same for the other, as a
  superuser).

`try-it-data` runs both without TLS, inside the cluster.

## Two or more backend replicas

Any number works without sticky sessions: the run ledger and the agent's
checkpoints are in Postgres, and live streams are buffered in Redis, so a
reconnect is served by whichever pod it reaches. In your overlay:

```yaml
replicas:
  - name: backend
    count: 2
```

plus `BACKEND_WORKERS` in `langalpha-settings` if you want more workers per
pod, `resources` sized to the workers (each is its own process), and Postgres
sized as above. It requires the checkpointer in the same Postgres database as
the app's tables (the default with `DB_*`): every process holds a Postgres
advisory lock for its life, shared when fenced, exclusive when not, so an
unfenced process refuses to start beside another, and one that loses its lock
and cannot take it again shuts itself down.

A required built-in MCP server that is down makes `/health` answer 503 on
every pod at once, taking them all out of the Service ([Health](#health)).

During a rollout, a turn handed over by a stopping pod may land on a pod that
is replaced next, and move again; each move is a short pause for the user.

## Adding a pack

A pack outside `src/packs` goes into the backend image with a Dockerfile of
your own on top of the base image:

```dockerfile
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
COPY example/ /app/examples/packs/example/
```

built with the pack's parent folder as context (here `examples/packs`). Your
`config.production.yaml` names it (`packs: [finance, example]`, `pack_roots:
[examples/packs]`), and the web image is built with the same file through
`product-env.mjs` (step 2), which sets `VITE_PACKS` and `VITE_PACK_ROOTS`; a
pack's web folder must sit under `web/`. Every pack in the image is migrated,
whether or not it runs.

## Users' own machines: the SSH gateway

For machines behind NAT, add `components/ssh-gateway` and the preview host,
and in your overlay:

```yaml
configMapGenerator:
  - name: langalpha-settings
    behavior: merge
    literals:
      - SSH_GATEWAY_PUBLIC_ADDRESS=ssh.langalpha.example.com:2022
      - PREVIEW_PROXY_BASE_URL=https://preview.example.net
```

with `sandbox.offered_providers: ["ssh"]` in `agent_config.production.yaml`
(and `sandbox.ssh.allow_private_addresses: true` for machines at private
addresses). The gateway listens on 2022 through a LoadBalancer with
`externalTrafficPolicy: Local`, which keeps each machine's own address for the
gateway's per-source limits; that needs a load balancer that sends traffic only
to the node running the pod. Port 2023, for the backend, stays inside the
cluster.

The gateway runs the backend image, so every release that changes that image
restarts it: tunnels drop, and machines reconnect by themselves within
seconds. Nothing in the code promises that a gateway older than the backend
works with it, so the kit does not pin it apart. A change to the backend's
settings does not restart it. A pod cannot set its own open-file limit; the
gateway's ceiling is the container runtime's, and it logs a warning at start
when that is below what it is sized for.

Machines and the gateway agree on a post-quantum hybrid key exchange (ML-KEM
with X25519) where the machine's OpenSSH is 9.9 or later, and on X25519 or
another classical exchange with an older one: the image's SSH library offers
Streamlined NTRU Prime, OpenSSH 9.0's hybrid, only with liboqs, which Debian
does not package, so the image does not ship it. Each login logs what it
agreed, as a warning when it is not post-quantum. The backend's own
connections to machines offer the same, and keep every classical algorithm
that is not broken after the stronger ones, so an older or hardened SSH server
still connects; what is broken is refused: SHA-1 key exchanges and
signatures, CBC, RC4 and 3DES ciphers, and MD5.

## Restarts: how a pod stops without cutting turns

When a backend pod stops (an update, a node drain, `kubectl delete pod`), its
running turns move to another pod:

1. `preStop` waits 5 seconds, which is for the cluster to stop sending the
   pod new connections, then creates `/tmp/langalpha-drain`. Within a second
   the process drains: `/health` answers 503 with `"draining": true`, the
   loops that start turns stop, background subagents unwind (up to 15 s), and
   each running turn is cancelled and recorded to resume.
2. Ten seconds later Kubernetes sends SIGTERM. Uvicorn gives open streams up
   to `LANGALPHA_GRACEFUL_SHUTDOWN_SECONDS` (60) to close, then the shutdown
   lets turns settle for up to 50 s (`background_execution.shutdown_timeout`).
3. Another backend pod resumes each recorded turn; the open chat reconnects.

A turn running on the stopping pod ends its stream `cancelled` and goes on
under a new run on another pod, so a client follows the thread, as the app
does, and does not take the first run's end for the turn's. The web pod
opens a connection to the backend for every request, so once the cluster has
dropped the stopping pod, nothing new reaches it. A proxy of your own that
keeps connections open to backend pods goes on sending messages down them
until the pod closes them, ten seconds into its drain, and each starts a turn
that is moved at once. Give such a proxy no keep-alive to the backend, or
have it follow the pod's readiness.

A backend container that stops this way ends with code 143, the signal's
own, and its pod shows `Error` until it is removed: that is a clean stop. A
pod of several workers ends 0.

`terminationGracePeriodSeconds: 150` in `base/backend.yaml` is that sum (15 +
60 + 50 + 5, plus margin); raise it with either timeout. The startup and
liveness probes accept 503, and liveness allows three minutes of failures, so
neither kills a pod that is booting or handing over. A rolling update starts
the new pod first (`maxUnavailable: 0`); during a node drain of a single
replica the turns wait in the outbox until a pod is up.

## Upgrade

Set the new tags in your overlay and apply. The new pod migrates in its init
container, under one Postgres lock, before it starts; the old pods keep
serving, on a schema newer than their build, until it is ready. A migration
that fails leaves the new pod in `Init` and the old ones serving (`kubectl
logs <pod> -c migrate`). A web-only change rolls only the web pods; streams
through them reconnect.

### Migrating as a step of your own

Run `uv run python -m src.packs.migrate upgrade` from the new backend image as
a Job of your own (same Secret, settings and config files as the backend) and
wait for it to complete; then remove the `migrate` init container with a patch
and set `SKIP_MIGRATIONS=true` on the backend, which then only waits for
Postgres.

## Rollback

Set the previous tags and apply, or `kubectl -n langalpha rollout undo
deployment/backend` (and `deployment/web`). The older image's migrate step
finds each chain ahead of its build, changes nothing, prints one line
(`NOTHING MIGRATED for the 'base' chain: ...`) and exits 0, and its server
makes the same judgement, warns and serves. Migrations are not reversed. A
database another line of the product built is refused only by that line's
pack (its lineage hook), never served by mistake through this rule.

**The images this kit needs.** The kit runs the image's
`scripts/docker_entrypoint.sh` and expects the image to carry the base
migration chain and to honour `SKIP_MIGRATIONS`. Check an image with:

```bash
docker run --rm --entrypoint sh IMAGE -c \
  'test -f /app/alembic.ini && grep -q SKIP_MIGRATIONS /app/scripts/docker_entrypoint.sh && echo ok'
```

A rollback to an image older than that cannot migrate or skip: its migrate
step fails, the new pod stays in `Init` while the current pods keep serving,
and the rollout stalls. Undo it; do not roll back past that point with this
kit. The way down by hand, with the database idle, is in
`src/packs/MIGRATIONS.md` ("Back to a build without the runner").

## Logs and health

```bash
kubectl -n langalpha logs deployment/backend -c backend --since=30m
kubectl -n langalpha logs -l app.kubernetes.io/component=backend --prefix   # every pod
kubectl -n langalpha logs deployment/web
kubectl -n langalpha logs deployment/ssh-gateway
```

### Health

`GET /health` (`kubectl -n langalpha port-forward deployment/backend 8000`,
then `curl localhost:8000/health`) returns JSON:

- 200 `"healthy"`, or `"degraded"` when the checkpointer's pool fails a check
  or an optional MCP server is down;
- 503 `"draining"` while the pod hands its turns over;
- 503 `"unhealthy"` while a required built-in remote MCP server failed
  discovery. Each worker answers for itself. A server you can do without is
  marked `readiness: optional` in the config, which keeps the pod ready;
- 503 `"unhealthy"` with `"presence": "retaking"` while a worker that lost
  its database session takes its presence lock again. Through a database
  failover every pod answers this until the database is back, and none is
  restarted for it.

The readiness probe reads `/health`; the startup and liveness probes only
check that a worker answers. The SSH gateway has no HTTP endpoint: a listening
port 2022 means it holds its lock; a second gateway logs "Another tunnel
gateway holds this database" and exits 1.

## Operations notes

- **Backups** are the database's and the object store's: nothing in the pods
  holds state. Back up Postgres (and the bucket, if you use one) with your
  provider's tools, and keep `BYOK_ENCRYPTION_KEY` with them.
- **Generated ConfigMaps accumulate.** Each change to the settings or config
  files makes a new ConfigMap with a hashed name, and `kubectl apply` leaves
  the old ones. They are small; delete those no pod references now and then.
- **`kubectl apply` reports two resources as `configured` every time**, the
  backend's PodDisruptionBudget and, with `try-it-data`, the Postgres
  StatefulSet. Nothing changes on the server (`kubectl diff -k` is empty):
  kubectl resends a selector and a volume claim template it cannot compare
  field by field.
- **Secrets** never go in the overlay's files; see step 3.

## Limits

- **No autoscaler.** Scaling down stops a pod, which pauses every turn on it
  while it moves. The base has no HorizontalPodAutoscaler; if you add one,
  give it a long scale-down stabilization window.
- **One owner, no sign-in** ([Sign-in and exposure](#sign-in-and-exposure)),
  and no `la` CLI inside cloud sandboxes when the sandbox host is public.
- **No Docker or This computer sandboxes**: Docker needs a daemon beside the
  backend, which a pod lacks (`LANGALPHA_DOCKER_COMPUTERS=0`), and This
  computer would run the agent's code inside the backend pod, a different
  machine for each pod.
- **One SSH gateway** per database, restarted by each backend image change.
- **A required MCP server's outage takes every backend pod out of the
  Service** until it recovers or is marked optional.
- **The backend runs as root**, as its image does, with a writable root
  filesystem (logs under `/app/logs`, temporary files under `/tmp`), no Linux
  capabilities and no service account token. The web image runs unprivileged
  on a read-only filesystem.
- **The PDF and widget renders run Chromium without its own sandbox**, as
  the image sets (`LANGALPHA_RENDER_BROWSER_SANDBOX=0`, a warning in the log
  at each browser launch; unset, the browser tries the sandbox and falls back
  without it, with one warning per process): the `RuntimeDefault` seccomp profile denies user
  namespaces, which the sandbox is built on, to a container without
  `CAP_SYS_ADMIN`. The browser starts with none of the backend's environment
  but what it needs to run. To turn
  the sandbox on, give the container a `Localhost` seccomp profile that
  allows `clone` and `unshare` with namespace flags, on nodes whose kernel
  allows unprivileged user namespaces, and set the variable to `1` in your
  overlay. A launch that cannot sandbox then fails each render rather than
  run without it.
- **`try-it-data` is not for production**: no backups, no replication, and
  Redis keeps nothing across a restart.
- No NetworkPolicy. The backend needs egress to Postgres, Redis, your model
  and data providers, your sandbox provider and object storage.

## Choices you may want to change

| Choice | Where |
|---|---|
| Migrations in an init container | `base/backend.yaml`; a step of your own is under [Upgrade](#upgrade) |
| Grace period and drain timing | `base/backend.yaml`; `LANGALPHA_GRACEFUL_SHUTDOWN_SECONDS` in `base/settings.env` |
| Replicas, workers, sizes | `base/backend.yaml`, `base/web.yaml`, `BACKEND_WORKERS`; override in your overlay |
| Routes as Ingress or Gateway API | `components/ingress`, `components/gateway-api` |
| One origin through the web pod | `deploy/web/Caddyfile` (`LANGALPHA_BACKEND`) |
| Static server | `deploy/web/Caddyfile` and the `serve` stage of `deploy/Dockerfile.web` |
| Data inside or outside the cluster | `components/try-it-data` |
| Docker sandboxes off | `LANGALPHA_DOCKER_COMPUTERS` in `base/settings.env` |
| Render browser without Chromium's sandbox | `LANGALPHA_RENDER_BROWSER_SANDBOX` in `deploy/Dockerfile.backend`; override in your overlay (see [Limits](#limits)) |
| TLS key-exchange groups of every OpenSSL client in the backend image | `deploy/openssl.cnf` ([TLS at the edge](#tls-at-the-edge)) |
| Database and Redis TLS | `DB_SSLMODE`, `DB_SSLROOTCERT`, `REDIS_URL` in the Secret ([Database and Redis transport](#database-and-redis-transport)) |
| Response headers and access-log redaction | `deploy/web/Caddyfile` |
