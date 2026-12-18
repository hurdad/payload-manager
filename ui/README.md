# payload-manager UI

A Svelte 5 single-page app for browsing and operating a payload-manager. It talks only to the gateway's REST API (`/v1/…`) and is compiled into the gateway binary, so a deployment serves it from the gateway at `/` with no separate web server.

## Pages

| Page | What it covers |
|------|----------------|
| **Payloads** | List, page through and filter by tier and label. Edit labels. Download, spill, promote, pin/unpin, prefetch and delete. Snapshot, lineage, metadata and labels tabs per payload |
| **Streams** | Create and delete streams, append and read entries, manage consumer-group offsets |
| **Admin** | Per-tier capacity and usage (GPU, RAM, disk, cold, object) with totals |

On an authenticated deployment, paste a bearer token into the token field. The UI sends it as `Authorization: Bearer …`, and the gateway forwards it to the server. That includes downloads: the download button fetches the payload with the token and then saves it, since a plain link cannot carry one. The payload is held in the tab's memory on the way, so for one of several gigabytes use `curl` or a client library instead. The token is kept in `sessionStorage`, scoped to the tab and gone when the tab closes, never in `localStorage`. The theme, sidebar state, tier and label filters, and the streams you have opened are remembered in `localStorage` (`pm-ui-*`, `pm-tier-filter`, `pm-label-filter`, `pm-streams`).

## Layout

| Path | What it is |
|------|------------|
| `src/main.js`, `src/App.svelte` | Entry point and the shell: navigation, theme, the token field |
| `src/pages/` | One component per page |
| `src/lib/api.js` | Every REST call the UI makes, plus the token handling and UTF-8-safe base64 helpers |
| `src/lib/uuid.js`, `src/lib/fmt.js` | Payload ID conversion and display formatting (sizes, times, tiers) |
| `tests/` | Playwright end-to-end specs. `tests/helpers/api.ts` sets up and tears down data via the REST API |
| `vite.config.js` | Dev server on :5173, proxying `/v1` to a gateway on :8080 |
| `playwright.config.ts` | Chromium, serial (the specs share one live server), `BASE_URL` default `http://localhost:8080` |

Payload IDs are 16 bytes. The API carries them as base64 in JSON and as URL-safe base64 in paths, while the UI shows and accepts canonical UUIDs. `src/lib/uuid.js` and `toURLSafe` in `api.js` do the conversions. When text goes into metadata, `base64FromUtf8` encodes it as UTF-8, which plain `btoa` does not.

## Development

You need a current Node (CI and the gateway image use Node 26), and a gateway connected to a running payload-manager. The quickest way to get one is `docker compose -f docker/docker-compose.gateway.yml up --build` from the repository root, which listens on :8080.

```bash
npm ci
npm run dev        # http://localhost:5173, with /v1 proxied to localhost:8080
```

Because the dev server proxies `/v1`, the UI is same-origin in development just as it is when embedded, so the gateway needs no CORS settings for either.

```bash
npm run check      # svelte-check: compiler and accessibility diagnostics; warnings fail
npm run test:unit  # src/lib, with node --test: ids, requests, error text, stored settings
npm run build      # production bundle into dist/
npm run preview    # serve dist/ locally
```

CI runs `npm run check`, `npm run test:unit`, `npm audit --audit-level=high` and `npm run build`.

TypeScript is held at 6 because svelte-check does not yet support TypeScript 7. Nothing else in the UI uses it; Playwright transpiles the specs itself.

To embed a build in the gateway binary, run `make build` in `../gateway`. It runs `npm run build` and copies `dist/` into `gateway/static/`. The gateway image (`docker/Dockerfile.gateway`) does the same in its build stage.

## End-to-end tests

The Playwright specs drive the real UI against a real gateway and server, and create and clean up their own payloads and streams through the REST API.

Against a stack you already have running:

```bash
npx playwright install chromium   # once
npm run test:e2e                  # BASE_URL=http://host:port to point elsewhere
npm run test:e2e:ui               # Playwright's interactive runner
```

The fully self-contained way is the same one CI uses. From the repository root it brings up Postgres, payload-manager, the gateway and a Playwright container, and exits with the test result:

```bash
docker compose -p pme2e -f docker/docker-compose.e2e.yml up --build \
  --abort-on-container-exit --exit-code-from e2e
docker compose -p pme2e -f docker/docker-compose.e2e.yml down -v
```

Layer `docker/docker-compose.e2e.cuda.yml` on top to include the GPU-tier tests on a CUDA host. Reports land in `test-results/` (JUnit, plus screenshots and video of failures) and `playwright-report/` (HTML). Neither is committed.

## API changes

The UI calls the API by hand in `src/lib/api.js`. When a route or field changes in the protos (the routes are the `google.api.http` options there), regenerate the gateway (`make generate` in `../gateway`) and update `api.js` to match. `../gateway/openapi/apidocs.swagger.json` is the reference for every route and field.
