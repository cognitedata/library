# Qualitizer

## Overview

A set of tools to help you understand, troubleshoot and improve the quality of your CDF deployment.

Qualitizer is a Flows app (`infra: appsApi`, built on `@cognite/app-sdk`). It runs inside Fusion and uses your Fusion sign-in, so it needs no proxy and no client credentials. For local development you can still run it in [standalone mode](#run-in-standalone-mode-with-proxy).

## Module Components

- **Flows app** — the React application in `src/`, described by `app.json` and `manifest.json`. You deploy it with the Cognite CLI, not with `cdf deploy`.
- **Toolkit resource** — `auth/apps.qualitizer.Group.yaml`, a placeholder group that only grants `sessionsAcl`. It gives no App Hosting access (see [Access](#access)).

## Deployment

### Prerequisites

- Node.js 20 or newer (`package.json` allows 18+, but 20 is what this README was tested with)
- npm (the app is locked with `package-lock.json`)
- A CDF project where you hold the `appHostingAcl` capability. See [Access](#access).

### Install

```bash
npm ci
```

The folder includes an `.npmrc` with `legacy-peer-deps=true`, because `@cognite/app-sdk` pins older React and Vite peer ranges than the app uses.

Run every Cognite CLI app command in the steps below from **this folder** (`modules/tools/apps/qualitizer`). The CLI reads `app.json` in the current directory, so it fails from the repo root.

### 1. Point the app at your project

Edit the `deployments` block in `app.json`. The values in the repo are placeholders; replace them for every project you deploy to.

| Field | Meaning |
|-------|---------|
| `org` | Your Fusion organization (the part before `.fusion.cognite.com`) |
| `project` | CDF project name |
| `baseUrl` | Cluster API URL, for example `https://<cluster>.cognitedata.com` |
| `deployClientId`, `deploySecretName` | Only for non-interactive deploys. Leave `deployClientId` empty for an interactive deploy. |

### 2. Deploy

```bash
npm run deploy
```

This builds the app, opens a browser sign-in and uploads it to the target project. To skip the target prompt, call the CLI directly with `-d <project-name>`:

```bash
npx @cognite/cli@latest apps deploy --interactive -d <project-name>
```

Other useful flags: `--skip-build`, `--all` (every deployment in `app.json`).

A successful deploy creates the app `qualitizer` and uploads the version from `app.json` (`versionTag`). The CLI reports it as a draft and prints a link to open it, plus the sign, publish and activate commands.

For a pipeline, set `deployClientId`, put the client secret in the environment variable named by `deploySecretName` (use a valid variable name such as `QUALITIZER_DEPLOY_SECRET`), and run `npx @cognite/cli@latest apps deploy` without `--interactive`.

### 3. Open it

Open the link the CLI prints. A draft opens from this URL pattern:

```text
https://<org>.fusion.cognite.com/<project>/flows-apps/app/qualitizer?cluster=<cluster>.cognitedata.com&customAppVersion=<versionTag>&workspace=industrial-tools
```

### 4. Sign, publish and activate

A draft is opened with the link above (it carries `customAppVersion`). To make a version the one Fusion serves, run:

```bash
npx @cognite/cli@latest apps sign
npx @cognite/cli@latest apps publish .
npx @cognite/cli@latest apps activate
npx @cognite/cli@latest apps status .
```

`apps status` should show the version as **PUBLISHED** with valid signatures.

`apps sign` needs a registered signing key. Production projects also need Cognite certification (`apps submit`) before `apps publish`; a Dev status project needs only the developer signature. Key registration and certification are described in the [work package generator README](../work_package_generator/README.md#8-sign-certify-and-activate).

### Releasing a new version

While a version is still a draft you can change the code and deploy it again under the same `versionTag`. Once a version is published, do not change it: bump `versionTag` in `app.json`, then deploy, sign and publish again. A code change also needs a new certification before it can go to a production project.

### Access

`apps deploy` needs the `AppHosting:WRITE` capability. Without it the CLI stops at "Ensuring app exists" with `Missing capability: AppHosting:WRITE` (403).

The Foundation deployment pack grants App Hosting access scoped to the `qualitizer` app:

- admin and producer groups: `READ`, `WRITE`, `RUN`
- consumer group: `READ`, `RUN`

Add yourself to one of those groups, or grant `appHostingAcl` another way, before you deploy. Users who only open the app need `READ` and `RUN`.

The module is registered in `modules/packages.toml` in the Foundation deployment pack and in the Tools pack. The App Hosting grants above come from `cdf_project_foundation`, so if you install only the Tools pack, grant `appHostingAcl` for `externalIds: ["qualitizer"]` yourself.

### Run in standalone mode (with proxy)

For local development outside Fusion. Standalone mode uses a local proxy that injects client-credentials tokens.

#### 1) Start the proxy

```bash
npm run proxy
```

Proxy environment variables:

- `CDF_PROJECT` – CDF project URL name
- `IDP_TOKEN_URL` – OAuth token endpoint (client credentials)
- `IDP_CLIENT_ID`
- `IDP_CLIENT_SECRET`
- `IDP_SCOPES` – OAuth scopes, for example `https://<cluster>.cognitedata.com/.default`
- `CDF_URL` – CDF base URL, for example `https://<cluster>.cognitedata.com`
- `PORT` – proxy port (optional, default `4243`)

The proxy exits at start-up unless `CDF_PROJECT`, `CDF_URL`, `IDP_SCOPES`, `IDP_TOKEN_URL`, `IDP_CLIENT_ID` and `IDP_CLIENT_SECRET` are all set.

#### 2) Start the UI in standalone mode

```bash
npm run standalone
```

The UI runs on `http://localhost:4242` (no TLS/cert required).
To include internal (non-production) pages in standalone mode:

```bash
npm run standalone-internal
```

UI environment variables:

- `CDF_PROJECT` – CDF project URL name
- `CDF_PROXY_URL` – proxy base URL (e.g. `http://localhost:4243`)
- `CDF_BROWSER_URL` – Fusion UI base URL for transformation preview links (default `https://fusion.cognite.com`; e.g. `https://<org>.fusion.cognite.com`)

Note: the Vite config passes the following envs to the client (see `env.example`):

- `CDF_PROJECT`, `CDF_URL`, `IDP_TENANT_ID`, `IDP_CLIENT_ID`, `IDP_SCOPES`, `CDF_PROXY_URL`, `CDF_BROWSER_URL`

## Module Structure

```text
qualitizer/
├── app.json          # Flows app definition and deployment targets
├── manifest.json     # Content-security permissions for the app
├── module.toml       # Toolkit module metadata
├── auth/             # Placeholder Toolkit group
├── server/           # Local proxy for standalone mode (proxy.mjs)
├── src/              # React app (health checks, data catalog, transformations, permissions, processing, infield, deployment pack usage)
├── env.example       # Environment variables for standalone mode
└── package.json      # Scripts: deploy, standalone, proxy, build, test, lint
```

## Support

- [Cognite Flows documentation](https://docs.cognite.com/cdf/flows/guides/code-signing#upload-sign-and-publish-the-app) for signing, publishing and certification.
- Questions about this module: raise an issue in the [cognitedata/library](https://github.com/cognitedata/library) repository.
