# Penpot (local)

Self-hosted Penpot for UI/UX design. Version pinned to 2.20.0 in `.env`.

## Start

```sh
cd infra/penpot
docker compose -p penpot up -d
```

Open http://localhost:9010.

## Stop

```sh
cd infra/penpot
docker compose -p penpot down
```

## Status and logs

```sh
docker compose -p penpot ps
docker compose -p penpot logs -f penpot-backend
```

## Ports

| Port | Service |
| --- | --- |
| 9010 | Penpot frontend (host) |
| 8026 | Mailpit (host) |
| internal | backend, exporter, MCP, Postgres, Valkey, admin console |

Port 9001 is intentionally not used. It is already taken by Portainer Agent on this machine.

## First account

A local admin already exists:

- URL: http://localhost:9010
- Email: `admin@relia.local`
- Password: see `/home/engineer/.penpot-local-credentials` (mode 600, outside the repo)

Team `Relia`, project `Web Trader`, and file `Relia Web Trader v1` are created.

Registration stays open and email verification is disabled. To add another user, sign up in the
UI, or create a profile from the backend:

```sh
docker compose -p penpot exec penpot-backend python3 manage.py create-profile
```

## Secrets

`.env` holds `PENPOT_VERSION` and a generated `PENPOT_SECRET_KEY`. It is ignored by git. Do not
commit it, paste it into docs, or reuse it outside this local instance.

## MCP (optional)

The local MCP server is currently running on `http://localhost:4401/mcp`. If it stops, start it
again and leave it running:

```sh
/home/engineer/.local/bin/penpot-mcp
```

Then:

1. In Penpot: **Your account → Integrations → MCP Server**, enable it, generate a key.
2. Open the design file, go to **Plugins → Load from URL**, and load
   `http://localhost:4400/manifest.json`.
3. Run the plugin and click **Connect to MCP server**. Keep the Penpot tab open.
4. Kilo already has a `penpot` entry at `http://localhost:4401/mcp` using `mcp-remote`.

The local MCP setup is an accelerator. Design work is not blocked if MCP is unavailable; use the
Penpot UI directly.

## After a reboot

```sh
cd infra/penpot && docker compose -p penpot up -d
/home/engineer/.local/bin/penpot-mcp
```

## Data

Named Docker volumes store Postgres and assets. Back them up with Docker volume procedures before
upgrading. See the official guide:
https://help.penpot.app/technical-guide/getting-started/docker/

## Upgrade

Pin a version, pull, and recreate. Upgrade in small steps, never across distant versions. The
official compose file is the reference; this copy only changes the host port, public URI, mailpit
port, and secret handling.
