# Multi-owner storage

ObserveFlow can run in two storage modes.

## Compat mode (default for existing installs)

When `storage.control.mongodb.database` is a fixed name (for example `observeflow` or `observeflow_dev`) and `database_template` is unset, the service uses a single shared MongoDB database for the control plane and telemetry. Behaviour matches earlier releases: one installation, users and orgs in that database, `signup.mode` is ignored.

## Multi-owner mode

When `storage.control.mongodb.database_template` contains `{owner_id}` (for example `{owner_id}_dev`), the service uses:

1. **Platform database** (`storage.platform`, default name `observeflow_platform`)
   - Central `users`, `sessions`, `tokens`
   - `owner_installations` (permanent `owner_user_id` → `database_name`)
   - `api_key_routes` and `invitation_routes` for request routing
2. **Per-owner databases** named from the template at owner signup (stored permanently on `owner_installations` so later template changes do not rename live DBs)
   - Full control plane (installation, orgs, members, projects, keys, alerts, …)
   - Telemetry (`events`, `spans`, `metrics`)
   - `{owner_id}` is substituted with the owner UUID **without hyphens** so names stay within MongoDB Atlas’s 38-byte database-name limit (e.g. `{owner_id}_dev` → 36 bytes)

### Signup

- **Owner signup** (`POST /api/v1/setup`): creates a platform user, an `owner_installations` row, provisions `{owner_id}…`, and bootstraps the first org. Gated by `signup.mode`:
  - `single` (default): only the first owner may register
  - `multiple`: additional owners may register
- **Member signup**: invitation only (unless that owner later enables `public_signup` on their installation). Invited users are stored on the platform and as shadow users in the owner DB for membership FKs.

### Login and ingest

- Login authenticates against the platform `users` collection, then binds the session to `owner_id`.
- Management APIs use the owner-scoped control store.
- Ingest resolves `api_key_routes[hash] → owner_id`, then reads/writes that owner’s databases.

### Migrating from `observeflow_dev`

1. Keep running in compat mode, or
2. Export the existing install’s first admin user ID, create platform records, rename/copy the database to `{owner_id}_dev`, and switch config to `database_template`.

A one-shot migrate command can be added later; until then, treat multi-owner as the path for new installs.
