# Install Event Relay

A small Python service that reads selected installation events from PostHog EU and forwards eligible events to Meta or X. Uses only the Python standard library, a single worker, and SQLite persistence.

This is a sanitized source snapshot of a OneKey-specific integration. Production credentials, deployment metadata, logs, databases and original Git history are excluded. OneKey's public app identifiers and event schema remain in the adapter; adapt these before using another app.

## What it does

- Reads `installReferralCaptured` and `installAttribution` with timestamp/UUID pagination and a 48-hour overlap for late arrivals.
- Converts fresh Android Install Referrer / iOS App Clip capture signals into Meta `MobileAppInstall` receipts. This path uses empty `user_data` and disables tracking flags.
- Keeps optional device-matching paths separately gated by explicit source-contract and consent checks.
- Deduplicates installations using HMAC and stores delivery state in SQLite.
- Treats timeouts, ambiguous responses and interrupted sends as unknown; it does not automatically retry them.

API receipt acceptance does **not** establish successful advertising attribution or suitability for campaign optimization. This adapter does not cover every direct store install. Validate real campaign attribution separately. The source-contract fields are this adapter's integration contract, not universal platform requirements. External API versions and payloads must be revalidated before enabling a new deployment.

## Run

Requires Python 3.12 (Docker image provided).

```sh
python3 -m unittest -q test_relay.py
python3 relay.py
```

Set environment variables in your shell or hosting provider before running. `.env.example` lists them; the service does not automatically load dotenv files.

Required: `POSTHOG_PROJECT_ID`, `RELAY_ADMIN_TOKEN`, `RELAY_ID_SALT`. Generate independent high-entropy values for the last two. Set a project-scoped PostHog query credential in `POSTHOG_API_KEY` to enable reads.

Meta requires `META_DATASET_ID` and `META_CONVERSIONS_TOKEN`; X requires `X_AD_ACCOUNT_ID` and `X_APP_CONVERSION_TOKEN`. All sending flags default to false. The basic Meta receipt path uses `META_MINIMAL_ENABLED`; matching paths use `META_SEND_ENABLED` / `X_SEND_ENABLED` plus `SOURCE_CONTRACT_VERIFIED` and valid source fields. Do not enable matching until its inputs have been verified.

`DATA_DIR` defaults to `/data`; use a writable local directory for local runs. `POLL_SECONDS` defaults to 300 with a minimum of 60. `PORT` defaults to 8080.

## Deployment and state

Dockerfile and Railway configuration are included. Use one replica and mount persistent storage at `/data`. Start with sending disabled, verify the adapter and configuration, then validate a controlled event before enabling continuous sending.

`GET /healthz` checks process availability only. `GET /status` requires `Authorization: Bearer <RELAY_ADMIN_TOKEN>` and exposes delivery counters, switches and polling state. Keep the service behind HTTPS.

Initial start timestamps are persisted; absent explicit start values, a fresh database starts at the current time rather than backfilling. Preserve the database and `RELAY_ID_SALT` across restarts. Never delete the volume to clear delivery status: that removes deduplication history. The optional `META_VERIFIED_PILOT_INSTALL_KEY` can seed one independently verified prior acceptance.

Publishing this repository does not deploy it or change any existing Railway service. Migrating an existing service to this snapshot requires setting the newly externalized account IDs while retaining its original volume, salt and credentials.

## Data handling and limits

Only selected event fields are read. Raw app instance IDs are used transiently to calculate HMAC deduplication keys; raw device-match data is not persisted or logged. SQLite does retain source event UUIDs, timestamps, platform names, HMAC keys and delivery states. Do not publish databases, logs or production environment exports.

The test suite uses synthetic events and mocked transport; it does not contact ad platforms or prove current live API compatibility.

## License

MIT. See LICENSE. No production credentials or operational data are included.
