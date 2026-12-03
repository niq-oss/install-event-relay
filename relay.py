"""PostHog install relay. No raw event properties or identifiers are persisted/logged.

X protocol: https://docs.x.com/x-ads-api/measurement/app-conversions
Meta mapping follows Meta's official AppEventsConversionsAPITransformer and
ExtendedDeviceInfo. Network acceptance still requires real installation validation.
"""
import datetime as dt
import hashlib
import hmac
import ipaddress
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

UTC = dt.timezone.utc
PLATFORMS = {"android-googlePlay": ("ANDROID", "so.onekey.app.wallet"),
             "ios-phone": ("IOS", "1609559473")}
TERMINAL = {"accepted", "unknown", "rejected", "sending"}


def now():
    return dt.datetime.now(UTC)


def parse_time(value):
    result = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if result.tzinfo is None:
        result = result.replace(tzinfo=UTC)
    return result.astimezone(UTC)


def stamp(value):
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def request_json(url, body, headers):
    """Do not propagate remote bodies, URLs, or tokens into logs/exceptions."""
    request = urllib.request.Request(url, json.dumps(body).encode(),
                                     {"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(request, timeout=45) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        # Error bodies may echo input identifiers. Discard them.
        return exc.code, {}


class Config:
    def __init__(self):
        self.data_dir = Path(os.environ.get("DATA_DIR", "/data"))
        self.posthog_key = os.environ.get("POSTHOG_API_KEY", "")
        self.x_token = os.environ.get("X_APP_CONVERSION_TOKEN", "")
        self.meta_token = os.environ.get("META_CONVERSIONS_TOKEN", "")
        self.admin_token = os.environ.get("RELAY_ADMIN_TOKEN", "")
        self.salt = os.environ.get("RELAY_ID_SALT", "")
        self.send_x = os.environ.get("X_SEND_ENABLED", "false") == "true"
        self.send_meta = os.environ.get("META_SEND_ENABLED", "false") == "true"
        self.send_meta_minimal = os.environ.get("META_MINIMAL_ENABLED", "false") == "true"
        self.meta_minimal_start = os.environ.get("META_MINIMAL_START_AT", "")
        self.meta_verified_pilot_key = os.environ.get("META_VERIFIED_PILOT_INSTALL_KEY", "")
        # Explicit verification gate for the proposed source contract, not assumed.
        self.contract_verified = os.environ.get("SOURCE_CONTRACT_VERIFIED", "false") == "true"
        self.interval = max(60, int(os.environ.get("POLL_SECONDS", "300")))
        self.start = os.environ.get("RELAY_START_AT", "")
        self.project = os.environ.get("POSTHOG_PROJECT_ID", "")
        self.meta_dataset = os.environ.get("META_DATASET_ID", "")
        self.x_account = os.environ.get("X_AD_ACCOUNT_ID", "")
        for value in (self.project, self.meta_dataset, self.x_account):
            if value and not re.fullmatch(r"[A-Za-z0-9_-]+", value):
                raise ValueError("invalid_account_id")
        if not self.project:
            raise ValueError("POSTHOG_PROJECT_ID required")
        if (self.send_meta or self.send_meta_minimal) and not self.meta_dataset:
            raise ValueError("META_DATASET_ID required")
        if self.send_x and not self.x_account:
            raise ValueError("X_AD_ACCOUNT_ID required")
        self.batch = 500


class Store:
    def __init__(self, path):
        self.path = str(path)
        with self.connect() as db:
            db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events(
                uuid TEXT PRIMARY KEY, occurred_at TEXT NOT NULL, platform TEXT NOT NULL,
                first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
                source_event TEXT NOT NULL DEFAULT 'installAttribution');
            CREATE TABLE IF NOT EXISTS deliveries(
                delivery_key TEXT NOT NULL, target TEXT NOT NULL,
                state TEXT NOT NULL, reasons TEXT NOT NULL, updated_at TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(delivery_key,target));
            """)
            if 'source_event' not in {row[1] for row in db.execute('PRAGMA table_info(events)')}:
                db.execute("ALTER TABLE events ADD COLUMN source_event TEXT NOT NULL DEFAULT 'installAttribution'")
            # A process may have died after network send but before committing result.
            db.execute("UPDATE deliveries SET state='unknown', reasons='[\"process_restarted_during_send\"]' WHERE state='sending'")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        return db

    def get(self, key):
        with self.connect() as db:
            row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row[0] if row else None

    def set(self, key, value):
        with self.connect() as db:
            db.execute("INSERT OR REPLACE INTO meta VALUES (?,?)", (key, str(value)))

    def observe(self, event_id, occurred, platform, source_event='installAttribution'):
        with self.connect() as db:
            db.execute("INSERT INTO events VALUES (?,?,?,?,?,?) ON CONFLICT(uuid) DO UPDATE SET last_seen=excluded.last_seen",
                       (event_id, occurred, platform, stamp(now()), stamp(now()), source_event))

    def delivery(self, key, target):
        with self.connect() as db:
            return db.execute("SELECT * FROM deliveries WHERE delivery_key=? AND target=?", (key, target)).fetchone()

    def record(self, key, target, state, reasons):
        with self.connect() as db:
            db.execute("""INSERT INTO deliveries VALUES (?,?,?,?,?,0)
                ON CONFLICT(delivery_key,target) DO UPDATE SET
                state=excluded.state,reasons=excluded.reasons,updated_at=excluded.updated_at""",
                       (key, target, state, json.dumps(sorted(set(reasons))), stamp(now())))

    def claim(self, key, target):
        with self.connect() as db:
            result = db.execute("""UPDATE deliveries SET state='sending', attempts=attempts+1,
                updated_at=? WHERE delivery_key=? AND target=? AND state='ready'""",
                                (stamp(now()), key, target))
            return result.rowcount == 1

    def stats(self):
        with self.connect() as db:
            groups = [dict(row) for row in db.execute(
                "SELECT target,state,reasons,count(*) AS count FROM deliveries GROUP BY target,state,reasons")]
            total = db.execute("SELECT count(*) FROM events").fetchone()[0]
            sources = {row[0]: row[1] for row in db.execute('SELECT source_event,count(*) FROM events GROUP BY source_event')}
        return {"source_records": total, "deliveries": groups,
                "source_event_counts": sources,
                "last_poll_at": self.get("last_poll_at"),
                "last_success_at": self.get("last_success_at"),
                "last_error": self.get("last_error"),
                "read_through": self.get("watermark"),
                "start_at": self.get("start_at")}


def validate(row, cfg, current):
    reasons = []
    platform = row["platform"]
    data = row.get("forwarding")
    if not isinstance(data, dict):
        data = {}
    if platform not in PLATFORMS:
        reasons.append("unsupported_platform")
    if not cfg.contract_verified:
        reasons.append("source_contract_unverified")
    if data.get("version") != 1:
        reasons.append("missing_forwarding_contract_v1")
    if data.get("first_install_verified") is not True:
        reasons.append("first_install_not_verified")
    installation = data.get("installation_id")
    if not isinstance(installation, str) or not 8 <= len(installation) <= 200:
        reasons.append("missing_stable_installation_id")
    consent = data.get("consent", {})
    if not isinstance(consent, dict):
        consent = {}
    if consent.get("ads_measurement_allowed") is not True:
        reasons.append("ads_measurement_permission_not_verified")
    if not isinstance(consent.get("source"), str) or not consent.get("source"):
        reasons.append("missing_permission_source")
    if consent.get("limit_ad_tracking") is not False:
        reasons.append("tracking_preference_not_verified")
    if platform == "ios-phone" and consent.get("att_status") != "authorized":
        reasons.append("ios_att_not_authorized")
    try:
        event_at = parse_time(row["timestamp"])
        if event_at > current + dt.timedelta(minutes=5) or current - event_at > dt.timedelta(hours=24):
            reasons.append("event_outside_relay_24h_window")
    except (ValueError, TypeError):
        reasons.append("invalid_event_time")
    match = data.get("match", {})
    if not isinstance(match, dict):
        match = {}
    identifiers = []
    ad_id = match.get("advertising_id")
    expected = "idfa" if platform == "ios-phone" else "aaid"
    if isinstance(ad_id, str) and match.get("advertising_id_type") == expected:
        try:
            parsed = uuid.UUID(ad_id)
            if parsed.int:
                identifiers.append({"device_id": str(parsed)})
        except ValueError:
            pass
    # Permit only explicit event-time device provenance. Never use server IP/UA.
    if match.get("ip_ua_source") == "device_at_event":
        try:
            ip = ipaddress.ip_address(match.get("ip_address", ""))
            ua = match.get("user_agent", "")
            if ip.is_global and isinstance(ua, str) and 10 <= len(ua) <= 1024:
                identifiers.append({"ip_address": str(ip), "user_agent": ua})
        except ValueError:
            pass
    if not identifiers:
        reasons.append("missing_permitted_device_match")
    return reasons, identifiers, installation


def meta_install_payload(row, identifiers, event_id):
    """Build matching payload; the anonymous receipt path is separate below."""
    data = row.get("forwarding") or {}
    consent = data.get("consent", {}) if isinstance(data, dict) else {}
    if not isinstance(consent, dict):
        consent = {}
    reasons = []
    if consent.get("application_tracking_enabled") is not True:
        reasons.append("meta_application_tracking_permission_not_verified")
    metadata = row.get("app_metadata") or {}
    if not isinstance(metadata, dict):
        metadata = {}
    version = str(metadata.get("version") or "")
    build = str(metadata.get("build") or "")
    os_version = str(metadata.get("os_version") or "")
    if not re.fullmatch(r"[A-Za-z0-9.+_-]{1,40}", version) or not re.fullmatch(r"[0-9]{1,20}", build):
        reasons.append("missing_meta_app_metadata")
    if not re.fullmatch(r"[A-Za-z0-9.+_-]{1,40}", os_version):
        reasons.append("missing_meta_os_version")
    ios = row["platform"] == "ios-phone"
    # Meta's live endpoint rejects null positions. Use its native SDK's unknown
    # strings and -1 disk sentinels, not fabricated measurements.
    extinfo = [''] * 16
    extinfo[:4] = ["i2" if ios else "a2", "so.onekey.wallet" if ios else "so.onekey.app.wallet", build, version]
    extinfo[4] = os_version
    model = metadata.get('model')
    extinfo[5] = model if isinstance(model,str) and len(model) <= 100 else ''
    extinfo[13:15] = [-1, -1]
    user_data = {}
    for identifier in identifiers:
        if "device_id" in identifier:
            user_data["madid"] = identifier["device_id"]
        if "ip_address" in identifier and "user_agent" in identifier:
            user_data["client_ip_address"] = identifier["ip_address"]
            user_data["client_user_agent"] = identifier["user_agent"]
    # Both tracking flags are checked against actual permissions before sending.
    payload = {"data": [{"event_name": "MobileAppInstall", "action_source": "app",
               "event_time": int(parse_time(row["timestamp"]).timestamp()),
               "event_id": event_id, "user_data": user_data,
               "app_data": {"advertiser_tracking_enabled": True,
                            "application_tracking_enabled": True, "extinfo": extinfo}}]}
    return payload, reasons


def minimal_meta_install_payload(row, event_id, start, current):
    """Real existing fresh-install witness; no advertising/customer identifiers.

    False flags actively disable tracking for this submission. They are not an
    inference that the user denied ATT, nor an assertion of user permission.
    Live verification: HTTP 200 / events_received=1 with empty user_data.
    """
    reasons = []
    expected_source = {'android-googlePlay': 'androidInstallReferrer', 'ios-phone': 'iosAppClip'}
    if (row.get('source_event') != 'installReferralCaptured'
            or row.get('capture_source') != expected_source.get(row.get('platform'))
            or row.get('platform') not in expected_source):
        reasons.append('not_existing_fresh_install_capture')
    try:
        occurred = parse_time(row['timestamp'])
        if occurred < parse_time(start):
            reasons.append('before_minimal_forwarding_start')
        if occurred > current + dt.timedelta(minutes=5) or current-occurred > dt.timedelta(hours=24):
            reasons.append('event_outside_relay_24h_window')
    except (ValueError,TypeError):
        reasons.append('invalid_event_time')
    try:
        if not uuid.UUID(row.get('instance_id','')).int:
            raise ValueError()
    except (ValueError, TypeError, AttributeError):
        reasons.append('missing_existing_app_instance')
    data = row.get('forwarding') or {}
    consent = data.get('consent',{}) if isinstance(data,dict) else {}
    if isinstance(consent,dict) and consent.get('event_collection_allowed') is False:
        reasons.append('event_collection_explicitly_disabled')
    if 'invalid_event_time' in reasons:
        return None, reasons
    # Reuse whitelist/metadata formatting without requiring opt-in matching fields.
    payload, matching_reasons = meta_install_payload(row, [], event_id)
    reasons.extend(r for r in matching_reasons if r != 'meta_application_tracking_permission_not_verified')
    payload['data'][0]['app_data']['advertiser_tracking_enabled'] = False
    payload['data'][0]['app_data']['application_tracking_enabled'] = False
    return payload, reasons


class Relay:
    def __init__(self, cfg, transport=request_json):
        self.cfg, self.transport = cfg, transport
        cfg.data_dir.mkdir(parents=True, exist_ok=True)
        if not cfg.salt or not cfg.admin_token:
            raise ValueError("RELAY_ID_SALT and RELAY_ADMIN_TOKEN required")
        self.store = Store(cfg.data_dir / "relay.sqlite3")
        if not self.store.get("start_at"):
            self.store.set("start_at", stamp(parse_time(cfg.start) if cfg.start else now()))
        if not self.store.get('meta_minimal_start'):
            self.store.set('meta_minimal_start', stamp(parse_time(cfg.meta_minimal_start) if cfg.meta_minimal_start else now()))
        # Import one independently verified real pilot acceptance to avoid sending
        # that installation again when enabling the continuous worker.
        pilot_key = cfg.meta_verified_pilot_key
        if re.fullmatch(r'[a-f0-9]{64}', pilot_key) and not self.store.delivery(pilot_key,'meta'):
            self.store.record(pilot_key,'meta','accepted',['verified_prior_minimal_submission'])
        self.lock = threading.Lock()

    def key(self, value):
        return hmac.new(self.cfg.salt.encode(), value.encode(), hashlib.sha256).hexdigest()

    def process(self, row):
        event_id = str(uuid.UUID(row["uuid"]))
        source_event = row.get('source_event','installAttribution')
        self.store.observe(event_id, row["timestamp"], row["platform"], source_event)
        if source_event == 'installReferralCaptured':
            self.process_minimal_meta(row)
            return
        reasons, identifiers, installation = validate(row, self.cfg, now())
        # A real stable installation ID dedupes distinct upstream UUIDs too.
        identity = "install:" + row["platform"] + ":" + installation if isinstance(installation, str) and 8 <= len(installation) <= 200 else "event:" + event_id
        key = self.key(identity)
        for target in ("x", "meta"):
            previous = self.store.delivery(key, target)
            if previous and previous["state"] in TERMINAL:
                continue
            blockers = list(reasons)
            if target == "meta":
                # Do not build payloads with invalid timestamps; common validation
                # already blocks them, and one malformed row must not stop a scan.
                if "invalid_event_time" not in blockers:
                    payload, meta_reasons = meta_install_payload(row, identifiers, key)
                    blockers.extend(meta_reasons)
                if not self.cfg.send_meta:
                    blockers.append("meta_send_disabled")
                if not self.cfg.meta_token:
                    blockers.append("meta_token_not_configured")
            elif not self.cfg.send_x:
                blockers.append("x_send_disabled")
            elif not self.cfg.x_token:
                blockers.append("x_token_not_configured")
            if blockers:
                self.store.record(key, target, "blocked", blockers)
                continue
            self.store.record(key, target, "ready", [])
            if not self.store.claim(key, target):
                continue
            if target == "x":
                os_type, app_id = PLATFORMS[row["platform"]]
                payload = {"conversions": [{"app_id": app_id, "os_type": os_type,
                           "event_name": "INSTALL",
                           "conversion_timestamp": int(parse_time(row["timestamp"]).timestamp() * 1000),
                           "identifiers": identifiers, "limit_ad_tracking": False}]}
                url = f"https://ads-api.x.com/12/accounts/{self.cfg.x_account}/measurement/app_conversions"
                headers = {"X-App-Conversion-Token": self.cfg.x_token}
                acceptance_field = "conversions_processed"
            else:
                url = f"https://graph.facebook.com/v25.0/{self.cfg.meta_dataset}/events"
                headers = {"Authorization": "Bearer " + self.cfg.meta_token}
                acceptance_field = "events_received"
            # No retries on ambiguous outcomes. X does not expose event-id dedupe.
            try:
                code, body = self.transport(url, payload, headers)
                response_data = body.get("data", {}) if target == "x" else body
                if code == 200 and response_data.get(acceptance_field) == 1 and not body.get("error"):
                    self.store.record(key, target, "accepted", [])
                elif 400 <= code < 500 and code != 408:
                    self.store.record(key, target, "rejected", ["http_" + str(code)])
                else:
                    self.store.record(key, target, "unknown", ["ambiguous_response_" + str(code)])
            except Exception:
                self.store.record(key, target, "unknown", ["transport_outcome_unknown"])

    def process_minimal_meta(self,row):
        instance = row.get('instance_id')
        identity = 'install:' + row['platform'] + ':' + instance if isinstance(instance,str) and instance else 'event:' + row['uuid']
        key = self.key(identity)
        previous = self.store.delivery(key,'meta')
        if previous and previous['state'] in TERMINAL:
            return
        payload, blockers = minimal_meta_install_payload(row,key,self.store.get('meta_minimal_start'),now())
        if not self.cfg.send_meta_minimal:
            blockers.append('meta_minimal_send_disabled')
        if not self.cfg.meta_token:
            blockers.append('meta_token_not_configured')
        if blockers:
            self.store.record(key,'meta','blocked',blockers)
            return
        self.store.record(key,'meta','ready',[])
        if not self.store.claim(key,'meta'):
            return
        try:
            code, body = self.transport(f"https://graph.facebook.com/v25.0/{self.cfg.meta_dataset}/events",
                payload, {'Authorization':'Bearer '+self.cfg.meta_token})
            if code == 200 and body.get('events_received') == 1 and not body.get('error'):
                self.store.record(key,'meta','accepted',['minimal_install_receipt_only'])
            elif 400 <= code < 500 and code != 408:
                self.store.record(key,'meta','rejected',['http_'+str(code)])
            else:
                self.store.record(key,'meta','unknown',['ambiguous_response_'+str(code)])
        except Exception:
            self.store.record(key,'meta','unknown',['transport_outcome_unknown'])

    def query(self, lower, upper, cursor):
        # Select only required fields; distinct_id is used transiently for HMAC dedupe.
        # Timestamp + UUID keyset paging avoids OFFSET drift and same-time loss.
        clause = ""
        if cursor:
            t, uid = cursor
            clause = f" AND (timestamp > toDateTime64('{stamp(t)}', 6) OR (timestamp = toDateTime64('{stamp(t)}', 6) AND toString(uuid) > '{uuid.UUID(uid)}'))"
        query = f"""SELECT toString(uuid), timestamp, properties.platform,
            properties.ad_forwarding, properties.appVersion, properties.appBuildNumber,
            properties.osVersion, properties.model, event, properties.source, distinct_id
            FROM events WHERE event IN ('installAttribution','installReferralCaptured')
            AND timestamp >= toDateTime64('{stamp(lower)}', 6)
            AND timestamp < toDateTime64('{stamp(upper)}', 6)
            {clause} ORDER BY timestamp ASC, toString(uuid) ASC LIMIT {self.cfg.batch}"""
        code, body = self.transport(
            f"https://eu.posthog.com/api/projects/{self.cfg.project}/query/",
            {"query": {"kind": "HogQLQuery", "query": query}, "name": "OneKey install relay incremental read"},
            {"Authorization": "Bearer " + self.cfg.posthog_key})
        if code != 200 or not isinstance(body.get("results"), list):
            raise ValueError("posthog_query_http_" + str(code))
        if body.get("hasMore") or body.get("error"):
            raise ValueError("posthog_incomplete_query")
        rows = []
        for uid, timestamp, platform, data, version, build, os_version, model, event_name, source, instance in body["results"]:
            if isinstance(data, str):
                try:
                    data = json.loads(data)
                except ValueError:
                    data = None
            rows.append({"uuid": str(uuid.UUID(uid)), "timestamp": stamp(parse_time(timestamp)),
                         "platform": platform or "unknown", "forwarding": data,
                         "app_metadata": {"version": version, "build": build,'os_version':os_version,'model':model},
                         'source_event':event_name,'capture_source':source,'instance_id':instance})
        return rows

    def poll(self):
        if not self.lock.acquire(blocking=False):
            return
        try:
            self.store.set("last_poll_at", stamp(now()))
            if not self.cfg.posthog_key:
                self.store.set("last_error", "posthog_read_key_not_configured")
                return
            start = parse_time(self.store.get("start_at"))
            previous = self.store.get("watermark")
            # Rolling 48h overlap picks up late ingestion, clamped at explicit start.
            lower = max(start, parse_time(previous) - dt.timedelta(hours=48)) if previous else start
            upper = now() - dt.timedelta(minutes=2)
            cursor = None
            if lower >= upper:
                return
            while True:
                rows = self.query(lower, upper, cursor)
                for row in rows:
                    self.process(row)
                if len(rows) < self.cfg.batch:
                    break
                last = rows[-1]
                next_cursor = (parse_time(last["timestamp"]), last["uuid"])
                if cursor and next_cursor <= cursor:
                    raise ValueError("non_advancing_posthog_cursor")
                cursor = next_cursor
            # Only complete scans advance watermark. Replayed UUIDs stay deduped.
            self.store.set("watermark", stamp(upper))
            self.store.set("last_success_at", stamp(now()))
            self.store.set("last_error", "")
        except Exception as exc:
            # Only our own fixed error codes may reach status/logs.
            safe = str(exc) if isinstance(exc, ValueError) and re.fullmatch(r"[a-z0-9_]+", str(exc)) else "poll_failed"
            self.store.set("last_error", safe)
            print(json.dumps({"event": "poll_failed", "code": safe}), flush=True)
        finally:
            self.lock.release()

    def status(self):
        mode = 'minimal_meta_forwarding' if self.cfg.send_meta_minimal else ('gated_forwarding' if self.cfg.send_x or self.cfg.send_meta else 'observe_only')
        return {"mode": mode,
                "posthog_configured": bool(self.cfg.posthog_key),
                "source_contract_verified": self.cfg.contract_verified,
                "x_send_enabled": self.cfg.send_x,
                "x_token_configured": bool(self.cfg.x_token),
                "meta_send_enabled": self.cfg.send_meta,
                'meta_minimal_send_enabled': self.cfg.send_meta_minimal,
                'meta_minimal_start_at': self.store.get('meta_minimal_start'),
                "meta_token_configured": bool(self.cfg.meta_token),
                "meta_event_mapping": "MobileAppInstall",
                **self.store.stats()}


def main():
    os.umask(0o077)
    relay = Relay(Config())

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/healthz":
                body, code = {"ok": True, "service": "onekey-install-relay"}, 200
            elif self.path == "/status":
                supplied = self.headers.get("Authorization", "")
                if not hmac.compare_digest(supplied, "Bearer " + relay.cfg.admin_token):
                    body, code = {"error": "unauthorized"}, 401
                else:
                    body, code = relay.status(), 200
            else:
                body, code = {"error": "not_found"}, 404
            content = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *args):
            pass

    def worker():
        while True:
            relay.poll()
            print(json.dumps({"event": "poll_cycle", "source_records": relay.store.stats()["source_records"],
                              "error": relay.store.get("last_error")}), flush=True)
            time.sleep(relay.cfg.interval)

    threading.Thread(target=worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8080"))), Handler).serve_forever()


if __name__ == "__main__":
    main()
