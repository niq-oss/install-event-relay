import datetime as dt
import json
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace

from relay import Relay, Store, meta_install_payload, now, stamp, validate


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.cfg = SimpleNamespace(data_dir=Path(self.temp.name), salt="test-salt",
            admin_token="test-admin", start=stamp(now()-dt.timedelta(hours=1)),
            posthog_key="test-posthog", x_token="test-x", send_x=True,
            meta_token="test-meta", send_meta=False, send_meta_minimal=False,
            meta_minimal_start=stamp(now()-dt.timedelta(hours=1)), meta_verified_pilot_key='',
            contract_verified=True, batch=2, project="123", meta_dataset="456", x_account="test-account")
        self.calls = []

    def tearDown(self):
        self.temp.cleanup()

    def transport(self, url, body, headers):
        self.calls.append((url, body, headers))
        return 200, {"data": {"conversions_processed": 1}}

    def row(self, ios=False):
        return {"uuid": str(uuid.uuid4()), "timestamp": stamp(now()-dt.timedelta(minutes=3)),
            "platform": "ios-phone" if ios else "android-googlePlay",
            "app_metadata": {"version": "5.15.0", "build": "2026111101",'os_version':'14','model':'TestDevice'},
            "forwarding": {"version": 1, "first_install_verified": True,
                "installation_id": "a-real-installation-123",
                "consent": {"ads_measurement_allowed": True, "source": "test-consent-record",
                    "limit_ad_tracking": False, "att_status": "authorized",
                    "application_tracking_enabled": True},
                "match": {"advertising_id": "38400000-8cf0-11bd-b23e-10b96e40000d",
                    "advertising_id_type": "idfa" if ios else "aaid"},
                "wallet_address": "must-not-send"}}

    def test_legacy_records_never_send(self):
        r=Relay(self.cfg, self.transport)
        row=self.row(); row["forwarding"]=None
        r.process(row)
        self.assertEqual(self.calls, [])
        self.assertIn("missing_permitted_device_match", json.dumps(r.status()))

    def test_whitelist_and_same_install_distinct_uuid_dedup_across_restart(self):
        r=Relay(self.cfg, self.transport); row=self.row(); r.process(row)
        r=Relay(self.cfg, self.transport); row["uuid"]=str(uuid.uuid4()); r.process(row)
        self.assertEqual(len(self.calls), 1)
        payload=self.calls[0][1]
        self.assertEqual(payload["conversions"][0]["event_name"], "INSTALL")
        self.assertNotIn("must-not-send", json.dumps(payload))
        dbbytes=Path(self.temp.name, "relay.sqlite3").read_bytes()
        self.assertNotIn(b"38400000", dbbytes)
        self.assertNotIn(b"a-real-installation-123", dbbytes)
        self.assertEqual(r.status()["source_records"], 2)

    def test_ios_att_denied_cannot_fall_back_to_ip(self):
        row=self.row(ios=True)
        row["forwarding"]["consent"]["att_status"]="denied"
        row["forwarding"]["match"].update(ip_address="8.8.8.8", user_agent="Mozilla/5.0 real device", ip_ua_source="device_at_event")
        r=Relay(self.cfg, self.transport); r.process(row)
        self.assertEqual(self.calls, [])
        self.assertIn("ios_att_not_authorized", json.dumps(r.status()))

    def test_bool_strings_do_not_grant_permission(self):
        row=self.row(); row["forwarding"]["consent"]["ads_measurement_allowed"]="true"
        r=Relay(self.cfg, self.transport); r.process(row)
        self.assertEqual(self.calls, [])

    def test_internal_device_id_not_advertising_id(self):
        row=self.row(); row["forwarding"]["match"]["advertising_id_type"]="idfv"
        self.assertIn("missing_permitted_device_match", validate(row,self.cfg,now())[0])

    def test_no_server_ip_substitution(self):
        row=self.row(); row["forwarding"]["match"]={"ip_address":"8.8.8.8", "user_agent":"Mozilla/5.0 server"}
        self.assertIn("missing_permitted_device_match", validate(row,self.cfg,now())[0])

    def test_same_object_ip_ua(self):
        row=self.row(); row["forwarding"]["match"]={"ip_address":"8.8.8.8", "user_agent":"Mozilla/5.0 device", "ip_ua_source":"device_at_event"}
        r=Relay(self.cfg,self.transport); r.process(row)
        match=self.calls[0][1]["conversions"][0]["identifiers"]
        self.assertEqual(set(match[0]), {"ip_address", "user_agent"})

    def test_timeout_or_crash_is_unknown_and_not_retried(self):
        def fail(*args):
            self.calls.append(1); raise TimeoutError("private-value")
        r=Relay(self.cfg,fail); row=self.row(); r.process(row); r.process(row)
        self.assertEqual(len(self.calls),1)
        self.assertIn('unknown',json.dumps(r.status()))
        self.assertNotIn('private-value',json.dumps(r.status()))
        key=r.key("install:"+row["platform"]+":"+row["forwarding"]["installation_id"])
        r.store.record(key,"x","sending",[])
        restarted=Relay(self.cfg, self.transport); restarted.process(row)
        self.assertEqual(len(self.calls),1)
        self.assertEqual(restarted.store.delivery(key,"x")["state"],"unknown")

    def test_partial_or_5xx_not_accepted_or_retried(self):
        for code,body in [(200,{"data":{"conversions_processed":0}}),(503,{})]:
            with self.subTest(code=code):
                r=Relay(self.cfg,lambda *args:(code,body)); row=self.row()
                row["forwarding"]["installation_id"]=str(uuid.uuid4()); r.process(row)
                self.assertIn('unknown',json.dumps(r.status()))

    def test_disabled_send_and_unverified_contract(self):
        self.cfg.send_x=False; self.cfg.contract_verified=False
        r=Relay(self.cfg,self.transport); r.process(self.row())
        self.assertEqual(self.calls,[])
        self.assertIn('source_contract_unverified',json.dumps(r.status()))

    def test_old_install_not_forwarded(self):
        row=self.row(); row['timestamp']=stamp(now()-dt.timedelta(days=3))
        r=Relay(self.cfg,self.transport); r.process(row)
        self.assertEqual(self.calls,[])

    def test_blocked_row_can_be_rechecked_after_fields_added(self):
        r=Relay(self.cfg,self.transport); row=self.row(); orig=row['forwarding']; row['forwarding']=None
        r.process(row); row['forwarding']=orig; r.process(row); r.process(row)
        self.assertEqual(len(self.calls),1)

    def test_keyset_paging_same_timestamp_and_late_overlap(self):
        r=Relay(self.cfg,self.transport)
        rows=[self.row() for _ in range(3)]
        for row in rows: row['timestamp']=rows[0]['timestamp']; row['forwarding']=None
        rows.sort(key=lambda row:row['uuid'])
        cursors=[]
        def query(lower, upper, cursor):
            cursors.append(cursor)
            return rows[:2] if cursor is None else rows[2:]
        r.query=query; r.poll()
        self.assertEqual(r.status()['source_records'],3)
        self.assertEqual(cursors[1][1],rows[1]['uuid'])
        r.poll(); self.assertEqual(r.status()['source_records'],3)
        self.assertEqual(cursors[2],None)

    def test_failure_does_not_advance_watermark(self):
        r=Relay(self.cfg,self.transport)
        def fail(*args): raise TimeoutError('secret')
        r.query=fail; r.poll()
        self.assertIsNone(r.store.get('watermark'))
        self.assertEqual(r.store.get('last_error'),'poll_failed')

    def test_fresh_start_does_not_backfill(self):
        self.cfg.start=''; r=Relay(self.cfg,self.transport)
        self.assertLess(abs((now()-__import__('relay').parse_time(r.store.get('start_at'))).total_seconds()),3)

    def test_meta_official_install_mapping_and_whitelist(self):
        row=self.row(ios=True)
        identifiers=validate(row,self.cfg,now())[1]
        payload, reasons=meta_install_payload(row,identifiers,'dedupe-key')
        self.assertEqual(reasons,[])
        event=payload['data'][0]
        self.assertEqual(event['event_name'],'MobileAppInstall')
        self.assertEqual(event['action_source'],'app')
        self.assertEqual(event['user_data']['madid'],identifiers[0]['device_id'])
        self.assertLess(event['event_time'],10**11) # seconds, not X milliseconds
        self.assertEqual(event['app_data']['extinfo'][:4],['i2','so.onekey.wallet','2026111101','5.15.0'])
        self.assertEqual(len(event['app_data']['extinfo']),16)
        self.assertEqual(event['app_data']['extinfo'][4:6],['14','TestDevice'])
        self.assertEqual(event['app_data']['extinfo'][13:15],[-1,-1])
        self.assertNotIn(None,event['app_data']['extinfo'])
        self.assertNotIn('wallet_address',json.dumps(payload))
        self.assertNotIn('must-not-send',json.dumps(payload))

    def test_platform_delivery_states_and_install_dedupe_independent(self):
        self.cfg.send_meta=True
        def accept(url,body,headers):
            self.calls.append((url,body,headers))
            return (200,{'events_received':1}) if 'facebook' in url else (200,{'data':{'conversions_processed':1}})
        r=Relay(self.cfg,accept); row=self.row(); r.process(row)
        row['uuid']=str(uuid.uuid4()); r.process(row)
        self.assertEqual(len(self.calls),2)
        self.assertEqual({x['target'] for x in r.status()['deliveries'] if x['state']=='accepted'}, {'x','meta'})
        self.assertTrue(self.calls[1][0].endswith('/456/events'))
        self.assertIn('Authorization',self.calls[1][2])
        self.assertNotIn('test-meta',self.calls[1][0])

    def test_meta_requires_actual_application_tracking_permission(self):
        self.cfg.send_meta=True
        row=self.row(); del row['forwarding']['consent']['application_tracking_enabled']
        r=Relay(self.cfg,self.transport); r.process(row)
        self.assertEqual(len(self.calls),1)
        self.assertIn('meta_application_tracking_permission_not_verified',json.dumps(r.status()))

    def test_meta_requires_real_existing_app_metadata(self):
        self.cfg.send_meta=True
        row=self.row(); row['app_metadata']={}
        r=Relay(self.cfg,self.transport); r.process(row)
        self.assertEqual(len(self.calls),1)
        self.assertIn('missing_meta_app_metadata',json.dumps(r.status()))

    def test_meta_ip_ua_field_mapping(self):
        row=self.row(); match=[{'ip_address':'8.8.8.8','user_agent':'Mozilla/5.0 actual device'}]
        payload,_=meta_install_payload(row,match,'dedupe-key')
        self.assertEqual(set(payload['data'][0]['user_data']),{'client_ip_address','client_user_agent'})

    def test_meta_timeout_is_not_automatically_retried(self):
        self.cfg.send_x=False; self.cfg.send_meta=True
        def fail(*args):
            self.calls.append(1); raise TimeoutError('private-content')
        r=Relay(self.cfg,fail); row=self.row(); r.process(row); r.process(row)
        self.assertEqual(len(self.calls),1)
        self.assertTrue(any(x['target']=='meta' and x['state']=='unknown' for x in r.status()['deliveries']))

    def test_meta_count_mismatch_or_error_is_not_accepted(self):
        self.cfg.send_x=False; self.cfg.send_meta=True
        for body in [{'events_received':0},{'events_received':1,'error':{'message':'private-error'}}]:
            row=self.row(); row['forwarding']['installation_id']=str(uuid.uuid4())
            r=Relay(self.cfg,lambda *args:(200,body)); r.process(row)
            self.assertFalse(any(x['state']=='accepted' for x in r.status()['deliveries']))

    def test_meta_ios_denial_blocks_all_matching_routes(self):
        self.cfg.send_meta=True; row=self.row(ios=True)
        row['forwarding']['consent']['att_status']='denied'
        r=Relay(self.cfg,self.transport); r.process(row)
        self.assertEqual(self.calls,[])

    def minimal_row(self,ios=False):
        row=self.row(ios)
        row['source_event']='installReferralCaptured'
        row['capture_source']='iosAppClip' if ios else 'androidInstallReferrer'
        row['instance_id']=str(uuid.uuid4())
        row['forwarding']=None
        return row

    def test_minimal_receipt_needs_no_invented_positive_consent_or_ad_id(self):
        self.cfg.send_meta_minimal=True; self.cfg.contract_verified=False
        def accept(url,body,headers):
            self.calls.append((url,body,headers)); return 200,{'events_received':1}
        r=Relay(self.cfg,accept); row=self.minimal_row(); r.process(row)
        self.assertEqual(len(self.calls),1)
        event=self.calls[0][1]['data'][0]
        self.assertEqual(event['user_data'],{})
        self.assertFalse(event['app_data']['advertiser_tracking_enabled'])
        self.assertFalse(event['app_data']['application_tracking_enabled'])
        self.assertNotIn(row['instance_id'],json.dumps(event))
        self.assertTrue(any(x['state']=='accepted' for x in r.status()['deliveries']))

    def test_minimal_distinct_uuid_same_instance_dedupes_after_restart(self):
        self.cfg.send_meta_minimal=True
        def accept(*args): self.calls.append(1); return 200,{'events_received':1}
        r=Relay(self.cfg,accept); row=self.minimal_row();r.process(row)
        r=Relay(self.cfg,accept);row['uuid']=str(uuid.uuid4());r.process(row)
        self.assertEqual(len(self.calls),1)

    def test_minimal_does_not_substitute_startup_or_update_for_install(self):
        self.cfg.send_meta_minimal=True
        for name in ['appStart','endInstallPackage']:
            row=self.minimal_row();row['source_event']=name
            r=Relay(self.cfg,self.transport);r.process_minimal_meta(row)
        self.assertEqual(self.calls,[])

    def test_minimal_requires_known_fresh_capture_source(self):
        self.cfg.send_meta_minimal=True;row=self.minimal_row();row['capture_source']='unknown'
        r=Relay(self.cfg,self.transport);r.process(row)
        self.assertEqual(self.calls,[])

    def test_minimal_never_backfills_before_activation(self):
        self.cfg.send_meta_minimal=True;self.cfg.meta_minimal_start=stamp(now())
        r=Relay(self.cfg,self.transport);r.process(self.minimal_row())
        self.assertEqual(self.calls,[])

    def test_minimal_respects_explicit_event_collection_optout(self):
        self.cfg.send_meta_minimal=True;row=self.minimal_row()
        row['forwarding']={'consent':{'event_collection_allowed':False}}
        r=Relay(self.cfg,self.transport);r.process(row)
        self.assertEqual(self.calls,[])

    def test_minimal_seeded_real_pilot_is_not_resent(self):
        self.cfg.send_meta_minimal=True;row=self.minimal_row()
        import hmac,hashlib
        self.cfg.meta_verified_pilot_key=hmac.new(self.cfg.salt.encode(),
            ('install:'+row['platform']+':'+row['instance_id']).encode(),hashlib.sha256).hexdigest()
        r=Relay(self.cfg,self.transport);r.process(row)
        self.assertEqual(self.calls,[])
        self.assertEqual(r.store.delivery(self.cfg.meta_verified_pilot_key,'meta')['state'],'accepted')

    def test_migrate_existing_event_table_preserves_records(self):
        import sqlite3
        db=sqlite3.connect(str(self.cfg.data_dir/'relay.sqlite3'))
        db.execute('CREATE TABLE events(uuid TEXT PRIMARY KEY,occurred_at TEXT,platform TEXT,first_seen TEXT,last_seen TEXT)')
        db.execute('INSERT INTO events VALUES (?,?,?,?,?)',(str(uuid.uuid4()),stamp(now()),'ios-phone',stamp(now()),stamp(now())))
        db.commit();db.close()
        r=Relay(self.cfg,self.transport)
        self.assertEqual(r.status()['source_event_counts'],{'installAttribution':1})

    def test_minimal_ios_receipt_does_not_require_or_invent_att_authorization(self):
        self.cfg.send_meta_minimal=True
        def accept(url,body,headers):
            self.calls.append(body);return 200,{'events_received':1}
        r=Relay(self.cfg,accept);r.process(self.minimal_row(ios=True))
        self.assertEqual(len(self.calls),1)
        self.assertEqual(self.calls[0]['data'][0]['app_data']['extinfo'][0],'i2')
        self.assertEqual(self.calls[0]['data'][0]['user_data'],{})

    def test_minimal_ambiguous_network_result_not_retried(self):
        self.cfg.send_meta_minimal=True
        def fail(*args):self.calls.append(1);raise TimeoutError('secret')
        r=Relay(self.cfg,fail);row=self.minimal_row();r.process(row);r.process(row)
        self.assertEqual(len(self.calls),1)
        self.assertTrue(any(x['state']=='unknown' for x in r.status()['deliveries']))

    def test_minimal_rejected_or_partial_acceptance_not_counted_or_retried(self):
        self.cfg.send_meta_minimal=True
        for code,body in [(400,{}),(200,{'events_received':0})]:
            with self.subTest(code=code):
                calls=[]
                def respond(*args):calls.append(1);return code,body
                r=Relay(self.cfg,respond);row=self.minimal_row();r.process(row);r.process(row)
                self.assertEqual(len(calls),1)
                key=r.key('install:'+row['platform']+':'+row['instance_id'])
                self.assertIn(r.store.delivery(key,'meta')['state'],{'rejected','unknown'})


if __name__ == '__main__':
    unittest.main()
