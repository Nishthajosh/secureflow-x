#!/usr/bin/env python3
import json
import sys
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request

BASE = 'http://127.0.0.1:8080/api/v1'
TOPIC = f'int-{uuid.uuid4().hex[:8]}'
EVENT_KEY = f'evt-{uuid.uuid4().hex[:8]}'
SUBJECT = f'subj-{uuid.uuid4().hex[:8]}'
POLICY_ID = f'pol-{uuid.uuid4().hex[:8]}'
COUNTS = {'passed': 0, 'failed': 0}


def request(method, path, body=None, expected=None):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers['Content-Type'] = 'application/json'
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode() or 'null'
            payload = json.loads(raw)
            if expected is not None and resp.status != expected:
                raise AssertionError(f'expected status {expected}, got {resp.status}')
            return resp.status, payload
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode() or 'null'
        payload = json.loads(raw)
        if expected is not None and exc.code == expected:
            return exc.code, payload
        raise AssertionError(f'{method} {path} returned {exc.code}: {payload}')


def test(name, fn):
    try:
        fn()
    except Exception as exc:
        COUNTS['failed'] += 1
        print(f'❌ {name}: {exc}')
    else:
        COUNTS['passed'] += 1
        print(f'✅ {name}')


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def is_list(v, name):
    expect(isinstance(v, list), f'{name} should be list, got {type(v).__name__}')


def is_dict(v, name):
    expect(isinstance(v, dict), f'{name} should be object, got {type(v).__name__}')


def cluster_nodes_list():
    _, body = request('GET', '/cluster/nodes')
    is_list(body, 'cluster nodes')

def cluster_nodes_not_null():
    _, body = request('GET', '/cluster/nodes')
    expect(body is not None, 'cluster nodes should not be null')

def cluster_nodes_contains_local():
    _, body = request('GET', '/cluster/nodes')
    expect(any(node.get('id') for node in body), 'expected at least one node with id')

def cluster_ring_list():
    _, body = request('GET', '/cluster/ring')
    is_list(body, 'cluster ring')

def cluster_gossip_shape():
    _, body = request('GET', '/cluster/gossip')
    is_dict(body, 'cluster gossip')
    expect('round' in body and 'peers' in body and 'rumors' in body and 'phi_scores' in body, 'gossip response missing keys')

def cluster_gossip_peers_list():
    _, body = request('GET', '/cluster/gossip')
    is_list(body['peers'], 'gossip peers')

def cluster_gossip_contains_local():
    _, body = request('GET', '/cluster/gossip')
    expect(any(peer.get('node_id') for peer in body['peers']), 'gossip peers should include local node')

def cluster_gossip_rumors_list():
    _, body = request('GET', '/cluster/gossip')
    is_list(body['rumors'], 'gossip rumors')

def cluster_health_ok():
    _, body = request('GET', '/cluster/health')
    is_dict(body, 'cluster health')
    expect(body.get('status') == 'healthy', 'cluster health status should be healthy')

def cluster_health_counts():
    _, body = request('GET', '/cluster/health')
    is_dict(body.get('status_counts'), 'status counts')

def privacy_policies_list():
    _, body = request('GET', '/privacy/policies')
    is_list(body, 'privacy policies')

def privacy_policies_empty_array_not_null():
    _, body = request('GET', '/privacy/policies')
    expect(body == [] or isinstance(body, list), 'privacy policies must return [] or list')

def privacy_create_policy():
    _, body = request('POST', '/privacy/policies', {'id': POLICY_ID, 'name': 'Retention', 'classification': 'RESTRICTED', 'requires_consent': True, 'masking_strategy': 'HASH', 'pii_fields': ['email']})
    expect(body.get('id') == POLICY_ID, 'created policy id mismatch')

def privacy_policy_after_create():
    _, body = request('GET', '/privacy/policies')
    expect(any(p.get('id') == POLICY_ID for p in body), 'created policy not returned')

def privacy_audit_list():
    _, body = request('GET', '/privacy/audit')
    is_list(body, 'privacy audit')

def privacy_scan_pii():
    _, body = request('POST', '/privacy/scan', {'payload': 'email user@example.com ssn 123-45-6789'})
    is_list(body.get('matches'), 'pii matches')
    expect(any(m.get('field_type') == 'email' for m in body['matches']), 'expected email pii match')

def privacy_mask_payload():
    _, body = request('POST', '/privacy/mask', {'payload': {'email': 'user@example.com', 'name': 'Bob'}, 'fields': ['email'], 'strategy': 'REDACT'})
    expect(body['payload']['email'] == '***REDACTED***', 'masked payload mismatch')

def privacy_record_consent_grant():
    status, body = request('POST', '/privacy/consent', {'subject_id': SUBJECT, 'data_category': 'email', 'granted': True})
    expect(status == 200 and body.get('success') is True, 'consent grant failed')

def privacy_get_consent_records():
    _, body = request('GET', f'/privacy/consent/{SUBJECT}')
    is_list(body, 'consent records')
    expect(any(r.get('data_category') == 'email' and r.get('granted') for r in body), 'expected granted consent record')

def privacy_record_consent_revoke():
    _, body = request('POST', '/privacy/consent', {'subject_id': SUBJECT, 'data_category': 'email', 'granted': False})
    expect(body.get('success') is True, 'consent revoke failed')

def privacy_erase_subject():
    _, body = request('POST', f'/privacy/erase/{SUBJECT}')
    expect(body.get('success') is True, 'erase subject should succeed')

def topics_list_initial():
    _, body = request('GET', '/topics')
    is_list(body, 'topics list')

def topics_create():
    _, body = request('POST', '/topics', {'name': TOPIC, 'partitions': 3, 'replication_factor': 1, 'retention_ms': 60000})
    expect(body.get('Name') == TOPIC or body.get('name') == TOPIC, 'topic creation response mismatch')

def topics_list_contains_created():
    _, body = request('GET', '/topics')
    expect(any((t.get('Name') or t.get('name')) == TOPIC for t in body), 'created topic missing from list')

def topics_get_single():
    _, body = request('GET', f'/topics/{TOPIC}')
    expect((body.get('Name') or body.get('name')) == TOPIC, 'topic lookup mismatch')

def topics_partitions_list():
    _, body = request('GET', f'/topics/{TOPIC}/partitions')
    is_list(body, 'topic partitions')
    expect(len(body) == 3, 'expected 3 partitions')

def topics_produce():
    _, body = request('POST', f'/topics/{TOPIC}/produce', {'records': [{'Key': '', 'Value': 'dmFsdWU='}]})
    expect('results' in body, 'produce response missing results')

def topics_produce_bytes():
    _, body = request('POST', f'/topics/{TOPIC}/produce', {'records': [{'Key': '', 'Value': 'dmFsdWUtMg==', 'Headers': {'source': 'integration'}}]})
    expect(len(body['results']) == 1, 'expected single produce result')

def topics_consume_records():
    _, body = request('GET', f'/topics/{TOPIC}/consume?group=test&partition=0&offset=0&limit=20')
    is_list(body.get('records'), 'consume records')

def topics_consume_response_shape():
    _, body = request('GET', f'/topics/{TOPIC}/consume?group=test&partition=0&offset=0&limit=20')
    expect('records' in body, 'consume response missing records')

def storage_status():
    _, body = request('GET', '/storage/status')
    is_dict(body, 'storage status')

def storage_stats():
    _, body = request('GET', '/storage/stats')
    is_dict(body, 'storage stats')

def storage_sstables_list():
    _, body = request('GET', '/storage/sstables')
    is_list(body, 'sstables')

def storage_create_event():
    _, body = request('POST', '/storage/events', {'key': EVENT_KEY, 'value': 'payload'})
    expect(body.get('success') is True, 'storage create event failed')

def storage_get_event():
    _, body = request('GET', f'/storage/events/{EVENT_KEY}')
    expect(body.get('key') == EVENT_KEY, 'storage get event key mismatch')

def storage_delete_event():
    _, body = request('DELETE', f'/storage/events/{EVENT_KEY}')
    expect(body.get('success') is True, 'storage delete event failed')

def replication_status():
    _, body = request('GET', '/replication/status')
    is_dict(body, 'replication status')

def replication_replicas_list():
    _, body = request('GET', '/replication/replicas/some-event')
    is_list(body, 'replicas list')

def replication_repair():
    _, body = request('POST', '/replication/repair')
    expect(body.get('success') is True, 'repair endpoint should succeed')

def invalid_topic_create_400():
    status, _ = request('POST', '/topics', {'name': '', 'partitions': 0, 'replication_factor': 0, 'retention_ms': 1}, expected=400)
    expect(status == 400, 'invalid topic create should return 400')

def invalid_produce_400():
    status, _ = request('POST', f'/topics/{TOPIC}/produce', {'records': []}, expected=400)
    expect(status == 400, 'invalid produce should return 400')

def invalid_consume_400():
    status, _ = request('GET', f'/topics/{TOPIC}/consume?partition=-1&offset=0&limit=10', expected=400)
    expect(status == 400, 'invalid consume should return 400')

def invalid_policy_400():
    status, _ = request('POST', '/privacy/policies', {'id': '', 'name': ''}, expected=400)
    expect(status == 400, 'invalid policy should return 400')

def invalid_consent_400():
    status, _ = request('POST', '/privacy/consent', {'subject_id': '', 'data_category': '', 'granted': True}, expected=400)
    expect(status == 400, 'invalid consent should return 400')

def invalid_mask_strategy_400():
    status, _ = request('POST', '/privacy/mask', {'payload': {'email': 'a@b.com'}, 'fields': ['email'], 'strategy': 'BOGUS'}, expected=400)
    expect(status == 400, 'invalid mask strategy should return 400')

def missing_storage_event_404():
    status, _ = request('GET', '/storage/events/does-not-exist', expected=404)
    expect(status == 404, 'missing storage event should return 404')

TESTS = [
    cluster_nodes_list, cluster_nodes_not_null, cluster_nodes_contains_local, cluster_ring_list,
    cluster_gossip_shape, cluster_gossip_peers_list, cluster_gossip_contains_local, cluster_gossip_rumors_list,
    cluster_health_ok, cluster_health_counts,
    privacy_policies_list, privacy_policies_empty_array_not_null, privacy_create_policy, privacy_policy_after_create,
    privacy_audit_list, privacy_scan_pii, privacy_mask_payload, privacy_record_consent_grant,
    privacy_get_consent_records, privacy_record_consent_revoke, privacy_erase_subject,
    topics_list_initial, topics_create, topics_list_contains_created, topics_get_single,
    topics_partitions_list, topics_produce, topics_produce_bytes, topics_consume_records, topics_consume_response_shape,
    storage_status, storage_stats, storage_sstables_list, storage_create_event, storage_get_event, storage_delete_event,
    replication_status, replication_replicas_list, replication_repair,
    invalid_topic_create_400, invalid_produce_400, invalid_consume_400, invalid_policy_400,
    invalid_consent_400, invalid_mask_strategy_400, missing_storage_event_404,
]

for fn in TESTS:
    test(fn.__name__, fn)

print(f"\nSummary: {COUNTS['passed']} passed, {COUNTS['failed']} failed")
sys.exit(1 if COUNTS['failed'] else 0)
