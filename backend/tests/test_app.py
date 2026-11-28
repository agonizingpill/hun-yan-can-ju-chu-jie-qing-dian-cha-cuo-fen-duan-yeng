import json

from fastapi.testclient import TestClient

from core import queueing, worker
from core.app import app
from core.db import transaction
from domain.manifest import banquet_tables, cases


def seed_room():
    with transaction() as conn:
        conn.execute(banquet_tables.insert().values(code='MH-A08', hall='玉兰厅', party='甄林婚宴',
                                                    seats=10, course='冷盘', runner='何师傅'))
        conn.execute(cases.insert().values(code='CASE-R08', dish='金边盖盘', capacity=12,
                                           lid_tag='LID-R08'))


def login(client, email='operator@demo.test'):
    reply = client.post('/auth/login', json={'email': email, 'password': 'DemoC0de!2026'})
    assert reply.status_code == 200, reply.text
    return {'Authorization': 'Bearer ' + reply.json()['token']}


def run_next_job():
    raw = queueing.broker.lpop(queueing.QUEUE)
    assert raw, 'expected a queued compute job'
    worker.run(json.loads(raw))


def test_full_count_flow_over_http():
    with TestClient(app) as client:
        seed_room()
        head = login(client)
        client.post('/room/placement', headers=head, json={
            'code': 'PL-1', 'case_code': 'CASE-R08', 'table_code': 'MH-A08',
            'lid_tag': 'LID-R08', 'outbound_count': 12}).raise_for_status()

        queued = client.post('/counts/review', headers=head, json={
            'placement_code': 'PL-1', 'table_count': 8, 'return_count': 7,
            'covered_ratio': .76, 'blur_share': .2, 'edge_overlap': .75, 'handoff_gap': .2})
        assert queued.status_code == 202, queued.text
        token = queued.json()['token']

        run_next_job()
        done = client.get('/compute/' + token, headers=head).json()
        assert done['status'] == 'ready'
        assert done['collected'] == done['total'] == 48
        assert sum(done['result']['votes'].values()) == 48

        signed = client.post('/counts/sign', headers=head, json={'code': 'CT-1', 'token': token})
        assert signed.status_code == 201, signed.text
        sheet = signed.json()
        assert sheet['missing'] == 5

        retry = client.post('/counts/sign', headers=head, json={'code': 'CT-1', 'token': token})
        assert retry.status_code == 201, retry.text
        assert retry.json()['code'] == 'CT-1'  # 重试拿回原单

        listing = client.get('/counts', headers=head).json()
        assert len(listing) == 1
        assert listing[0]['complete'] is True
        assert listing[0]['collected'] == listing[0]['total'] == 48

        issues = client.get('/custody', headers=head).json()
        assert [row['code'] for row in issues] == ['LOSS-CT-1']  # 只有一笔缺件账
