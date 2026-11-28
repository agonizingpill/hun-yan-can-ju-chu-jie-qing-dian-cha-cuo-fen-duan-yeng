import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

_tmp = tempfile.mkdtemp(prefix='banquet-test-')
os.environ['DATABASE_URL'] = f'sqlite:///{_tmp}/test.db'
os.environ['REDIS_URL'] = 'redis://localhost:6379/15'
os.environ['JWT_SECRET'] = 'test-secret'
os.environ['SEED_DEMO'] = 'false'

import fakeredis
import pytest

from core import queueing
from core.db import engine, metadata, transaction
from domain import placement
from domain.forms import CountFrame, Place
from domain.manifest import banquet_tables, cases


@pytest.fixture(autouse=True)
def clean_state():
    metadata.drop_all(engine)
    metadata.create_all(engine)
    queueing.broker = fakeredis.FakeStrictRedis(decode_responses=True)
    return queueing.broker


@pytest.fixture
def user():
    return {'sub': 'operator@demo.test', 'role': 'operator'}


@pytest.fixture
def at_table(user):
    def build(placement_code='PL-1', case_code='CASE-R08', table_code='MH-A08', capacity=12, outbound=12):
        with transaction() as conn:
            conn.execute(banquet_tables.insert().values(code=table_code, hall='玉兰厅', party='甄林婚宴',
                                                        seats=10, course='冷盘', runner='何师傅'))
            conn.execute(cases.insert().values(code=case_code, dish='金边盖盘', capacity=capacity,
                                               lid_tag='LID-' + case_code))
        placement.put_at_table(Place(code=placement_code, case_code=case_code, table_code=table_code,
                                     lid_tag='LID-' + case_code, outbound_count=outbound), user)
        return placement_code
    return build


@pytest.fixture
def frame():
    def build(placement_code, table=8, returned=7):
        return CountFrame(placement_code=placement_code, table_count=table, return_count=returned,
                          covered_ratio=.76, blur_share=.2, edge_overlap=.75, handoff_gap=.2)
    return build
