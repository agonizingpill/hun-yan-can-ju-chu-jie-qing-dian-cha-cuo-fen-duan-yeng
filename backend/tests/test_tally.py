import json

import pytest
from fastapi import HTTPException

from core import queueing, worker
from core.db import transaction
from domain import counting, learning
from domain.evidence_tables import counts, issues
from domain.forms import Signature
from domain.labels import CaseState
from domain.manifest import cases
from domain.readback import frames, one


def pop_job():
    raw = queueing.broker.lpop(queueing.QUEUE)
    assert raw, 'expected a queued compute job'
    return json.loads(raw)


def stored(code):
    with transaction() as conn:
        return one(conn, counts, code)


def issue_rows():
    with transaction() as conn:
        from domain.readback import all_rows
        return all_rows(conn, issues)


def case_state(code):
    with transaction() as conn:
        return one(conn, cases, code)['state']


def test_model_has_48_separate_votes():
    model, metrics = learning.fitted()
    assert len(model.estimators_) == learning.VOTES == 48
    assert list(model.classes_) == sorted(model.classes_)
    assert metrics['classes'] == list(model.classes_)


def test_tally_and_early_margin_rule():
    classes = ['balanced', 'collection', 'outbound', 'table']
    tally = learning.tally_of(classes, ['table'] * 25)
    assert tally == {'balanced': 0, 'collection': 0, 'outbound': 0, 'table': 25}
    assert learning.decided(classes, tally, 48) == 'table'  # 25 > 23 余票
    tally['table'] = 24
    assert learning.decided(classes, tally, 48) is None  # 24 不超过 24 余票
    tally['collection'] = 24
    assert learning.decided(classes, tally, 48) is None  # 并列头名不能提前定段


def test_full_house_tie_breaks_as_before():
    classes = ['balanced', 'collection', 'outbound', 'table']
    tally = {'balanced': 24, 'collection': 24, 'outbound': 0, 'table': 0}
    assert learning.final(classes, tally) == 'balanced'  # 并列照旧按类别顺序
    tally = {'balanced': 10, 'collection': 14, 'outbound': 14, 'table': 10}
    assert learning.final(classes, tally) == 'collection'


def test_final_matches_previous_aggregate_rule():
    from random import Random
    model, _ = learning.fitted()
    classes = list(model.classes_)
    rng = Random(7)
    for _ in range(40):
        features = {key: rng.random() for key in learning.FEATURES}
        values = [[features[key] for key in learning.FEATURES]]
        candidates = dict(zip(model.classes_, model.predict_proba(values)[0].tolist()))
        previous = str(max(candidates, key=candidates.get))  # 改动前的汇总判段规则
        tally = learning.tally_of(classes, [learning.vote(model, features, index) for index in range(48)])
        assert sum(tally.values()) == 48
        assert learning.final(classes, tally) == previous


def test_votes_collected_separately_until_ready(at_table, frame, user):
    at_table()
    token = counting.probe(frame('PL-1'), user)['token']
    worker.run(pop_job())
    doc = queueing.view(user, token)
    assert doc['status'] == 'ready'
    assert doc['collected'] == doc['total'] == 48
    assert len(queueing.ledger(token)) == 48
    assert sum(doc['result']['votes'].values()) == 48
    assert doc['result']['complete'] is True
    assert doc['decided'] == doc['result']['model_segment']


def test_early_decision_signs_then_late_votes_change_nothing(at_table, frame, user, monkeypatch):
    at_table()
    token = counting.probe(frame('PL-1', table=8, returned=7), user)['token']
    job = pop_job()
    monkeypatch.setattr(learning, 'vote', lambda model, features, index: 'table')
    model, metrics = learning.fitted()

    for index in range(24):
        queueing.cast(token, index, learning.vote(model, None, index))
    worker.refresh(job, model, metrics)
    doc = queueing.view(user, token)
    assert doc['status'] == 'collecting' and doc['decided'] is None
    with pytest.raises(HTTPException) as blocked:
        counting.certify(Signature(code='CT-1', token=token), user)
    assert blocked.value.status_code == 409

    queueing.cast(token, 24, learning.vote(model, None, 24))
    worker.refresh(job, model, metrics)
    doc = queueing.view(user, token)
    assert doc['status'] == 'collecting'
    assert doc['decided'] == 'table'  # 领先 25 票超过余票 23
    assert doc['result']['complete'] is False

    sheet = counting.certify(Signature(code='CT-1', token=token), user)
    assert sheet['model_segment'] == 'table'
    assert sheet['missing'] == 5
    assert sum(sheet['votes'].values()) == 25
    assert case_state('CASE-R08') == CaseState.LOCKED
    assert len(issue_rows()) == 1

    row = frames()[0]
    assert row['complete'] is False  # 页面等收齐才显示完整票比
    assert row['collected'] == 25 and row['total'] == 48

    for index in range(25, 48):  # 补票继续收齐
        queueing.cast(token, index, learning.vote(model, None, index))
    worker.refresh(job, model, metrics)
    assert queueing.view(user, token)['status'] == 'ready'

    row = frames()[0]
    assert row['complete'] is True
    assert sum(row['votes'].values()) == 48
    signed = stored('CT-1')  # 补票不改已签清点单
    assert sum(signed['votes'].values()) == 25
    assert signed['model_segment'] == 'table' and signed['missing'] == 5
    assert len(issue_rows()) == 1  # 缺件账不变


def test_resume_only_fills_missing_votes(at_table, frame, user, monkeypatch):
    at_table()
    token = counting.probe(frame('PL-1'), user)['token']
    job = pop_job()
    model, _ = learning.fitted()
    for index in range(30):  # 中断前已收 30 票
        queueing.cast(token, index, learning.vote(model, job['input']['features'], index))

    calls = []
    original = learning.vote
    def spy(model_, features, index):
        calls.append(index)
        return original(model_, features, index)
    monkeypatch.setattr(learning, 'vote', spy)

    worker.run(job)  # 恢复时只补缺票
    assert calls == list(range(30, 48))
    assert len(queueing.ledger(token)) == 48
    assert queueing.view(user, token)['status'] == 'ready'


def test_same_vote_from_two_stations_counts_once(at_table, frame, user):
    at_table()
    token = counting.probe(frame('PL-1'), user)['token']
    job = pop_job()
    queueing.cast(token, 7, 'table')
    queueing.cast(token, 7, 'table')  # 另一工位重复提交同一票
    assert queueing.ledger(token) == {7: 'table'}
    model, metrics = learning.fitted()
    worker.refresh(job, model, metrics)
    assert queueing.view(user, token)['collected'] == 1

    worker.run(job)
    worker.run(job)  # 任务被重复派发也只记一次
    assert len(queueing.ledger(token)) == 48
    doc = queueing.view(user, token)
    assert doc['status'] == 'ready' and doc['collected'] == 48


def test_certify_retry_returns_original_without_new_issue(at_table, frame, user):
    at_table()
    token = counting.probe(frame('PL-1', table=8, returned=7), user)['token']
    worker.run(pop_job())
    sheet = counting.certify(Signature(code='CT-1', token=token), user)
    assert sheet['missing'] == 5 and len(issue_rows()) == 1

    again = counting.certify(Signature(code='CT-1', token=token), user)
    assert again['code'] == 'CT-1' and again['missing'] == 5
    assert len(issue_rows()) == 1  # 重试不新增差错

    renamed = counting.certify(Signature(code='CT-2', token=token), user)
    assert renamed['code'] == 'CT-1'  # 拿回原单
    assert len(issue_rows()) == 1
    with transaction() as conn:
        from domain.readback import all_rows
        assert len(all_rows(conn, counts)) == 1


def test_certify_after_result_expiry_still_returns_original(at_table, frame, user):
    at_table()
    token = counting.probe(frame('PL-1'), user)['token']
    worker.run(pop_job())
    counting.certify(Signature(code='CT-1', token=token), user)
    queueing.broker.flushall()  # 结果凭证过期
    sheet = counting.certify(Signature(code='CT-1', token=token), user)
    assert sheet['code'] == 'CT-1'


def test_certify_waits_until_decided(at_table, frame, user, monkeypatch):
    at_table()
    token = counting.probe(frame('PL-1'), user)['token']
    with pytest.raises(HTTPException) as queued:
        counting.certify(Signature(code='CT-1', token=token), user)
    assert queued.value.status_code == 409

    job = pop_job()
    cycle = iter(['balanced', 'collection', 'outbound', 'table'] * 12)
    monkeypatch.setattr(learning, 'vote', lambda model, features, index: next(cycle))
    model, metrics = learning.fitted()
    for index in range(12):  # 四轮平票，领先段无法锁定
        queueing.cast(token, index, learning.vote(model, None, index))
    worker.refresh(job, model, metrics)
    assert queueing.view(user, token)['decided'] is None
    with pytest.raises(HTTPException) as collecting:
        counting.certify(Signature(code='CT-1', token=token), user)
    assert collecting.value.status_code == 409

    worker.run(job)
    assert queueing.view(user, token)['status'] == 'ready'
    sheet = counting.certify(Signature(code='CT-1', token=token), user)
    assert sheet['code'] == 'CT-1'


def test_certify_rejects_reused_sheet_code(at_table, frame, user):
    at_table()
    at_table(placement_code='PL-2', case_code='CASE-R10', table_code='MH-A10')
    first = counting.probe(frame('PL-1'), user)['token']
    second = counting.probe(frame('PL-2'), user)['token']
    worker.run(pop_job())
    worker.run(pop_job())
    counting.certify(Signature(code='CT-1', token=first), user)
    with pytest.raises(HTTPException) as conflict:
        counting.certify(Signature(code='CT-1', token=second), user)
    assert conflict.value.status_code == 409
    assert '清点单号' in conflict.value.detail


def test_probe_still_validates_counts(at_table, frame, user):
    at_table()
    with pytest.raises(HTTPException) as invalid:
        counting.probe(frame('PL-1', table=6, returned=7), user)
    assert invalid.value.status_code == 409
