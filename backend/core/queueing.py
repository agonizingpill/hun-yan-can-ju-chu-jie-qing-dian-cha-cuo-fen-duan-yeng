import json
from uuid import uuid4

from fastapi import HTTPException
from redis import Redis

from core.config import REDIS_URL

broker = Redis.from_url(REDIS_URL, decode_responses=True)
QUEUE = 'compute_requests'
TTL = 86400

def submit(user, payload):
    token = uuid4().hex
    item = {'token': token, 'owner': user['sub'], 'input': payload}
    with broker.pipeline() as pipe:
        pipe.set(f'compute:{token}', json.dumps({'owner': user['sub'], 'status': 'queued'}), ex=TTL)
        pipe.rpush(QUEUE, json.dumps(item))
        pipe.execute()
    return {'token': token, 'status': 'queued'}

def save(token, doc):
    broker.set(f'compute:{token}', json.dumps(doc, allow_nan=False), ex=TTL)

def cast(token, index, segment):
    with broker.pipeline() as pipe:
        pipe.hsetnx(f'votes:{token}', index, segment)
        pipe.expire(f'votes:{token}', TTL)
        pipe.execute()

def ledger(token):
    return {int(index): segment for index, segment in broker.hgetall(f'votes:{token}').items()}

def live(tokens):
    if not tokens:
        return {}
    with broker.pipeline() as pipe:
        for token in tokens:
            pipe.get(f'compute:{token}')
        raws = pipe.execute()
    return {token: json.loads(raw) for token, raw in zip(tokens, raws) if raw}

def view(user, token):
    raw = broker.get(f'compute:{token}')
    if raw is None:
        raise HTTPException(404, detail='计算任务不存在或已过期')
    record = json.loads(raw)
    if record['owner'] != user['sub'] and user['role'] != 'reviewer':
        raise HTTPException(403, detail='仅提交人和复核员可查看计算')
    return {k: v for k, v in record.items() if k != 'owner'}

def result(user, token):
    data = view(user, token)
    if not data.get('decided') or 'result' not in data:
        raise HTTPException(409, detail='票决尚未落定，待领先段锁定或票齐后再签入')
    return data
