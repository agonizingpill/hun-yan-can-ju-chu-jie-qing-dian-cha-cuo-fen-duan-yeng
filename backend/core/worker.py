import json
from pathlib import Path
from traceback import print_exc

from core.queueing import QUEUE, broker, cast, ledger, save
from domain import learning

pulse = Path('/tmp/compute-heartbeat')

def refresh(job, model, metrics):
    token = job['token']
    classes = list(model.classes_)
    tally = learning.tally_of(classes, ledger(token).values())
    total = len(model.estimators_)
    collected = sum(tally.values())
    winner = learning.decided(classes, tally, total)
    doc = {'owner': job['owner'], 'input': job['input'], 'status': 'collecting',
           'collected': collected, 'total': total, 'decided': winner, 'votes': tally}
    if collected >= total:
        winner = learning.final(classes, tally)
        doc.update(status='ready', decided=winner,
                   result=learning.outcome(model, metrics, winner, tally, collected, total, True))
    elif winner:
        doc['result'] = learning.outcome(model, metrics, winner, tally, collected, total, False)
    save(token, doc)

def run(job):
    model, metrics = learning.fitted()
    known = ledger(job['token'])
    filled = False
    for index in range(len(model.estimators_)):
        if index in known:
            continue
        cast(job['token'], index, learning.vote(model, job['input']['features'], index))
        refresh(job, model, metrics)
        filled = True
    if not filled:
        refresh(job, model, metrics)

def serve():
    while True:
        broker.ping()
        pulse.touch()
        item = broker.blmove(QUEUE, f'{QUEUE}:processing', timeout=2, src='LEFT', dest='RIGHT')
        if item is None:
            continue
        job = json.loads(item)
        try:
            run(job)
        except ValueError as exc:
            save(job['token'], {'owner': job['owner'], 'input': job['input'],
                                'status': 'rejected', 'detail': str(exc)})
        except Exception:
            print_exc()
            save(job['token'], {'owner': job['owner'], 'input': job['input'],
                                'status': 'rejected', 'detail': '计算失败，请检查输入和 worker 日志'})
        with broker.pipeline() as pipe:
            pipe.lrem(f'{QUEUE}:processing', 1, item)
            pipe.execute()
        pulse.touch()

if __name__ == '__main__':
    for raw in broker.lrange(f'{QUEUE}:processing', 0, -1):
        with broker.pipeline() as pipe:
            pipe.lpush(QUEUE, raw)
            pipe.lrem(f'{QUEUE}:processing', 1, raw)
            pipe.execute()
    serve()
