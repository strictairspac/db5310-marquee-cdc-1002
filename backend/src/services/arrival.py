"""Segmented reception, sealing and replay handoff for stall-sign arrival files."""

from fastapi import HTTPException
from sqlalchemy import select

from src.config.settings import engine
from src.constants.workflow import Status
from src.models.tables import (arrival_lines, arrival_packages, arrival_state,
                               cases, runs)
from src.services import domain
from src.services.workflow import found, log, wake_worker
from src.utils.time import utc_time

MAX_TOTAL_LINES = 1000


def _join(numbers):
    shown = '、'.join(str(number) for number in numbers[:10])
    return shown if len(numbers) <= 10 else f'{shown} 等共 {len(numbers)} 个'


def _lock_case(conn, case_id):
    row = conn.execute(select(cases.c.id, cases.c.payload)
                       .where(cases.c.id == case_id).with_for_update()).mappings().first()
    if row is None:
        raise HTTPException(404, '找不到该记录')
    return row


def _state(conn, case_id):
    return conn.execute(select(arrival_state)
                        .where(arrival_state.c.case_id == case_id)).mappings().first()


def _stored(conn, case_id, numbers=None):
    query = select(arrival_lines.c.line_no, arrival_lines.c.event).where(arrival_lines.c.case_id == case_id)
    if numbers is not None:
        query = query.where(arrival_lines.c.line_no.in_(numbers))
    return {row['line_no']: row['event'] for row in conn.execute(query).mappings()}


def _record(conn, case_id, total_lines, segment_lines, new_lines, outcome, detail, actor):
    return conn.execute(arrival_packages.insert().values(
        case_id=case_id, total_lines=total_lines, segment_lines=segment_lines, new_lines=new_lines,
        outcome=outcome, detail=detail[:240], actor=actor, created_at=utc_time())).inserted_primary_key[0]


def _report(conn, case_id, state):
    stored = _stored(conn, case_id)
    total = state['total_lines'] if state else None
    packages = [dict(row) for row in conn.execute(
        select(arrival_packages).where(arrival_packages.c.case_id == case_id)
        .order_by(arrival_packages.c.id)).mappings()]
    return {'case_id': case_id, 'total_lines': total, 'received': len(stored),
            'missing': [n for n in range(1, total + 1) if n not in stored] if total else [],
            'sealed': bool(state and state['run_id']), 'run_id': state['run_id'] if state else None,
            'packages': packages}


def _check_segment(total_lines, lines, streams):
    if type(total_lines) is not int or not 1 <= total_lines <= MAX_TOTAL_LINES:
        raise HTTPException(422, f'原文件总行数需为 1 至 {MAX_TOTAL_LINES} 的整数')
    if not isinstance(lines, list) or not lines:
        raise HTTPException(422, '分段至少需要一行内容')
    segment = {}
    for item in lines:
        line_no = item.get('line') if isinstance(item, dict) else None
        event = item.get('event') if isinstance(item, dict) else None
        if type(line_no) is not int or not 1 <= line_no <= total_lines:
            raise HTTPException(422, f'分段行号需为 1 至 {total_lines} 的整数')
        if not isinstance(event, dict):
            raise HTTPException(422, f'原文件第 {line_no} 行的内容需为对象')
        if line_no in segment:
            if segment[line_no] != event:
                raise HTTPException(422, f'原文件第 {line_no} 行在分段内出现两种内容')
            continue
        try:
            domain.check_event(event, streams, f'原文件第 {line_no} 行')
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        segment[line_no] = event
    return segment


def receive_segment(case_id, total_lines, lines, actor):
    rejection = None
    with engine.begin() as conn:
        case = _lock_case(conn, case_id)
        streams = {row['stream'] for row in case['payload'].get('checkpoints') or []}
        segment = _check_segment(total_lines, lines, streams)
        state = _state(conn, case_id)
        if state is None:
            conn.execute(arrival_state.insert().values(case_id=case_id, total_lines=total_lines))
            state = _state(conn, case_id)
        stored = _stored(conn, case_id, sorted(segment))
        if state['run_id'] is not None:
            if total_lines != state['total_lines']:
                rejection = f'档案已封包，登记总行数 {total_lines} 与封包总行数 {state["total_lines"]} 不符，整段退回'
            else:
                conflicts = [n for n, event in sorted(segment.items()) if stored.get(n) != event]
                if conflicts:
                    rejection = f'档案已封包，行号 {_join(conflicts)} 与封包内容不一致，只接收原样重投'
                else:
                    _record(conn, case_id, total_lines, len(segment), 0, 'duplicate', '封包后原样重投', actor)
        elif total_lines != state['total_lines']:
            rejection = f'原文件总行数 {total_lines} 与已登记 {state["total_lines"]} 不符，整段退回'
        else:
            conflicts = [n for n, event in sorted(segment.items()) if n in stored and stored[n] != event]
            if conflicts:
                rejection = f'行号 {_join(conflicts)} 与已收内容不一致，整段退回'
            else:
                fresh = {n: event for n, event in segment.items() if n not in stored}
                package_id = _record(conn, case_id, total_lines, len(segment), len(fresh),
                                     'accepted' if fresh else 'duplicate', '', actor)
                if fresh:
                    conn.execute(arrival_lines.insert(), [
                        {'case_id': case_id, 'line_no': n, 'event': event, 'package_id': package_id}
                        for n, event in sorted(fresh.items())])
        if rejection:
            _record(conn, case_id, total_lines, len(segment), 0, 'rejected', rejection, actor)
        report = _report(conn, case_id, _state(conn, case_id))
    if rejection:
        raise HTTPException(409, rejection)
    return report


def seal(case_id, actor):
    rejection = None
    sealed_now = False
    with engine.begin() as conn:
        case = _lock_case(conn, case_id)
        state = _state(conn, case_id)
        if state is None:
            raise HTTPException(409, '尚未收到到货分段，无法封包')
        if state['run_id'] is None:
            stored = _stored(conn, case_id)
            missing = [n for n in range(1, state['total_lines'] + 1) if n not in stored]
            if missing:
                rejection = f'缺少行号 {_join(missing)}，封包未入队'
                log(conn, actor, 'seal_incomplete', case_id)
            else:
                payload = {**case['payload'],
                           'events': [stored[n] for n in range(1, state['total_lines'] + 1)]}
                try:
                    domain.validate(payload)
                except ValueError as exc:
                    raise HTTPException(422, str(exc)) from None
                conn.execute(cases.update().where(cases.c.id == case_id).values(payload=payload))
                run_id = conn.execute(runs.insert().values(
                    case_id=case_id, status=Status.QUEUED, owner=actor,
                    created_at=utc_time())).inserted_primary_key[0]
                conn.execute(arrival_state.update().where(arrival_state.c.case_id == case_id)
                             .values(run_id=run_id, sealed_by=actor, sealed_at=utc_time()))
                log(conn, actor, 'seal', run_id)
                sealed_now = True
        report = _report(conn, case_id, _state(conn, case_id))
    if rejection:
        raise HTTPException(409, rejection)
    if sealed_now:
        wake_worker()
    return report


def status(case_id):
    with engine.connect() as conn:
        found(conn, cases, case_id)
        return _report(conn, case_id, _state(conn, case_id))
