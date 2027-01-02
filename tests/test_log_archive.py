# tests/test_log_archive.py
# CrossWatch - Log archive persistence, retention and access tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations

import time
import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from services.log_archive import LogArchive, describe_line
from cw_platform.log_context import log_run_id, log_pair_id
from cw_platform.orchestrator._pairs import _pair_env


@pytest.mark.parametrize("text,tag,expected", [
    ("[MDBLIST:history] INFO index_done", "SYNC", "MDBLIST"),
    ("[SYNC] [PLEX-WATCH] INFO playing", "SYNC", "PLEX-WATCH"),
    ("[SIMKL:history:episodes] DEBUG read", "SYNC", "SIMKL"),
    ("[A:" * 10000, "SYNC", "SYNC"),
    ("[A:" * 10000 + "[TRAKT:history] INFO read", "SYNC", "TRAKT"),
    ("[A:" * 10000 + "]", "SYNC", "SYNC"),
    ('[SYNC] {"provider":"MDBLIST","event":"debug"}', "SYNC", "MDBLIST"),
])
def test_provider_tags_handle_valid_and_unclosed_brackets(text, tag, expected):
    assert describe_line(text, tag)[2] == expected


@pytest.mark.parametrize("text", [
    "GET https://plex.test/library?X-Plex-Token=LEAKED&x=1",
    "url=https://api.trakt.tv/sync?access_token=LEAKED",
    "refresh_token: LEAKED",
    "client_secret=LEAKED tmdb_api_key=LEAKED pms_token=LEAKED",
    '{"access_token": "LEAKED"}',
    "POST /webhook/plex?profile=LEAKED HTTP/1.1",
    "GET /published/feed/kometa?key=LEAKED",
    "GET /webhook/stremio/LEAKED/player/x",
    "Max retries exceeded with url: https://api.telegram.org/botLEAKED/sendMessage",
    "https://discord.com/api/webhooks/123456/LEAKED failed",
    "https://hc-ping.com/LEAKED/start",
])
def test_archived_lines_drop_secrets_in_prefixed_keys_and_urls(text):
    assert "LEAKED" not in describe_line(text, "SYNC")[0]


@pytest.mark.parametrize("text", [
    "expired tokens: 3 password_reset requested, keys=4, code 404, profile=default",
    "[SYNC] history added=3 item key tmdb:603#movie pair_key=PLEX-TRAKT",
    '{"tokens": 5, "session_key": "55", "title": "Token of Love"}',
])
def test_archived_lines_keep_ordinary_text(text):
    assert describe_line(text, "SYNC")[0] == text


@pytest.fixture
def store(tmp_path):
    result = LogArchive(tmp_path / 'logs.db')
    yield result
    result.close()


def test_saved_run_survives_restart_and_interrupted_run_is_marked(tmp_path):
    path = tmp_path / 'logs.db'
    log = LogArchive(path)
    sid = log.start('run-one', [{'source':'PLEX','target':'TRAKT'}])
    log.append('sync', 'SYNC', '[TRAKT] ERROR token=secret could not write')
    log.close()
    log = LogArchive(path)
    try:
        saved = log.session(sid)
        assert saved is not None
        assert saved['status'] == 'interrupted'
        assert saved['errors'] == 1
        assert 'secret' not in log.page(sid)['items'][0]['text']
        assert log.page(sid)['items'][0]['provider'] == 'TRAKT'
    finally:
        log.close()


def test_full_search_paging_and_context_ignore_filters(store):
    sid = store.start('run', [])
    for index in range(16):
        store.append('sync', 'PLEX', f'{"ERROR" if index == 8 else "INFO"} item {index}')
    result = store.page(sid, q='ITEM 8', level='ERROR', provider='PLEX')
    assert result['total'] == 1
    context = store.context(sid, result['items'][0]['id'])
    assert len(context) == 11
    assert context[0]['text'] == 'INFO item 3'
    assert context[-1]['text'] == 'INFO item 13'
    assert len(store.page(sid, offset=10, limit=5)['items']) == 5


def test_retention_skips_pinned_and_active_logs(store):
    old = store.start('old', [])
    store.finish(old, 'completed')
    keep = store.start('keep', [])
    store.finish(keep, 'completed')
    store.pin(keep, True)
    active = store.start('active', [])
    store.cleanup(before=time.time()+1)
    assert store.session(old) is None
    assert store.session(keep)['pinned'] == 1
    assert store.session(active)['ended'] is None
    with pytest.raises(ValueError):
        store.delete(active)


def test_storage_cap_keeps_pin_and_marks_truncated(tmp_path):
    log = LogArchive(tmp_path / 'small.db', max_bytes=1800)
    try:
        keep = log.start('keep', [])
        log.append('sync', 'SYNC', 'INFO ' + 'x'*400)
        log.finish(keep, 'completed')
        log.pin(keep, True)
        sid = log.start('next', [])
        for _ in range(10):
            log.append('sync', 'SYNC', 'ERROR ' + 'x'*200)
        assert log.used <= 1800
        kept, current = log.session(keep), log.session(sid)
        assert kept is not None and current is not None
        assert kept['pinned'] == 1
        assert current['truncated'] == 1
    finally:
        log.close()


def test_old_unpinned_log_is_evicted_to_make_room(tmp_path):
    log = LogArchive(tmp_path/'small.db', max_bytes=1600)
    try:
        old = log.start('old', [])
        log.append('sync', 'SYNC', 'x'*400)
        log.finish(old, 'completed')
        new = log.start('new', [])
        log.append('sync', 'SYNC', 'x'*400)
        assert log.session(old) is None
        assert log.page(new)['total'] == 1
    finally:
        log.close()


def test_storage_limit_persists_after_restart(tmp_path):
    path = tmp_path / 'logs.db'
    log = LogArchive(path)
    assert log.max_bytes == 100 * 1024 * 1024
    log.set_max_bytes(250 * 1024 * 1024)
    log.close()
    reopened = LogArchive(path)
    try:
        assert reopened.max_bytes == 250 * 1024 * 1024
    finally:
        reopened.close()


def test_reducing_storage_keeps_pinned_and_active_sessions(store):
    old = store.start('old', [])
    store.append('sync', 'SYNC', 'old record')
    store.finish(old, 'completed')
    keep = store.start('pinned', [])
    store.finish(keep, 'completed')
    store.pin(keep, True)
    active = store.start('active', [])
    store.set_max_bytes(512)
    assert store.session(old) is None
    assert store.session(keep) is not None
    assert store.session(active)['ended'] is None
    store.append('sync', 'SYNC', 'no room')
    assert store.session(active)['truncated'] == 1
    assert store.page(active)['total'] == 0
    store.set_max_bytes(4096)
    store.append('sync', 'SYNC', 'recording resumed')
    assert store.page(active)['items'][0]['text'] == 'recording resumed'


def test_storage_api_validates_limits_and_requires_server_admin(monkeypatch, store):
    from api import logsAPI

    monkeypatch.setattr(logsAPI, 'archive', lambda: store)
    monkeypatch.setattr(logsAPI, 'load_config', lambda: {})
    app = FastAPI()
    app.include_router(logsAPI.router)
    with TestClient(app) as client:
        assert client.get('/api/logs/archive').json()['can_manage_storage'] is True
        response = client.put('/api/logs/archive/settings', json={'max_mb': 250})
        assert response.status_code == 200
        assert response.json()['max_bytes'] == 250 * 1024 * 1024
        assert client.get('/api/logs/archive').json()['max_bytes'] == store.max_bytes
        for value in (0, 9, 10241, 50.5, True, '250'):
            assert client.put('/api/logs/archive/settings', json={'max_mb': value}).status_code == 422
        assert store.max_bytes == 250 * 1024 * 1024
        monkeypatch.setattr(logsAPI, 'request_user', lambda request: {'is_admin': False})
        assert client.get('/api/logs/archive').json()['can_manage_storage'] is False
        assert client.put('/api/logs/archive/settings', json={'max_mb': 100}).status_code == 403
        monkeypatch.setattr(logsAPI, 'request_user', lambda request: {'is_admin': True})
        monkeypatch.setattr(logsAPI, 'requested_view_as_profile', lambda request: 'a' * 32)
        assert client.put('/api/logs/archive/settings', json={'max_mb': 100}).status_code == 403
        assert store.max_bytes == 250 * 1024 * 1024


def test_daily_channels_and_completed_run_remain_separate(store):
    sid=store.start('sync', [])
    store.append('sync','SYNC','INFO run')
    store.append('watcher','PLEX-WATCH','INFO playing')
    store.append('debug','DEBUG','DEBUG diagnostic')
    store.finish(sid,'completed')
    store.append('sync','SYNC','INFO outside run')
    assert store.page(sid)['total'] == 1
    assert len(store.sessions('watcher')) == 1
    assert len(store.sessions('debug')) == 1
    assert len(store.sessions('sync')) == 2


def test_structured_error_levels():
    assert describe_line('{"event":"apply:update:done","errors":2}', 'SYNC')[1] == 'ERROR'
    assert describe_line('{"event":"debug","msg":"snapshot"}', 'SYNC')[1] == 'DEBUG'
    assert describe_line('{"event":"run:done","unresolved":1}', 'SYNC')[1] == 'WARN'
    assert describe_line('{"event":"run:done","errors":"0","unresolved":"0"}', 'SYNC')[1] == 'INFO'
    assert describe_line('[MDBLIST] INFO [MDBLIST:history] DEBUG index_cache_hit', 'SYNC')[1] == 'DEBUG'
    assert describe_line('INFO Done. Total errors: 0', 'SYNC')[1] == 'INFO'
    assert describe_line('{"provider":"SIMKL","level":"WARN","msg":"rate_limited"}', 'DEBUG')[1:] == ('WARN', 'SIMKL')


@pytest.mark.parametrize('text,level,provider', [
    ('[DEBUG] snapshot loaded', 'DEBUG', 'SYNC'),
    ('[SYNC] INFO [DEBUG] snapshot loaded', 'DEBUG', 'SYNC'),
    ('[TRAKT:history] [DEBUG] index cache hit', 'DEBUG', 'TRAKT'),
    ('2026-09-07T20:48:20.486+00:00 [SYNC] [DEBUG] detail', 'DEBUG', 'SYNC'),
    ('[WARN] rate limited', 'WARN', 'SYNC'),
    ('[PLEX] [ERROR] failed', 'ERROR', 'PLEX'),
    ('[PLEX] INFO debug logging enabled', 'INFO', 'PLEX'),
])
def test_bracketed_levels_are_not_mistaken_for_providers(text, level, provider):
    assert describe_line(text, 'SYNC')[1:] == (level, provider)


def test_orchestrator_debug_messages_are_searchable_by_level(store):
    from cw_platform.orchestrator._logging import Emitter
    sid = store.start('debug-run', [])
    emitter = Emitter(lambda text: store.append('sync', 'SYNC', text))
    emitter.dbg(True, 'snapshot loaded')
    emitter.dbg(True, 'state.persisted', saved_state_providers=2)
    emitter.dbg(False, 'not emitted')
    emitter.info('Normal sync message')
    result = store.page(sid, level='DEBUG')
    assert result['total'] == 2
    assert {row['provider'] for row in result['items']} == {'SYNC'}
    assert 'snapshot loaded' in ''.join(store.export(sid, level='DEBUG'))
    assert store.page(sid, level='INFO')['total'] == 1


@pytest.mark.parametrize('runtime,enabled', [
    ({}, False), ({'debug': False, 'debug_mods': False}, False),
    ({'debug': True}, True), ({'debug_mods': True}, True),
    ({'debug': True, 'debug_mods': True, 'debug_http': True}, True),
    ({'debug_http': True}, False),
])
def test_debug_archive_access_follows_runtime_setting(monkeypatch, store, runtime, enabled):
    from api import logsAPI
    cfg = {'runtime': runtime}
    monkeypatch.setattr(logsAPI, 'archive', lambda: store)
    monkeypatch.setattr(logsAPI, 'load_config', lambda: cfg)
    store.append('debug', 'META', '[DEBUG] detail')
    sid = store.sessions('debug')[0]['id']
    line_id = store.page(sid)['items'][0]['id']
    app = FastAPI()
    app.include_router(logsAPI.router)
    with TestClient(app) as client:
        listing = client.get('/api/logs/archive?channel=debug').json()
        assert ('debug' in listing['channels']) == enabled
        assert bool(listing['items']) == enabled
        for path in ('lines', f'context/{line_id}', 'download'):
            assert client.get(f'/api/logs/archive/{sid}/{path}').status_code == (200 if enabled else 404)
        assert client.patch(f'/api/logs/archive/{sid}', json={'pinned': True}).status_code == (200 if enabled else 404)
        cfg['runtime'] = {'debug': False, 'debug_mods': False}
        assert 'debug' not in client.get('/api/logs/archive').json()['channels']
        assert client.get(f'/api/logs/archive/{sid}/lines').status_code == 404
        assert client.delete(f'/api/logs/archive/{sid}').status_code == 404
        assert store.session(sid) is not None


def test_api_scopes_every_read_export_pin_and_delete(monkeypatch, store):
    from api import logsAPI
    monkeypatch.setattr(logsAPI, 'archive', lambda:store)
    monkeypatch.setattr(logsAPI, 'load_config', lambda:{'runtime':{'debug':True}})
    monkeypatch.setattr(logsAPI, 'user_can_access_instance', lambda cfg,user,provider,instance:provider=='PLEX')
    mine=store.start('mine', [{'id':'mine','source':'PLEX','target':'PLEX'}]);store.append('sync','SYNC','INFO own log');store.finish(mine,'completed')
    theirs=store.start('theirs',[{'id':'theirs','source':'TRAKT','target':'TRAKT'}]);store.append('sync','SYNC','ERROR private log');store.finish(theirs,'failed')
    mixed=store.start('mixed',[{'source':'PLEX','target':'PLEX'},{'source':'TRAKT','target':'TRAKT'}]);store.finish(mixed,'completed')
    store.append('debug','DEBUG','INFO private diagnostics')
    app=FastAPI()
    @app.middleware('http')
    async def user(request,call_next):
        request.state.cw_user={'is_admin':False,'profile_id':'a'*32,'permissions':{'write':True}}
        return await call_next(request)
    app.include_router(logsAPI.router)
    with TestClient(app) as client:
        data=client.get('/api/logs/archive').json()
        assert [row['id'] for row in data['items']] == [mine]
        assert data['channels']==['sync']
        assert [pair['id'] for pair in data['pairs']] == ['mine']
        assert client.get('/api/logs/archive?pair_id=theirs').json()['latest_run_id'] == ''
        assert client.get('/api/logs/archive?channel=debug').json()['items']==[]
        for sid in (theirs,mixed):
            assert client.get(f'/api/logs/archive/{sid}/lines').status_code==404
            assert client.get(f'/api/logs/archive/{sid}/lines?pair_id=mine').status_code==404
            assert client.get(f'/api/logs/archive/{sid}/context/1').status_code==404
            assert client.get(f'/api/logs/archive/{sid}/download').status_code==404
            assert client.patch(f'/api/logs/archive/{sid}',json={'pinned':True}).status_code==404
            assert client.delete(f'/api/logs/archive/{sid}').status_code==404
        assert client.get(f'/api/logs/archive/{mine}/download').text.endswith('[SYNC] INFO INFO own log\n')
        assert client.patch(f'/api/logs/archive/{mine}',json={'pinned':True}).status_code==200
        assert client.delete('/api/logs/archive').json()['deleted']==0
        assert store.session(theirs) is not None
        assert client.delete(f'/api/logs/archive/{mine}').status_code==200


def test_export_batches_and_applies_filters(store):
    sid = store.start('export', [])
    for i in range(1010):
        store.append('sync', 'PLEX', f'INFO item {i}')
    assert len(list(store.export(sid))) == 1010
    result = list(store.export(sid, q='item 1009', level='INFO', provider='PLEX'))
    assert len(result) == 1
    assert '+00:00 [PLEX] INFO INFO item 1009' in result[0]


def record_pair_run(store, run_id, pairs):
    sid = store.start(run_id, pairs)
    token = log_run_id.set(run_id)
    try:
        store.append('sync', 'SYNC', 'INFO shared preparation')
        for i, pair in enumerate(pairs):
            store.append('sync', 'SYNC', json.dumps({'event':'run:pair', 'pair_id':pair['id']}))
            with _pair_env(pair, i=i, src=pair['source'], dst=pair['target'], mode='one-way', feature='history'):
                store.append('sync', 'SYNC', f"ERROR {pair['id']} failed")
                store.append('debug', 'DEBUG', f"DEBUG {pair['id']} detail for {run_id}")
                # A Watcher/HTTP worker running at the same time has no sync context.
                with ThreadPoolExecutor(max_workers=1) as executor:
                    executor.submit(store.append, 'debug', 'DEBUG', 'INFO unrelated background').result()
            assert log_pair_id.get() == ''
        store.finish(sid, 'failed')
    finally:
        log_run_id.reset(token)
    return sid


def test_pair_filters_distinguish_identical_routes_and_keep_context_and_exports_scoped(store):
    pairs = [dict(id=pid, source='PLEX', target='TRAKT') for pid in ('a','b')]
    sid = record_pair_run(store, 'run-one', pairs)
    rows = store.page(sid, pair_id='a')['items']
    assert len(rows) == 2
    assert {r['pair_id'] for r in rows} == {'a'}
    assert store.counts(sid, 'a')['errors'] == 1
    assert {r['pair_id'] for r in store.context(sid, rows[-1]['id'], 'a')} == {'a'}
    exported = ''.join(store.export(sid, pair_id='a'))
    assert 'a failed' in exported and 'b failed' not in exported and 'shared preparation' not in exported
    debug = store.sessions('debug')[0]['id']
    assert store.page(debug, pair_id='a')['total'] == 1
    assert store.page(debug, pair_id='b')['total'] == 1
    assert store.page(debug)['total'] == 4
    newer = record_pair_run(store, 'run-two', pairs[:1])
    assert store.sessions('sync', pair_id='a')[0]['id'] == newer
    assert store.sessions('sync', pair_id='b')[0]['id'] == sid
    assert store.page(debug, pair_id='a', run_id='run-two')['total'] == 1
    assert 'run-one' not in ''.join(store.export(debug, pair_id='a', run_id='run-two'))


def test_pair_api_latest_run_counts_context_and_debug_run(monkeypatch, store):
    from api import logsAPI
    pairs = [dict(id=pid, source='PLEX', target='TRAKT') for pid in ('a','b')]
    old = record_pair_run(store, 'run-one', pairs)
    new = record_pair_run(store, 'run-two', pairs[:1])
    monkeypatch.setattr(logsAPI, 'archive', lambda:store)
    monkeypatch.setattr(logsAPI, 'load_config', lambda:{'pairs':pairs, 'runtime':{'debug':True}})
    app = FastAPI(); app.include_router(logsAPI.router)
    with TestClient(app) as client:
        result = client.get('/api/logs/archive?pair_id=b').json()
        assert result['latest_run_id'] == 'run-one'
        assert [item['id'] for item in result['items']] == [old]
        assert {p['id'] for p in result['pairs']} == {'a','b'}
        assert result['items'][0]['errors'] == 1
        assert client.get('/api/logs/archive?pair_id=a').json()['latest_run_id'] == 'run-two'
        page = client.get(f'/api/logs/archive/{old}/lines?pair_id=b').json()
        assert {row['pair_id'] for row in page['items']} == {'b'}
        context = client.get(f"/api/logs/archive/{old}/context/{page['items'][0]['id']}?pair_id=b").json()
        assert {row['pair_id'] for row in context['items']} == {'b'}
        assert 'a failed' not in client.get(f'/api/logs/archive/{old}/download?pair_id=b').text
        debug = client.get('/api/logs/archive?channel=debug&pair_id=a&run_id=run-two').json()['items'][0]
        lines = client.get(f"/api/logs/archive/{debug['id']}/lines?pair_id=a&run_id=run-two").json()
        assert len(lines['items']) == 1
        assert lines['items'][0]['run_id'] == 'run-two'
        assert client.get('/api/logs/archive?pair_id=missing').json()['items'] == []


def test_job_logs_keep_concurrent_operations_separate_and_nested_work_together(monkeypatch, store):
    from threading import Barrier
    from services import log_archive
    from cw_platform.log_context import log_session

    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    barrier = Barrier(2)

    def worker(name):
        with log_archive.job_log('captures', name) as sid:
            barrier.wait(timeout=5)
            log_archive.capture('PLEX', f'INFO {name} fetched')
            with log_archive.job_log('captures', 'Nested feature') as child:
                assert child == sid
                log_archive.job_message(f'{name} saved')
        assert log_session.get() is None
        return sid

    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = [future.result() for future in [pool.submit(worker, 'first'), pool.submit(worker, 'second')]]
    assert a != b
    assert len(store.sessions('captures')) == 2
    for sid, own, other in [(a, 'first', 'second'), (b, 'second', 'first')]:
        text = ''.join(store.export(sid, raw=True))
        assert own in text and other not in text
        assert store.session(sid)['status'] == 'completed'
        assert {row['run_id'] for row in store.page(sid)['items']} == {sid}


def test_job_failure_preserves_traceback_and_redacts_secrets(monkeypatch, store):
    from services import log_archive
    from cw_platform.log_context import log_session

    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    with pytest.raises(ValueError):
        with log_archive.job_log('backups', 'Backup') as sid:
            raise ValueError('token=DO_NOT_EXPORT request failed')
    assert log_session.get() is None
    assert store.session(sid)['status'] == 'failed'
    text = ''.join(store.export(sid, raw=True))
    assert 'Traceback' in text and 'ValueError' in text
    assert 'DO_NOT_EXPORT' not in text


def test_new_channels_preserve_access_boundaries_and_raw_exports(monkeypatch, store):
    from api import logsAPI
    from services import log_archive

    monkeypatch.setattr(logsAPI, 'archive', lambda: store)
    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    monkeypatch.setattr(logsAPI, 'load_config', lambda: {})
    with log_archive.job_log('captures', 'Plex history') as sid:
        log_archive.job_message('Read page 1')
        log_archive.job_message('Request failed', 'ERROR')
    app = FastAPI()
    app.include_router(logsAPI.router)
    with TestClient(app) as client:
        listed = client.get('/api/logs/archive?channel=captures').json()
        assert listed['items'][0]['id'] == sid
        assert {'captures', 'backups', 'audits', 'system'} <= set(listed['channels'])
        raw = client.get(f'/api/logs/archive/{sid}/download?raw=true').text
        assert raw == ''.join(store.export(sid, raw=True))
        from cw_platform import build_files
        from cw_platform.app_version import app_version

        for mark in ('', '+2', '+src'):
            monkeypatch.setattr(build_files, 'version_mark', lambda mark=mark: mark)
            marked = client.get(f'/api/logs/archive/{sid}/download?raw=true&header=true').text
            assert marked.splitlines()[0] == f'CrossWatch {app_version()}{mark}'
        full = client.get(f'/api/logs/archive/{sid}/download?raw=true&header=true').text
        assert 'Scope: Full retained session' in full
        assert 'Read page 1' in full and 'Request failed' in full
        excerpt = client.get(f'/api/logs/archive/{sid}/download?raw=true&header=true&level=ERROR').text
        assert 'Scope: Filtered excerpt' in excerpt
        assert 'Read page 1' not in excerpt and 'Request failed' in excerpt
        monkeypatch.setattr(logsAPI, 'request_user', lambda request: {'is_admin': False})
        for channel in ('captures', 'backups', 'audits', 'system'):
            assert client.get(f'/api/logs/archive?channel={channel}').json()['items'] == []
        assert client.get(f'/api/logs/archive/{sid}/download?raw=true').status_code == 404
        assert client.get(f'/api/logs/archive/{sid}/lines').status_code == 404
        assert client.get(f'/api/logs/archive/{sid}/context/1').status_code == 404
        assert client.patch(f'/api/logs/archive/{sid}', json={'pinned': True}).status_code == 404
        assert client.delete(f'/api/logs/archive/{sid}').status_code == 404
        assert client.delete('/api/logs/archive?channel=captures').json()['deleted'] == 0


def test_system_keeps_legacy_debug_access_rules(monkeypatch, store):
    from api import logsAPI

    store.append('system', 'APP', 'INFO Ready')
    store.append('debug', 'DEBUG', 'DEBUG Older diagnostics')
    monkeypatch.setattr(logsAPI, 'archive', lambda: store)
    cfg = {}
    monkeypatch.setattr(logsAPI, 'load_config', lambda: cfg)
    app = FastAPI()
    app.include_router(logsAPI.router)
    with TestClient(app) as client:
        assert len(client.get('/api/logs/archive?channel=system').json()['items']) == 1
        cfg['runtime'] = {'debug': True}
        assert len(client.get('/api/logs/archive?channel=system').json()['items']) == 2


def test_audits_are_archived_as_structured_records(monkeypatch, store):
    from services import log_archive
    from cw_platform.event_archive import audit

    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    monkeypatch.setattr(audit, 'record_events', lambda rows: 1)
    assert audit.record_audit('login_failed', status='failed', message='Invalid credentials', fields={'token': 'SECRET'}) == 1
    sid = store.sessions('audits')[0]['id']
    row = store.page(sid, level='ERROR')['items'][0]
    assert json.loads(row['text'])['event_type'] == 'audit_login_failed'
    assert 'SECRET' not in row['text']


def test_log_routing_keeps_provider_output_in_its_run(monkeypatch, store):
    from services import log_archive

    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    sid = store.start('run-route', [])
    token = log_run_id.set('run-route')
    try:
        log_archive.capture('PLEX', '[PLEX:history] INFO fetched')
    finally:
        log_run_id.reset(token)
    log_archive.capture('APP', 'INFO Ready')
    assert 'fetched' in ''.join(store.export(sid, raw=True))
    assert len(store.sessions('system')) == 1


def test_capture_entry_point_records_failed_operation(monkeypatch, store):
    from services import log_archive, snapshots

    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    monkeypatch.setattr(snapshots, '_record_capture_event', lambda *args, **kwargs: None)
    monkeypatch.setattr(snapshots, '_create_snapshot', lambda *args, **kwargs: {'ok': False, 'message': 'Snapshot could not be saved'})
    result = snapshots.create_snapshot('PLEX', 'history')
    assert result['ok'] is False
    session = store.sessions('captures')[0]
    assert session['status'] == 'failed'
    assert session['label'] == 'PLEX · history capture'
    assert 'Snapshot could not be saved' in ''.join(store.export(session['id'], raw=True))


def test_raw_export_keeps_large_multiline_records(store):
    sid = store.start('large-record', [])
    text = 'INFO Request details\n' + '    frame\n' * 4000 + '    final frame'
    store.append('sync', 'SYNC', text)
    assert store.page(sid)['items'][0]['text'] == text
    assert ''.join(store.export(sid, raw=True)) == text + '\n'


def test_job_events_link_back_to_the_recorded_session(monkeypatch, store):
    from services import log_archive
    from cw_platform.event_archive import captures

    monkeypatch.setattr(log_archive, 'archive', lambda: store)
    recorded = []
    monkeypatch.setattr(captures, 'record_events', lambda rows: recorded.extend(rows) or 1)
    with log_archive.job_log('captures', 'Plex history') as sid:
        captures.record_capture('PLEX', 'default', 'history', ok=True)
    assert recorded[0]['run_id'] == sid
    assert store.sessions('captures', run_id=recorded[0]['run_id'])[0]['id'] == sid
