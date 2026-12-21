#!/usr/bin/env python3
"""Local-only ready-manifest + real bot rehearsal (no production access).

Build both joined Turso lanes and tools/turso-migration first. See
docs/TURSO_JOINED_VALIDATION.md for the two locked build commands.
"""
import os,re,sys,threading,subprocess as sp,time,tempfile,json,signal
from pathlib import Path
from http.server import ThreadingHTTPServer
import importlib.util
root=Path(__file__).resolve().parents[1]
tmp=tempfile.TemporaryDirectory(prefix="anatase-shadow-ready-")
top=Path(tmp.name)
spec=importlib.util.spec_from_file_location('fixture', root/'scripts/e2e_mock_gate.py')
h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
cache=Path(os.environ['CARGO_TARGET_DIR']).resolve() / 'debug'
a=Path(os.environ['MIGRATION_TARGET_DIR']).resolve() / 'debug' / 'anatase-turso-migration'
tool=cache/'turso_shadow_prepare'
app=cache/'tg_ai_bot_teloxide'
pg=None; servers=[]; procs=[]
def checked(args, env=None, cwd=None, timeout=90):
    res=sp.run(args,env=env,cwd=cwd,check=False,text=True,capture_output=True,timeout=timeout)
    if res.returncode:
        raise RuntimeError(f'{args[0]} failed: {res.stdout} {res.stderr}')
    return res.stdout
def sql(db,q):
    return checked(['podman','exec',pg,'psql','-XAt','-v','ON_ERROR_STOP=1','-U','shadow_probe','-d',db,'-c',q]).strip()
def migration(url,args):
    return checked([a,*args],env={'DATABASE_URL':url})
def bad(args, text):
    status=sp.run(args,check=False,capture_output=True,text=True,timeout=10)
    assert status.returncode==1 and text in status.stderr, status
def word(out,field):
    return next(s[len(field):] for s in out.split() if s.startswith(field))
try:
    pg=checked(['podman','run','--pull=never','--detach','--publish','127.0.0.1::5432','--env','POSTGRES_USER=shadow_probe','--env','POSTGRES_PASSWORD=fixture-only','localhost/nedobot-postgres-vector:17.6-pgvector0.8.7']).strip()
    endpoint=checked(['podman','port',pg,'5432/tcp']).strip()
    assert re.fullmatch(r'127\.0\.0\.1:[0-9]+',endpoint)
    assert h.wait_for(lambda: sp.run(['podman','exec',pg,'pg_isready','-h','127.0.0.1','-U','shadow_probe'],stdout=sp.DEVNULL,stderr=sp.DEVNULL).returncode==0,30)
    sources=[]; lanes=[]
    for n in range(3):
        db=f'shadow_{n}'
        label=f'synthetic-{n}'
        path=top/label; path.mkdir()
        (path/'static').mkdir()
        out=path/'generations';out.mkdir()
        sql('postgres',f'CREATE DATABASE {db}')
        url=f'postgres://shadow_probe:fixture-only@{endpoint}/{db}'
        env={'RUST_MIN_STACK':'8388608','RUST_LOG':'info','DATABASE_URL':url,
             'ANATASE_EXPECTED_DATABASE_NAME':db,'ANATASE_STARTUP_MIGRATION_MODE':'verify'}
        checked([cache/'migrate'],env=env,cwd=path)
        shadow=path/'shadow.db'; snap=path/'snapshot.jsonl'
        sql(db,f"""
          INSERT INTO telegram_user_profiles (telegram_user_id,first_name) VALUES (6000000001,'Fixture{n}');
          INSERT INTO telegram_messages (chat_id,message_id,user_id,text)
            VALUES ({h.CHAT_ID},17,6000000001,'Synthetic corpus fixture {n}');
        """)
        table_args=['--table','telegram_user_profiles','--table','telegram_messages']
        migration(url,['install-capture',*table_args])
        export=migration(url,['export','--out',str(snap),*table_args])
        target=['--snapshot',str(snap),'--turso-path',str(shadow)]
        migration(url,['import',*target])
        assert 'audit ok=true' in migration(url,['audit',*target])
        pin={'instance_id':label,'scope_chat_id':h.CHAT_ID,
             'snapshot_id':word(export,'id='),'capture_seq':int(word(export,'watermark='))}
        sources.append({'pin':pin,'audited_file':str(shadow),'output_parent':str(out)})
        lanes.append((db,label,path,env))
    source=top/'source.json'; ready=top/'ready.json'
    source.write_text(json.dumps(sources))
    assert checked([tool,'prepare',source,ready]).strip()=='ready_instances=3'
    entries=json.loads(ready.read_text())
    for entry in entries:
        assert 'shadow_ready' in checked([tool,'check',ready,entry['pin']['instance_id'],str(h.CHAT_ID)])
    bad([tool,'prepare',source,ready],'already exists')
    poison=top/'wrong.json'
    # The canonical inode check rejects hardlinked duplicate *source* paths,
    # even with different filename and instance; no ready output is created.
    aliased=top/'second-name.db'; os.link(sources[0]['audited_file'],aliased)
    bad_sources=[sources[0],{**sources[1],'audited_file':str(aliased)}]
    poison.write_text(json.dumps(bad_sources))
    rejected=top/'rejected.json'
    bad([tool,'prepare',poison,rejected],'duplicate shadow path')
    assert not rejected.exists()
    # Existing sibling file missing only affects its owner; location hashes
    # are not mistaken for identity, and use of an old pin is rejected.
    missing=top/'missing.json'
    wrong=[entries[0],{**entries[1],'index_file':str(top/'gone.db')},entries[2]]
    missing.write_text(json.dumps(wrong))
    bad([tool,'check',missing,'synthetic-1',str(h.CHAT_ID)],'resolve shadow path')
    assert 'shadow_ready' in checked([tool,'check',missing,'synthetic-0',str(h.CHAT_ID)])
    assert 'shadow_ready' in checked([tool,'check',missing,'synthetic-2',str(h.CHAT_ID)])
    bad([tool,'check',ready,'synthetic-0',str(h.CHAT_ID-1)],'scope mismatch')
    pinned=[{**entries[0],'pin':{**entries[0]['pin'],'capture_seq':8}},entries[1],entries[2]]
    poison.write_text(json.dumps(pinned))
    bad([tool,'check',poison,'synthetic-0',str(h.CHAT_ID)],'generation metadata does not match')
    swapped=[{**entries[0],'index_file':entries[1]['index_file']},
             {**entries[1],'index_file':entries[0]['index_file']},entries[2]]
    poison.write_text(json.dumps(swapped))
    bad([tool,'check',poison,'synthetic-0',str(h.CHAT_ID)],'generation metadata does not match')
    print("3-generation manifest, alias/scope/swapped identity/stale/failure controls PASS",flush=True)
    for n,(db,label,path,env) in enumerate(lanes):
        fixture=h.MockBotApi(); fixture.refresh_latch.set()
        server=ThreadingHTTPServer(('127.0.0.1',0),h.make_handler(fixture))
        servers.append(server)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        cfg=h.build_config(path)
        prompt=path/'fixture-prompt.txt'; prompt.write_text('Synthetic startup fixture only.')
        cfg.write_text(cfg.read_text().replace('id = "nedonews"',f'id = "{label}"')
           .replace('builtin:nedonews_ask',str(prompt)).replace('builtin:nedonews_changelog',str(prompt)))
        clean=path/'synthetic.env'; clean.write_text('')
        app_env={**env,'LLM_PROFILES_PATH':str(cfg),'ENV_FILE':str(clean),
                 'TELOXIDE_API_URL':f'http://127.0.0.1:{server.server_address[1]}/',
                 'TELOXIDE_TOKEN':'123456:fixture','ANATASE_TURSO_SHADOW_MANIFEST':str(ready),
                 'CHAT_INVITE_URL':'https://t.me/+fixture'}
        app_env.update({k:'fixture' for k in ['GEMINI_API_KEY','OLLAMA_API_KEY','GROQ_API_KEY','CEREBROS_API_KEY','CEREBRAS_API_KEY','OPENROUTER_API_KEY','OPENAI_COMPAT_API_KEY','CLOUDFLARE_API_TOKEN','CLOUDFLARE_ACCOUNT_ID']})
        if n==0:
            failed=sp.run([app],env={**app_env,'ANATASE_OPS_BACKEND':'turso'},cwd=path,capture_output=True,text=True,timeout=10)
            assert failed.returncode==1 and 'supports only postgres' in failed.stderr,failed
            assert not fixture.effects
            blocked=sp.run([app],env={**app_env,'ANATASE_TURSO_SHADOW_MANIFEST':str(poison)},cwd=path,capture_output=True,text=True,timeout=10)
            assert blocked.returncode==1 and 'generation metadata does not match' in blocked.stderr,blocked
            assert not fixture.effects
        log=path/'app.log'
        with log.open('w') as stream:
            p=sp.Popen([app],env=app_env,cwd=path,stdout=stream,stderr=sp.STDOUT);procs.append(p)
        if not h.wait_for(lambda: fixture.get_updates_calls!=0 or p.poll() is not None,30) or p.poll() is not None:
            raise RuntimeError(log.read_text())
        assert 'optional Turso shadow lexical check passed' in log.read_text()
        fixture.message_update(501,5000000001,f'isolated incoming instance {n}')
        assert h.wait_for(lambda: sql(db,f'SELECT count(*) FROM telegram_messages WHERE chat_id={h.CHAT_ID} AND message_id=501')=='1',20),log.read_text()
        assert sql(db,f'SELECT text FROM telegram_messages WHERE chat_id={h.CHAT_ID} AND message_id=501')==f'isolated incoming instance {n}'
        assert 'shadow_ready' in checked([tool,'check',ready,label,str(h.CHAT_ID)])
        print(f'{label} actual shadow startup + Telegram poll + PG archive PASS',flush=True)
finally:
    for p in procs:
        if p.poll() is None: p.send_signal(signal.SIGTERM)
    for p in procs:
        try: p.wait(timeout=20)
        except sp.TimeoutExpired: p.kill();p.wait()
    for server in servers: server.shutdown()
    if pg: checked(['podman','rm','-f',pg])
    tmp.cleanup()
