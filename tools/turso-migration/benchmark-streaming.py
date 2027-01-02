#!/usr/bin/env python3
"""Synthetic local comparison, no live data. All generated payloads disposable."""
import os, sys, json, time, subprocess, sqlite3, shutil, hashlib
from pathlib import Path
from contextlib import closing
base, fresh = sys.argv[1:3]
image = "docker.io/pgvector/pgvector:0.8.2-pg16-bookworm"
out = Path(sys.argv[3])
numeric_native = "--numeric-native" in sys.argv[4:]
batch_size=next((arg.split("=",1)[1] for arg in sys.argv[4:] if arg.startswith("--batch-size=")),"1000")
assert batch_size.isdigit() and int(batch_size)>0
sizes=next((tuple(int(v) for v in arg.split("=",1)[1].split(",")) for arg in sys.argv[4:] if arg.startswith("--rows=")),(100000,200000))
assert sizes and all(n in (100000,200000) for n in sizes)
streamed_native = "--stream-native" in sys.argv[4:] or numeric_native
interrupt_native = "--interrupt-native" in sys.argv[4:]
export_command = "export-native-ordered" if numeric_native else "export"
schema_command = "capture-native-schema-streamed" if streamed_native else "capture-native-schema"
import_command = "import-native-streamed" if streamed_native else "import-native"
out.mkdir(exist_ok=False)
print(json.dumps({"benchmark_config":{"streamed_native":streamed_native,"numeric_native":numeric_native,"batch_size":int(batch_size),"rows":sizes,"tmpdir":os.environ.get("TMPDIR","<unset>")}}),flush=True)
def run(*a, **kw):
    return subprocess.check_output(a, text=True, **kw).strip()
def measured(label, binary, env, *args, injected_failure=False):
    with (out / (label + ".log")).open("w") as log:
        begin = time.monotonic()
        p = subprocess.Popen([binary, *args], env=env, stdout=log, stderr=subprocess.STDOUT)
        _, status, usage = os.wait4(p.pid, 0)
        p.returncode = os.waitstatus_to_exitcode(status)
        result = dict(label=label, elapsed_s=round(time.monotonic()-begin,3), maxrss_kib=usage.ru_maxrss, exit=p.returncode)
        print(json.dumps(result), flush=True)
        if injected_failure:
            assert p.returncode != 0 and "injected interruption" in (out/(label+".log")).read_text()
        elif p.returncode:
            raise RuntimeError(label + " failed, see log")
def info(path, expected_count, numeric=False):
    # Independent exact synthetic row oracle outside measured processes.
    # No commutative-hash approximation when the row order changes.
    seen=bytearray(expected_count+1)
    n=0
    with path.open() as f:
        header=json.loads(f.readline())
        for line in f:
            row=json.loads(line)
            values=row["values"]
            key=values["id"]["v"]
            assert values["id"]["k"]=="int" and type(key) is int and 1<=key<=expected_count and not seen[key]
            assert values["payload"]==dict(k="text",v=hashlib.md5(str(key).encode()).hexdigest()*4)
            seen[key]=1
            n+=1
            if numeric:
                assert key==n
    assert n==expected_count
    return dict(header_digest=header["rows_sha256"], rows=n, bytes=path.stat().st_size, order=header.get("row_order","legacy"))
c=run("podman","run","--pull=never","--detach","--publish","127.0.0.1::5432","--env","POSTGRES_DB=synthetic","--env","POSTGRES_USER=synthetic","--env","POSTGRES_PASSWORD=synthetic-local-only",image)
try:
    port=run("podman","port",c,"5432/tcp").rsplit(":",1)[1]
    for _ in range(60):
        if subprocess.run(["podman","exec",c,"pg_isready","-U","synthetic","-d","synthetic"],stdout=subprocess.DEVNULL).returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("PG failed startup")
    env=dict(os.environ,DATABASE_URL=f"postgres://synthetic:synthetic-local-only@127.0.0.1:{port}/synthetic?sslmode=disable")
    for n in sizes:
        table=f"rows_{n}"
        sql=f"CREATE TABLE {table}(id bigint PRIMARY KEY,payload text NOT NULL); INSERT INTO {table} SELECT n,repeat(md5(n::text),4) FROM generate_series(1,{n}) n;"
        run("podman","exec",c,"psql","-v","ON_ERROR_STOP=1","-U","synthetic","-d","synthetic","-c",sql)
        run(fresh,"install-capture","--table",table,env=env)
        old=out/f"old_{n}.jsonl"
        new=out/f"new_{n}.jsonl"
        measured(f"legacy-export-{n}",base,env,"export","--table",table,"--out",str(old))
        measured(f"stream-export-{n}",fresh,env,export_command,"--table",table,"--out",str(new))
        b, f=info(old,n), info(new,n,numeric_native)
        assert b["rows"] == f["rows"] == n, (b,f)
        if not numeric_native:
            assert b["header_digest"] == f["header_digest"], (b,f)
        else:
            assert f["order"]=="integer_pk_numeric_v1", f
        print(json.dumps({"rows":n,"legacy":b,"streamed":f}),flush=True)
        old.unlink()
        if n==100000 or streamed_native:
            ref=out/f"reference-{n}.db"
            with closing(sqlite3.connect(ref)) as db:
                db.execute(f"CREATE TABLE {table}(id INTEGER PRIMARY KEY,payload TEXT NOT NULL)")
            target=out/f"target-{n}.db"
            shutil.copyfile(ref,target)
            manifest=out/f"schema-{n}.json"
            measured(f"native-schema-{n}",fresh,env,schema_command,"--snapshot",str(new),"--reference-path",str(ref),"--out",str(manifest))
            measured(f"native-import-{n}",fresh,env,import_command,"--snapshot",str(new),"--native-manifest",str(manifest),"--turso-path",str(target),"--target-quiesced","true","--batch-size",batch_size)
            measured(f"native-resume-{n}",fresh,env,import_command,"--snapshot",str(new),"--native-manifest",str(manifest),"--turso-path",str(target),"--target-quiesced","true","--batch-size",batch_size)
            print(json.dumps({"target_storage":n,
                "files":{suffix or "db":Path(str(target)+suffix).stat().st_size for suffix in ("","-wal","-shm") if Path(str(target)+suffix).exists()},
                "snapshot_bytes":new.stat().st_size,
                "private_import_spool_bytes":new.stat().st_size if streamed_native else None,
            }),flush=True)
            if interrupt_native and n==100000:
                interrupted=out/f"interrupted-{n}.db"
                shutil.copyfile(ref,interrupted)
                args=(import_command,"--snapshot",str(new),"--native-manifest",str(manifest),"--turso-path",str(interrupted),"--target-quiesced","true","--batch-size",batch_size)
                measured(f"native-interrupt-{n}",fresh,env,*args,"--fail-after-batches","1",injected_failure=True)
                with closing(sqlite3.connect(interrupted.as_uri()+"?mode=ro",uri=True)) as db:
                    rows=db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                    ledger=db.execute("SELECT count(*) FROM _turso_migration_batches").fetchone()[0]
                    complete=db.execute("SELECT count(*) FROM _turso_migration_meta WHERE key='snapshot_import_complete'").fetchone()[0]
                    assert (rows,ledger,complete)==(int(batch_size),1,0),(rows,ledger,complete)
                print(json.dumps({"injected_boundary":n,"rows":rows,"ledger_batches":ledger,"complete_marker":complete}),flush=True)
                measured(f"native-resume-interrupted-{n}",fresh,env,*args)
                with closing(sqlite3.connect(interrupted.as_uri()+"?mode=ro",uri=True)) as db:
                    assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]==n
                    assert db.execute("SELECT count(*) FROM _turso_migration_meta WHERE key='snapshot_import_complete'").fetchone()[0]==1
                print(json.dumps({"resumed_boundary":n,"complete_marker":1}),flush=True)
        new.unlink()
finally:
    subprocess.run(["podman","rm","--force",c],stdout=subprocess.DEVNULL)
