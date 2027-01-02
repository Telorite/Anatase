#!/usr/bin/env python3
"""Synthetic SQLite online backup, preserving committed WAL rows, no production inputs."""
import json
from pathlib import Path
import sqlite3
import sys

p=Path(sys.argv[1]); src=p/'sqlite-source.db'; bak=p/'sqlite-backup.db'
for path in (src,bak):
    if path.exists(): raise SystemExit('refusing existing synthetic fixture')
with sqlite3.connect(src) as a:
    assert a.execute('PRAGMA journal_mode=WAL').fetchone()==('wal',)
    a.execute('PRAGMA wal_autocheckpoint=0')
    a.execute('PRAGMA foreign_keys=ON')
    a.executescript('CREATE TABLE parent(id INTEGER PRIMARY KEY, data BLOB); CREATE TABLE child(id INTEGER PRIMARY KEY,parent INTEGER REFERENCES parent(id));')
    a.executemany('INSERT INTO parent VALUES(?,?)',[(1,b'\0\xff'),(2,b''),(3,None)])
    a.executemany('INSERT INTO child VALUES(?,?)',[(1,1),(2,2)])
    a.commit()
    wal=Path(str(src)+'-wal'); assert wal.exists() and wal.stat().st_size>0
    before={'source_main_bytes':src.stat().st_size,'source_wal_bytes':wal.stat().st_size}
    with sqlite3.connect(bak) as b:
        a.backup(b)
        b.execute('PRAGMA foreign_keys=ON')
        assert b.execute('PRAGMA integrity_check').fetchall()==[('ok',)]
        assert b.execute('PRAGMA foreign_key_check').fetchall()==[]
        for table in ('parent','child'):
            query=f'SELECT * FROM {table} ORDER BY id'
            assert a.execute(query).fetchall()==b.execute(query).fetchall()
        a.execute('INSERT INTO child VALUES(3,3)');a.commit()
        assert b.execute('SELECT count(*) FROM child').fetchone()==(2,)
        before.update({'restored_rows':5,'later_source_rows_excluded':1,'integrity_ok':True,'backup_bytes':bak.stat().st_size,'synthetic_only':True})
print(json.dumps(before,sort_keys=True))
