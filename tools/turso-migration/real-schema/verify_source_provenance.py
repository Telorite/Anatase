#!/usr/bin/env python3
"""Offline source provenance verification. Inputs are already authorized backup artifacts.

No database/network access. Never prints rows, descriptions, checksums or archive values.
Binary multiset comparison is evidence only if source and restore type-send encodings
were independently verified stable for the exact relation and source-compatible PG.
"""
import argparse
import datetime
import hashlib
import os
import json
import re
import sqlite3
import struct
import tempfile
from pathlib import Path

JOURNALS = {"_sqlx_migrations", "_anatase_poll_migrations"}
FIELDS = {"version","description","installed_on","success","checksum_hex","execution_time"}
FORMAT = "anatase-source-journals-v1"
MAGIC = b"PGCOPY\n\xff\r\n\x00"

def require(ok, message):
    if not ok:
        raise ValueError(message)

def no_duplicate_keys(pairs):
    out={}
    for key,value in pairs:
        require(key not in out,"duplicate JSON key")
        out[key]=value
    return out

def integer(v):
    return type(v) is int and -(2**63)<=v<2**63

def journal(path):
    raw=Path(path).read_bytes()
    obj=json.loads(raw,object_pairs_hook=no_duplicate_keys)
    require(type(obj) is dict and set(obj)=={"format","journals"} and obj["format"]==FORMAT, "invalid source journals format")
    data=obj["journals"]
    require(type(data) is dict and set(data)==JOURNALS,"source journals missing/extra table")
    counts={}
    for name in sorted(data):
        rows=data[name]
        require(type(rows) is list,"source journal rows not array")
        prev=None
        for row in rows:
            require(type(row) is dict and set(row)==FIELDS,"invalid source journal field set")
            require(integer(row["version"]) and integer(row["execution_time"]),"invalid source signed bigint")
            require(prev is None or prev<row["version"],"source journal PK not strictly ascending")
            prev=row["version"]
            require(type(row["description"]) is str and type(row["success"]) is bool,"invalid source description/success type")
            timestamp=row["installed_on"]
            require(type(timestamp) is str and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z",timestamp) is not None,"invalid source installed timestamp")
            datetime.datetime.strptime(timestamp,"%Y-%m-%dT%H:%M:%S.%fZ")
            checksum=row["checksum_hex"]
            # Preserve even invalid/failed historical checksums for diagnosis;
            # exact source migrate --check remains separate cutover admission.
            require(type(checksum) is str and len(checksum)%2==0 and re.fullmatch(r"[0-9a-f]*",checksum) is not None,"invalid source bytea encoding")
        counts[name]=len(rows)
    canonical=json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode("utf-8")
    return {"artifact_sha256":hashlib.sha256(raw).hexdigest(),"typed_sha256":hashlib.sha256(canonical).hexdigest(),"row_counts":counts}

def exact(f,n):
    require(n>=0 and n<=os.fstat(f.fileno()).st_size-f.tell(),"truncated binary COPY stream")
    value=f.read(n)
    require(len(value)==n,"truncated binary COPY stream")
    return value

def copy_multiset(path, fields, temp_root):
    # Store sorted raw tuple records and multiplicities on private disk,
    # not row-order dependent or in-memory corpus materialization.
    require(0<fields<=32767,"invalid expected field count")
    source_hash=hashlib.sha256()
    rows=0
    with tempfile.TemporaryDirectory(prefix="source-provenance-",dir=temp_root) as tmp:
        db=sqlite3.connect(Path(tmp)/"sort.db")
        try:
            db.execute("CREATE TABLE tuples (record BLOB PRIMARY KEY, occurrences INTEGER NOT NULL) WITHOUT ROWID")
            with open(path,"rb") as f:
                def read(n):
                    value=exact(f,n);source_hash.update(value);return value
                require(read(len(MAGIC))==MAGIC,"invalid binary COPY signature")
                flags,extlen=struct.unpack(">II",read(8))
                require(flags==0 and extlen==0,"unsupported binary COPY flags/extension")
                while True:
                    count_bytes=read(2);count=struct.unpack(">h",count_bytes)[0]
                    if count==-1:
                        require(f.read(1)==b"","trailing binary COPY data")
                        break
                    require(count==fields,"binary COPY field count drift")
                    record=bytearray(count_bytes)
                    for _ in range(count):
                        length_bytes=read(4);length=struct.unpack(">i",length_bytes)[0]
                        require(length>=-1,"invalid binary COPY value length")
                        record+=length_bytes
                        if length>=0:
                            record+=read(length)
                    db.execute("INSERT INTO tuples(record,occurrences) VALUES(?,1) ON CONFLICT(record) DO UPDATE SET occurrences=occurrences+1",(bytes(record),))
                    rows+=1
                db.commit()
            digest=hashlib.sha256(b"anatase-binary-copy-multiset-v1\x00")
            digest.update(struct.pack(">Q",fields))
            for record,n in db.execute("SELECT record,occurrences FROM tuples ORDER BY record"):
                digest.update(struct.pack(">Q",len(record)));digest.update(record);digest.update(struct.pack(">Q",n))
            return {"artifact_sha256":source_hash.hexdigest(),"binary_multiset_sha256":digest.hexdigest(),"row_count":rows,"field_count":fields}
        finally:
            db.close()

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='mode',required=True)
    j=sub.add_parser('journals')
    j.add_argument('source');j.add_argument('restored')
    c=sub.add_parser('archive-copy')
    c.add_argument('source');c.add_argument('restored');c.add_argument('--fields',type=int,required=True);c.add_argument('--temp-root',required=True)
    args=parser.parse_args()
    if args.mode=='journals':
        a=journal(args.source);b=journal(args.restored)
        require(a["typed_sha256"]==b["typed_sha256"] and a["row_counts"]==b["row_counts"],"restored typed source journal mismatch")
        result={"match":True,"mode":"typed-source-journals","source":a,"restored":b,
                "migration_check_separate":True,"native_ledger_supported":False}
    else:
        a=copy_multiset(args.source,args.fields,args.temp_root);b=copy_multiset(args.restored,args.fields,args.temp_root)
        require(a["binary_multiset_sha256"]==b["binary_multiset_sha256"] and a["row_count"]==b["row_count"],"restored binary archive multiset mismatch")
        result={"match":True,"mode":"binary-copy-multiset","source":a,"restored":b,
                "source_type_encoding_compatibility_separate":True,"native_runtime_supported":False}
    print(json.dumps(result,sort_keys=True))

if __name__=="__main__":
    try:
        main()
    except (ValueError,TypeError,KeyError,OverflowError,OSError,sqlite3.Error) as exc:
        # Avoid path/row values in diagnostics. Error class signals refusal.
        raise SystemExit("source provenance verification refused: "+type(exc).__name__)
