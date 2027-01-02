#!/usr/bin/env python3
"""Synthetic-only tests for provenance compare, duplicates and exact binary payload."""
import json,struct,tempfile,unittest
from pathlib import Path
from verify_source_provenance import journal,copy_multiset,MAGIC

class ProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.root=Path(self.temp.name)
    def tearDown(self):
        self.temp.cleanup()
    def write(self,name,data):
        p=self.root/name;p.write_bytes(data);return p
    def journal_bytes(self,rows):
        return json.dumps({"format":"anatase-source-journals-v1","journals":{"_sqlx_migrations":rows,"_anatase_poll_migrations":[]}}).encode()
    def test_journal_types_and_exact_restore(self):
        r={"version":9007199254740993,"description":"синтетика","installed_on":"2026-01-01T00:00:00.123456Z","success":True,"checksum_hex":"00ff80","execution_time":-1}
        a=journal(self.write("journal-a",self.journal_bytes([r])))
        b=journal(self.write("journal-b",self.journal_bytes([dict(reversed(list(r.items()))) ])))
        self.assertEqual(a["typed_sha256"],b["typed_sha256"])
        bad=r|{"checksum_hex":"00ff81"}
        self.assertNotEqual(a["typed_sha256"],journal(self.write("journal-c",self.journal_bytes([bad])))["typed_sha256"])
        for invalid in [[r,r],[r|{"success":1}],[r|{"version":True}],[r|{"checksum_hex":"zz"}],[r|{"installed_on":"infinity"}]]:
            with self.assertRaises((ValueError,TypeError)):journal(self.write("bad",self.journal_bytes(invalid)))
    def payload(self,rows):
        result=bytearray(MAGIC+struct.pack(">II",0,0))
        for row in rows:
            result+=struct.pack(">h",len(row))
            for item in row:
                result+=struct.pack(">i",-1 if item is None else len(item))
                if item is not None:result+=item
        return bytes(result+struct.pack(">h",-1))
    def test_archive_multiset_duplicates_and_null(self):
        # Distinguish NULL, empty bytes, non-UTF8 binary, and repeated tuples.
        a=(None,b"\x00\xff");b=(b"",b"\x00\xff")
        p=self.write("a.copy",self.payload([a,b,a]))
        q=self.write("b.copy",self.payload([b,a,a]))
        x=copy_multiset(p,2,self.root);y=copy_multiset(q,2,self.root)
        self.assertNotEqual(x["artifact_sha256"],y["artifact_sha256"])
        self.assertEqual(x["binary_multiset_sha256"],y["binary_multiset_sha256"])
        self.assertEqual(x["row_count"],3)
        z=copy_multiset(self.write("lost.copy",self.payload([a,b])),2,self.root)
        self.assertNotEqual(x["binary_multiset_sha256"],z["binary_multiset_sha256"])
        for bad in [self.payload([a])[:-1],self.payload([a])+b"extra",MAGIC+struct.pack(">II",0x10000,0)+struct.pack(">h",-1),self.payload([(b"a",)])]:
            with self.assertRaises(ValueError):copy_multiset(self.write("bad.copy",bad),2,self.root)

if __name__=='__main__':unittest.main()
