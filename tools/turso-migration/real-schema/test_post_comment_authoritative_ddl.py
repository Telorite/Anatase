#!/usr/bin/env python3
"""Static synthetic malformed parent schema candidates; no database."""
import unittest
from check_post_comment_authoritative_ddl import ROOT, parent_fragment, validate_candidate


class ParentResolutionTests(unittest.TestCase):
    def test_exact_writer_parent_only(self):
        full=(ROOT/'first_comment_snapshot_native.sql').read_text()
        expected=parent_fragment(full)
        self.assertEqual(len(expected),7)
        validate_candidate((ROOT/'research_storage_snapshot_native.sql').read_text(),expected)
        validate_candidate('CREATE TABLE other (id INTEGER PRIMARY KEY);\n'+full,expected)
        for bad in [
            (ROOT/'post_comment_jobs_read_dependency.sql').read_text(),
            full.replace("DEFAULT 'pending'","DEFAULT 'failed'",1),
            full.replace("CREATE INDEX post_comment_jobs_sent_at_idx ON post_comment_jobs(discussion_chat_id,sent_at) WHERE status='sent';",''),
            full+'\nCREATE UNIQUE INDEX surprise ON post_comment_jobs(status);',
            full+'\nCREATE TABLE IF NOT EXISTS "post_comment_jobs" (id INTEGER);',
            full+'\nDROP TABLE post_comment_jobs;',
        ]:
            with self.assertRaises(ValueError):
                validate_candidate(bad, expected)


if __name__=='__main__':
    unittest.main()
