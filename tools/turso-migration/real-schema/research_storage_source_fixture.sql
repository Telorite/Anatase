-- Source research storage facts only, after exact first-comment fixture.
SET timezone='Europe/Helsinki';
INSERT INTO search_runs(post_comment_job_id,status,skipped_reason,latency_ms,queries,results,created_at)
VALUES(1,'completed',NULL,42,'["synthetic query"]','[{"exact":9007199254740993}]','2026-01-01 02:01:00+02'),
(1,'skipped','synthetic skip',0,'[]','[]','2026-01-01 02:01:01+02'),
(8,'completed',NULL,10,'[]','[]','2026-01-01 02:01:02+02');
INSERT INTO search_runs(post_comment_job_id,status) VALUES(1,'deleted reservation');
DELETE FROM search_runs WHERE status='deleted reservation';
BEGIN;INSERT INTO search_runs(post_comment_job_id,status) VALUES(1,'rolled back reservation');ROLLBACK;
INSERT INTO chat_research_runs(post_comment_job_id,plan,retrieval_candidates,expanded_contexts,used_chat_message_ids,evidence_rejection_reason,created_at,updated_at)
VALUES(1,'{"kind":"synthetic"}','[{"candidate":"fixture"}]','[{"context":"fixture"}]',ARRAY[101,-2147483648,2147483647],NULL,'2026-01-01 02:01:00+02','2026-01-01 02:01:01+02'),
(8,'{}','[]','[]',ARRAY[]::integer[],'synthetic no evidence','2026-01-01 02:01:01+02','2026-01-01 02:01:02+02'),
(NULL,NULL,'[]','[]',ARRAY[]::integer[],'independent fixture 1','2026-01-01 02:01:01+02','2026-01-01 02:01:01+02'),
(NULL,NULL,'[]','[]',ARRAY[102],'independent fixture 2','2026-01-01 02:01:01+02','2026-01-01 02:01:01+02');
INSERT INTO chat_research_runs(post_comment_job_id,evidence_rejection_reason) VALUES(NULL,'deleted reservation');
DELETE FROM chat_research_runs WHERE evidence_rejection_reason='deleted reservation';
BEGIN;INSERT INTO chat_research_runs(post_comment_job_id,evidence_rejection_reason) VALUES(NULL,'rolled back reservation');ROLLBACK;
