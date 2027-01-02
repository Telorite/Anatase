-- Run at fixed client timezone; no sensitive data, synthetic fixture only.
SELECT jsonb_build_object(
 'items',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM item t),
 'children',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM child t),
 'history',(SELECT jsonb_agg(to_jsonb(t) ORDER BY name,data,n) FROM private_fixture.historical t),
 'allocator',(SELECT jsonb_build_array(last_value,is_called) FROM item_id_seq),
 'extensions',(SELECT jsonb_object_agg(extname,extversion) FROM pg_extension),
 'database',(SELECT jsonb_build_array(encoding,datlocprovider,datcollate,datctype,datcollversion) FROM pg_database WHERE datname=current_database()),
 'fk',(SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='child'::regclass AND contype='f'),
 'check',(SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='child'::regclass AND contype='c'),
 'indexes_valid',NOT EXISTS(SELECT 1 FROM pg_index WHERE NOT indisvalid OR NOT indisready),
 'reader_view',has_table_privilege('synthetic_restore_reader','public.readable_items','SELECT'),
 'reader_table',has_table_privilege('synthetic_restore_reader','public.item','SELECT'),
 'private_denied',NOT has_schema_privilege('synthetic_restore_reader','private_fixture','USAGE'));
