-- The shadow metric is an exact count of distinct authors within a fixed
-- radius, not an approximate nearest-neighbour sample. Narrow the rows by
-- model and time before calculating distances.
create index sticker_message_embeddings_ready_model_created_idx
    on public.sticker_message_embeddings (embedding_model, created_at)
    where status = 'ready';

-- No shipped query uses this ANN index. Keep the prior migration immutable
-- so installations which already saw it can apply this follow-up.
drop index public.sticker_message_embeddings_ready_hnsw_idx;
