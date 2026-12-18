-- Shadow-наблюдения эмбеддингов стикеров от свежих авторов: группировка
-- рекламных шаблонов по визуальной близости. Никаких санкций этот слой не
-- разрешает; строки только фиксируют факт и вектор для кластерного анализа.
create table public.sticker_message_embeddings (
    chat_id bigint not null,
    telegram_user_id bigint not null,
    message_id integer not null,
    sticker_file_unique_id text not null,
    sticker_file_id text not null,
    pack_name text,
    embedding vector(512),
    embedding_model text,
    status text not null default 'pending'
        check (status in ('pending', 'processing', 'retry_wait', 'ready', 'failed')),
    attempts integer not null default 0,
    next_attempt_at timestamptz not null default now(),
    processing_started_at timestamptz,
    lease_expires_at timestamptz,
    error_kind text,
    lease_reclaim_count integer not null default 0 check (lease_reclaim_count >= 0),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    primary key (chat_id, message_id, sticker_file_unique_id),
    foreign key (chat_id, message_id)
        references public.telegram_messages(chat_id, message_id) on delete cascade,
    check ((status = 'ready') = (embedding is not null and embedding_model is not null))
);

create index sticker_message_embeddings_claim_idx
    on public.sticker_message_embeddings (next_attempt_at, created_at)
    where status in ('pending', 'retry_wait');

create index sticker_message_embeddings_ready_hnsw_idx
    on public.sticker_message_embeddings using hnsw (embedding vector_cosine_ops)
    where status = 'ready';
