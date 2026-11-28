create table challenge (
    id uuid primary key,
    version integer not null check (version > 0),
    definition jsonb not null,
    status text not null check (status in ('DRAFT', 'PUBLISHED', 'CLOSED')),
    starts_at timestamptz,
    created_at timestamptz not null,
    updated_at timestamptz not null
);

create index challenge_catalog on challenge (status, created_at, id);

create table participation (
    id uuid primary key,
    challenge_id uuid not null references challenge(id),
    user_id uuid not null,
    progress_current integer not null default 0 check (progress_current >= 0),
    progress_target integer check (progress_target > 0),
    completion_count integer not null default 0 check (completion_count >= 0),
    joined_at timestamptz not null,
    last_completed_at timestamptz,
    unique (challenge_id, user_id)
);

create index participation_history on participation (user_id, joined_at desc, id desc);

create table completion (
    id uuid primary key,
    participation_id uuid not null references participation(id),
    sequence integer not null check (sequence > 0),
    cycle date,
    completed_at timestamptz not null,
    unique (participation_id, sequence),
    unique nulls not distinct (participation_id, cycle)
);

create table completion_outbox (
    id uuid primary key,
    participation_id uuid not null references participation(id),
    sequence integer not null,
    payload jsonb not null,
    created_at timestamptz not null,
    published_at timestamptz,
    foreign key (participation_id, sequence) references completion(participation_id, sequence)
);

create index completion_outbox_pending on completion_outbox (created_at, id) where published_at is null;

create table progress_inbox (
    event_id uuid not null,
    challenge_id uuid not null references challenge(id),
    user_id uuid not null,
    created_at timestamptz not null,
    primary key (event_id, challenge_id, user_id)
);

create table idempotency_request (
    user_id uuid not null,
    request_key uuid not null,
    fingerprint text not null,
    response jsonb not null,
    created_at timestamptz not null default now(),
    primary key (user_id, request_key)
);
