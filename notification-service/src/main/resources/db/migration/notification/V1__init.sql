create table notification (
    id bigserial primary key,
    parcel_id uuid not null,
    recipient text not null,
    message text not null,
    created_at timestamptz not null default now()
);

create table processed_event (
    event_id uuid primary key,
    processed_at timestamptz not null default now()
);
