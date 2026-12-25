create table parcel (
    parcel_id uuid primary key,
    customer_email text not null,
    status text not null,
    last_scan_at timestamptz
);
create table scan (
    event_id uuid primary key,
    parcel_id uuid not null references parcel,
    status text not null,
    location text not null,
    occurred_at timestamptz not null
);
create index scan_parcel on scan(parcel_id, occurred_at);

create table outbox (
    id bigserial primary key,
    topic text not null,
    msg_key text not null,
    payload text not null
);

create table processed_event (
    event_id uuid primary key,
    processed_at timestamptz not null default now()
);
