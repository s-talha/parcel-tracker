create table orders (
    parcel_id uuid primary key,
    customer_email text not null,
    destination text not null,
    expected_delivery_at timestamptz not null,
    created_at timestamptz not null
);

create table outbox (
    id bigserial primary key,
    topic text not null,
    msg_key text not null,
    payload text not null
);
