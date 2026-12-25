create table parcel_summary (
    parcel_id uuid primary key,
    expected_delivery_at timestamptz,
    delivered_at timestamptz
);
