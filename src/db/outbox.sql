create table notification_outbox (
  id uuid primary key default gen_random_uuid(),
  job_id uuid not null references jobs(id) on delete cascade,
  available_at timestamptz not null default now()
);
create index notification_outbox_available_idx on notification_outbox (available_at, id);
