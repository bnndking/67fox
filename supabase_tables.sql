-- Run this in Supabase → SQL Editor

-- FBS accounts (one per user)
create table if not exists fbs_accounts (
  id                uuid primary key default gen_random_uuid(),
  user_id           uuid references auth.users(id) on delete cascade unique,
  fbs_account       text not null,
  fbs_server        text not null,
  fbs_password_enc  text not null,
  meta_account_id   text,
  connected         boolean default true,
  updated_at        timestamptz default now(),
  created_at        timestamptz default now()
);

-- Trade logs
create table if not exists trade_logs (
  id          uuid primary key default gen_random_uuid(),
  user_id     uuid references auth.users(id) on delete cascade,
  symbol      text,
  action      text,
  volume      numeric,
  status      text default 'open',
  ticket      text,
  profit      numeric,
  error       text,
  time        text,
  created_at  timestamptz default now()
);

-- Row Level Security — users only see their own data
alter table fbs_accounts enable row level security;
alter table trade_logs enable row level security;

create policy "own fbs account" on fbs_accounts
  for all using (auth.uid() = user_id);

create policy "own trade logs" on trade_logs
  for all using (auth.uid() = user_id);
