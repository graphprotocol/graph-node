-- How many bytes of blocks, in how many rows, `graphman chain compress-blocks`
-- rewrote since its last VACUUM, so that a run that stopped is not forgotten
alter table public.compress_blocks_progress
  add column since_vacuum      int8 not null default 0,
  add column rows_since_vacuum int8 not null default 0;
