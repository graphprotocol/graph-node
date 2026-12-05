alter table public.compress_blocks_progress
  drop column since_vacuum,
  drop column rows_since_vacuum;
