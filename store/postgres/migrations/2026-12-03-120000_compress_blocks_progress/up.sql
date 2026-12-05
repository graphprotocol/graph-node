-- How far `graphman chain compress-blocks` got for the blocks of a chain
create table public.compress_blocks_progress(
  -- the schema that holds the chain's blocks, like chain7
  namespace    text primary key,
  -- how the blocks are being stored, like 'zstd:1' or 'none'
  compression  text not null,
  -- all blocks with a smaller number have been rewritten
  next_block   int8 not null,
  last_block   int8 not null,
  -- blocks that were locked or changed and need to be tried again
  retry        bytea[] not null default '{}',
  -- blocks left as they were since they were locked or changed each time
  skipped      int8 not null default 0,
  -- blocks left as they were since they could not be converted
  failed       int8 not null default 0,
  -- bytes of blocks, in how many rows, rewritten since the last VACUUM, so
  -- that a run that stopped is not forgotten
  since_vacuum      int8 not null default 0,
  rows_since_vacuum int8 not null default 0
);
