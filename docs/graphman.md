## Graphman Commands

- [Info](#info)
- [Remove](#remove)
- [Unassign](#unassign)
- [Unused Record](#unused-record)
- [Unused Remove](#unused-remove)
- [Drop](#drop)
- [Chain Check Blocks](#check-blocks)
- [Chain Compress Blocks](#chain-compress-blocks)
- [Chain Call Cache Remove](#chain-call-cache-remove)

<a id="info"></a>
# ⌘ Info

### SYNOPSIS

    Prints the details of a deployment

    The deployment can be specified as either a subgraph name, an IPFS hash `Qm..`, or the database
    namespace `sgdNNN`. Since the same IPFS hash can be deployed in multiple shards, it is possible to
    specify the shard by adding `:shard` to the IPFS hash.

    USAGE:
        graphman --config <CONFIG> info [OPTIONS] <DEPLOYMENT>

    ARGS:
        <DEPLOYMENT>
                The deployment (see above)

    OPTIONS:
        -c, --current
                List only current version

        -h, --help
                Print help information

        -p, --pending
                List only pending versions

        -s, --status
                Include status information

        -u, --used
                List only used (current and pending) versions

### DESCRIPTION

The `info` command fetches details for a given deployment from the database.

By default, it shows the following attributes for the deployment:

-   **name**
-   **status** *(`pending` or `current`)*
-   **id** *(the `Qm...` identifier for the deployment's subgraph)*
-   **namespace** *(The database schema which contains that deployment data tables)*
-   **shard**
-   **active** *(If there are multiple entries for the same subgraph, only one of them will be active. That's the one we use for querying)*
-   **chain**
-   **graph node id**

### OPTIONS

If the `--status` option is enabled, extra attributes are also returned:

-   **synced*** *(Whether or not the subgraph has synced all the way to the current chain head)*
-   **health** *(Can be either `healthy`, `unhealthy` (syncing with errors) or `failed`)*
-   **latest indexed block**
-   **current chain head block**

### EXAMPLES

Describe a deployment by its name:

    graphman --config config.toml info subgraph-name

Describe a deployment by its hash:

    graphman --config config.toml info QmfWRZCjT8pri4Amey3e3mb2Bga75Vuh2fPYyNVnmPYL66

Describe a deployment with extra info:

    graphman --config config.toml info QmfWRZCjT8pri4Amey3e3mb2Bga75Vuh2fPYyNVnmPYL66 --status

<a id="remove"></a>
# ⌘ Remove

### SYNOPSIS

    Remove a named subgraph

    USAGE:
        graphman --config <CONFIG> remove <NAME>

    ARGS:
        <NAME>    The name of the subgraph to remove

    OPTIONS:
        -h, --help    Print help information

### DESCRIPTION

Removes the association between a subgraph name and a deployment.

No indexed data is lost as a result of this command.

It is used mostly for stopping query traffic based on the subgraph's name, and to release that name for
another deployment to use.

### EXAMPLES

Remove a named subgraph:

    graphman --config config.toml remove subgraph-name

<a id="unassign"></a>
# ⌘ Unassign

#### SYNOPSIS

    Unassign a deployment

    USAGE:
        graphman --config <CONFIG> unassign <DEPLOYMENT>

    ARGS:
        <DEPLOYMENT>    The deployment (see `help info`)

    OPTIONS:
        -h, --help    Print help information

#### DESCRIPTION

Makes `graph-node` stop indexing a deployment permanently.

No indexed data is lost as a result of this command.

Refer to the [Maintenance Documentation](https://github.com/graphprotocol/graph-node/blob/master/docs/maintenance.md#modifying-assignments) for more details about how Graph Node manages its deployment
assignments.

#### EXAMPLES

Unassign a deployment by its name:

    graphman --config config.toml unassign subgraph-name

Unassign a deployment by its hash:

    graphman --config config.toml unassign QmfWRZCjT8pri4Amey3e3mb2Bga75Vuh2fPYyNVnmPYL66

<a id="unused-record"></a>
# ⌘ Unused Record

### SYNOPSIS

    graphman-unused-record
    Update and record currently unused deployments

    USAGE:
        graphman unused record

    OPTIONS:
        -h, --help    Print help information


### DESCRIPTION

Inspects every shard for unused deployments and registers them in the `unused_deployments` table in the
primary shard.

No indexed data is lost as a result of this command.

This sub-command is used as previous step towards removing all data from unused subgraphs, followed by
`graphman unused remove`.

A deployment is unused if it fulfills all of these criteria:

1.  It is not assigned to a node.
2.  It is either not marked as active or is neither the current or pending version of a subgraph.
3.  It is not the source of a currently running copy operation

### EXAMPLES

To record all unused deployments:

    graphman --config config.toml unused record

<a id="unused-remove"></a>
# ⌘ Unused Remove

### SYNOPSIS

    Remove deployments that were marked as unused with `record`.

    Deployments are removed in descending order of number of entities, i.e., smaller deployments are
    removed before larger ones

    USAGE:
        graphman unused remove [OPTIONS]

    OPTIONS:
        -c, --count <COUNT>
                How many unused deployments to remove (default: all)

        -d, --deployment <DEPLOYMENT>
                Remove a specific deployment

        -h, --help
                Print help information

        -o, --older <OLDER>
                Remove unused deployments that were recorded at least this many minutes ago

### DESCRIPTION

Removes from database all indexed data from deployments previously marked as unused by the `graphman unused
record` command.

This operation is irreversible.

### EXAMPLES

Remove all unused deployments

    graphman --config config.toml unused remove

Remove all unused deployments older than 12 hours (720 minutes)

    graphman --config config.toml unused remove --older 720

Remove a specific unused deployment

    graphman --config config.toml unused remove --deployment QmfWRZCjT8pri4Amey3e3mb2Bga75Vuh2fPYyNVnmPYL66

<a id="drop"></a>
# ⌘ Drop

### SYNOPSIS

    Delete a deployment and all its indexed data

    The deployment can be specified as either a subgraph name, an IPFS hash `Qm..`, or the database
    namespace `sgdNNN`. Since the same IPFS hash can be deployed in multiple shards, it is possible to
    specify the shard by adding `:shard` to the IPFS hash.

    USAGE:
        graphman --config <CONFIG> drop [OPTIONS] <DEPLOYMENT>

    ARGS:
        <DEPLOYMENT>
                The deployment identifier

    OPTIONS:
        -c, --current
                Search only for current versions

        -f, --force
                Skip confirmation prompt

        -h, --help
                Print help information

        -p, --pending
                Search only for pending versions

        -u, --used
                Search only for used (current and pending) versions

### DESCRIPTION

Stops, unassigns and remove all data from deployments matching the search term.

This operation is irreversible.

This command is a combination of other graphman commands applied in sequence:

1. `graphman info <search term>`
2. `graphman unassign <deployment id>`
3. `graphman remove <deployment name>`
4. `graphman unused record`
5. `graphman unused remove <deployment id>`

### EXAMPLES

Stop, unassign and delete all indexed data from a specific deployment by its deployment id

    graphman --config config.toml drop QmfWRZCjT8pri4Amey3e3mb2Bga75Vuh2fPYyNVnmPYL66


Stop, unassign and delete all indexed data from a specific deployment by its subgraph name

    graphman --config config.toml drop author/subgraph-name

<a id="check-blocks"></a>
# ⌘ Check Blocks

### SYNOPSIS

    Compares cached blocks with fresh ones and clears the block cache when they differ

    USAGE:
        graphman --config <config> chain check-blocks <chain-name> <SUBCOMMAND>

    FLAGS:
        -h, --help       Prints help information
        -V, --version    Prints version information

    ARGS:
        <chain-name>    Chain name (must be an existing chain, see 'chain list')

    SUBCOMMANDS:
        by-hash      The number of the target block
        by-number    The hash of the target block
        by-range     A block number range, inclusive on both ends

### DESCRIPTION

The `check-blocks` command compares cached blocks with blocks from a JSON RPC provider and removes any blocks
from the cache that differ from the ones retrieved from the provider.

Sometimes JSON RPC providers send invalid block data to Graph Node. The `graphman chain check-blocks` command
is useful to diagnose the integrity of cached blocks and eventually fix them.

### OPTIONS

Blocks can be selected by different methods. The `check-blocks` command lets you use the block hash, a single
number or a number range to refer to which blocks it should verify:

#### `by-hash`

    graphman --config <config> chain check-blocks <chain-name> by-hash <hash>

#### `by-number`

    graphman --config <config> chain check-blocks <chain-name> by-number <number> [--delete-duplicates]

#### `by-range`

    graphman --config <config> chain check-blocks <chain-name> by-range [-f|--from <block-number>] [-t|--to <block-number>] [--delete-duplicates]

The `by-range` method lets you scan for numeric block ranges and offers the `--from` and `--to` options for
you to define the search bounds. If one of those options is omitted, `graphman` will consider an open bound
and will scan all blocks up to or after that number.

Over time, it can happen that a JSON RPC provider offers different blocks for the same block number. In those
cases, `graphman` will not decide which block hash is the correct one and will abort the operation. Because of
this, the `by-number` and `by-range` methods also provide a `--delete-duplicates` flag, which orients
`graphman` to delete all duplicated blocks for the given number and resume its operation.

### EXAMPLES

Inspect a single Ethereum Mainnet block by hash:

    graphman --config config.toml chain check-blocks mainnet by-hash 0xd56a9f64c7e696cfeb337791a7f4a9e81841aaf4fcad69f9bf2b2e50ad72b972

Inspect a block using its number:

    graphman --config config.toml chain check-blocks mainnet by-number 15626962

Inspect a block range, deleting any duplicated blocks:

    graphman --config config.toml chain check-blocks mainnet by-range --from 15626900 --to 15626962 --delete-duplicates

Inspect all blocks after block `13000000`:

    graphman --config config.toml chain check-blocks mainnet by-range --from 13000000

<a id="chain-compress-blocks"></a>
# ⌘ Chain Compress Blocks

### SYNOPSIS

    Compress blocks that are already in the block cache

    USAGE:
        graphman --config <config> chain compress-blocks <chain-name> <SUBCOMMAND>

    ARGS:
        <chain-name>    Chain name (must be an existing chain, see 'chain list')

    SUBCOMMANDS:
        run         Rewrite the blocks with the given compression, or continue a run that did not finish
        status      Show how far the last run got
        shrink      Give the space that rewriting blocks freed back to the disk (Postgres 17 or later)

### DESCRIPTION

The `block_compression` setting (see [config.md](config.md)) only affects blocks that are written after it has
been set. The `compress-blocks` command compresses the blocks that are already in the block cache. It can be run
while the chain is in use. Set `block_compression` first so that new blocks are compressed, too: `run` uses that
setting for the chain, or the section's for a chain the configuration does not list, unless `--compression` says
otherwise. It refuses to compress blocks while new blocks are stored uncompressed, or the other way round, unless it
is given `--allow-mismatch`, since new blocks would otherwise leave the cache stored 2 ways again. Blocks that are
already compressed keep their zstd level.

Before running it, make sure that every node that uses the chain runs a version of `graph-node` that can read
compressed blocks, and that the database user `graphman` connects as owns the chain's `blocks` table, since only
the owner can run `VACUUM` on it. The command keeps track of how far it got in a table that the database
migrations of this version of `graph-node` create; `graphman` does not run migrations itself, so start a node of
this version, or run `graphman database migrate`, first. The command adds the column `data_zstd` to the
`blocks` table if it is missing, which locks the table for a moment; if that keeps failing for about a minute, for
example because nodes hold locks on the table, the command stops and says why. Do not drop that column by hand while a
node is running, since the node might use it.

`run` rewrites each block where it is stored, in batches in order of block number that `--jobs` connections write
at once, and records how far it got: up to the first batch that is not written yet. It can be stopped at any point;
running it again continues where it left off, writing again at most the `--jobs` batches that came after that,
unless it is run with a different compression, which starts again from the first block. Every compressed block is
checked to uncompress to the original before it is written. A block that a node changes or locks while the command
works on it keeps what the node wrote, and is tried again at the end. Blocks that are still locked or changed after
a few attempts, and blocks that can not be converted, for example because their compressed data is damaged, are
left as they are; the command then ends with an error that says how many there are, and running it again tries them
again. `status` shows how far the last run got, and how many blocks it left as they were.

Rewriting blocks frees the space that the old blocks took up inside the table, and the command runs `VACUUM` every
so often so that later writes reuse that space. The table therefore grows by about twice the amount of blocks
rewritten between two runs of `VACUUM`, plus whatever the new blocks take up beyond the old ones, which is little
when compressing and can be a lot when uncompressing. After each `VACUUM`, the command checks how many dead rows
it could not remove. More than the blocks rewritten since the `VACUUM` before means that something holds back its
cleanup, such as a long-running transaction, a replication slot or a prepared transaction, and the table would
keep growing; the command then stops with an error that says where to look, and running it again once that is
resolved continues where it stopped. That check needs Postgres 15 or later; on older versions the command says
when it starts that it can not check. The files of the table do not get smaller, but the space inside them is
reused for new blocks.

`shrink` gives the freed space back to the disk: it moves the blocks stored at the end of the table's TOAST table
into free space nearer its start, as they are stored unless `--compression` says otherwise, and lets `VACUUM`
cut off the empty end. It repeats that until the TOAST table is within about 10% of the size of the block data in
it, stops getting smaller, or the blocks it moves no longer fit into free space in front of the others. It needs
Postgres 17 or later,
and needs to read the TOAST table, which a user who is not a superuser can only do after a superuser runs
`grant usage on schema pg_toast to <user>`. While it works, it keeps a map from the data in the TOAST table to
the blocks it belongs to in a temporary table, which goes away when it ends. The map takes up about 180 bytes
of disk per block, measured on test data, and twice that for a block with both an uncompressed and a compressed
value in the TOAST table. It pauses for the same reasons as `run`.

To limit the load on the database, the command limits how much WAL the server writes per second while it works,
and pauses while replicas fall behind. That limit counts all WAL the server writes, not only the command's own, and
holds for all its connections together. Besides its `--jobs` connections, the command uses 1 connection of its own
and 1 for `VACUUM`, all from the connection pool of the chain's shard; `graphman` raises `--pool-size` to make
room for them, and with `--pool-size 0` the command stops before it starts if the shard's `pool_size` in the
configuration is too small. `shrink` works on 1 connection of its own and 1 for `VACUUM`.
The `VACUUM` it runs stops when another session waits more than a second for a lock on the table, and tries
again once nobody waits. Writing a batch never waits for a block that a node has locked, and the command stops
with an error rather than wait more than 2 seconds for a lock on the table, since everybody who needs a
conflicting lock would have to wait behind it; running it again continues where it stopped. Pressing Ctrl-C
stops the command after it has cancelled what its connections were doing, including its `VACUUM`; nothing more is
lost than the batches being written. If cleaning up takes more than 30 seconds, for example because the database
does not answer, or Ctrl-C is pressed again, the command stops at once and closes its connections. If the command
dies without cancelling what its connections were doing, the server stops that within a few seconds on systems
where Postgres supports `client_connection_check_interval`.

The command also pauses, saying why, while a replication slot or the WAL archiver holds back more than
`--max-wal-backlog` of WAL, while the archiver fails or reports no file it archived, which leaves how far
behind it is unknown, and while a session, replication slot or prepared transaction older than its latest
writes keeps `VACUUM` from removing old rows; it names what holds them back, and ignores other `VACUUM`s,
which hold nothing back. Its `VACUUM` stops, too, when slots or the archiver hold back more than
`--max-wal-backlog` while it runs, and tries again once they have caught up. It needs to see how far replicas
are behind, which a user who is not a superuser can only do with the `pg_read_all_stats` or `pg_monitor`
role, and refuses to start without it when there are replicas. Without that role it can not see the state of
another user's session that holds back `VACUUM` or when its transaction started either, shows those as `?` and
says so.

### COSTS

- Rewriting blocks writes much more WAL than the compressed blocks take up: about 1.6 times the old size of the
  rewritten blocks in a test with 20 GB of blocks. Replicas, WAL archives and backups that keep WAL get all of it.
- At the default `--max-rate` of 20 MB/s that means about 22 hours per TB of blocks, again measured on test
  data: the time is roughly the old size of the blocks times 1.6, divided by `--max-rate`. That needs enough
  `--jobs` to reach `--max-rate`, since each job waits for the disk while it reads and writes a batch.
- The disk needs room for the table to grow by up to twice `--vacuum-every`, or 3 times it for blocks of a few KB,
  whose TOAST chunks leave some space unused. With a `--vacuum-every` of 50 GB that is 100 GB, or 150 GB for blocks
  of a few KB. Add the batches still being written when `VACUUM` is due, up to `--jobs` minus 1 of at most 32 MiB
  each, and, when uncompressing, the difference between the uncompressed and compressed size of the blocks.
  `pg_wal` needs room for the WAL written until the next checkpoint plus up to `--max-wal-backlog` that
  replication slots or archiving hold back.
- `--vacuum-every` is by default the larger of 50 GB and the size of the index of the `blocks` table's TOAST
  table.
- Filesystem snapshots and incremental backups keep the old blocks, so the space on their disks is only freed
  once they expire.
- Shrinking truncates the table, which needs a short exclusive lock on it. Replicas replay that lock, which can
  delay queries running on them, or cancel them.

### UNDO

Set `block_compression = "none"` on every node so that new blocks are stored uncompressed, then run
`run --compression none`, which writes compressed blocks back uncompressed. That needs room for the uncompressed
blocks again. `shrink` then gives back to the disk whatever space that leaves free in the table.

### OPTIONS

`run` has these options:

- `--compression`: how to store the blocks, see `block_compression`; `none` uncompresses compressed blocks.
  The default continues an unfinished run that compresses at its own level when the chain's `block_compression`
  compresses, too; otherwise it is the chain's `block_compression`, and when that is `none`, `--compression` has to
  be given, so that uncompressing blocks always needs `--compression none`
- `--allow-mismatch`: use `--compression` even when it compresses blocks that `block_compression` stores
  uncompressed for the chain, or the other way round, which `run` otherwise refuses to do
- `--max-rate`: how many MB of WAL the server may write per second at most. The default is 20
- `--vacuum-every`: run `VACUUM` after rewriting this many GB of blocks. The default is 50, or the size of the
  index of the TOAST table of the `blocks` table if that is bigger, since each `VACUUM` reads all of that index.
  With small blocks each `VACUUM` also reads most of the TOAST table, so lower values make the run much slower
- `--max-wal-backlog`: pause while a replication slot or the WAL archiver holds back more than this many GB of
  WAL. The default is 8
- `--jobs`: how many batches to write at once, each on a connection of its own. The default is 4

`shrink` has these options:

- `--compression`: store the blocks that move this way, so that `zstd:1` compresses uncompressed blocks and
  `none` uncompresses compressed ones. Without it, blocks move as they are stored. Unless `--allow-mismatch` is
  given, it has to compress when the chain's `block_compression` does, and not compress when it does not
- `--max-rate` and `--max-wal-backlog`: as for `run`, with the same defaults

### EXAMPLES

With `block_compression = "zstd:1"` set for mainnet, compress all its blocks, and then give the space that freed
back to the disk:

    graphman --config config.toml chain compress-blocks mainnet run
    graphman --config config.toml chain compress-blocks mainnet shrink

Compress them with 8 connections, letting the server write up to 100 MB of WAL a second:

    graphman --config config.toml chain compress-blocks mainnet run --jobs 8 --max-rate 100

<a id="chain-call-cache-remove"></a>
# ⌘ Chain Call Cache Remove

### SYNOPSIS

Remove the call cache of the specified chain.

Either remove entries in the range `--from` and `--to`, remove stale contracts which have not been accessed for a specified duration `--ttl_days`, or remove the entire cache with `--remove-entire-cache`. Removing the entire cache can reduce indexing performance significantly and should generally be avoided.

    Usage: graphman chain call-cache <CHAIN_NAME> remove [OPTIONS]

    Options:
        --remove-entire-cache
            Remove the entire cache

        --ttl-days <TTL_DAYS>
            Remove stale contracts based on call_meta table

        --ttl-max-contracts <TTL_MAX_CONTRACTS>
            Limit the number of contracts to consider for stale contract removal

        -f, --from <FROM>
            Starting block number

        -t, --to <TO>
            Ending block number

        -h, --help
            Print help (see a summary with '-h')


### DESCRIPTION

Remove the call cache of a specified chain.

### OPTIONS

The `from` and `to` options are used to decide the block range of the call cache that needs to be removed.

#### `from`

The `from` option is used to specify the starting block number of the block range. In the absence of `from` option,
the first block number will be used as the starting block number.

#### `to`

The `to` option is used to specify the ending block number of the block range. In the absence of `to` option,
the last block number will be used as the ending block number.

#### `--remove-entire-cache`
The `--remove-entire-cache` option is used to remove the entire call cache of the specified chain.

#### `--ttl-days <TTL_DAYS>`
The `--ttl-days` option is used to remove stale contracts based on the `call_meta.accessed_at` field. For example, if `--ttl-days` is set to 7, all calls to a contract that has not been accessed in the last 7 days will be removed from the call cache.

#### `--ttl-max-contracts <TTL_MAX_CONTRACTS>`
The `--ttl-max-contracts` option is used to limit the maximum number of contracts to be removed when using the `--ttl-days` option. For example, if `--ttl-max-contracts` is set to 100, at most 100 contracts will be removed from the call cache even if more contracts meet the TTL criteria.

### EXAMPLES

Remove the call cache for all blocks numbered from 10 to 20:

    graphman --config config.toml chain call-cache ethereum remove --from 10 --to 20

Remove all the call cache of the specified chain:

    graphman --config config.toml chain call-cache ethereum remove --remove-entire-cache

Remove stale contracts from the call cache that have not been accessed in the last 7 days:

    graphman --config config.toml chain call-cache ethereum remove --ttl-days 7

Remove stale contracts from the call cache that have not been accessed in the last 7 days, limiting the removal to a maximum of 100 contracts:
    graphman --config config.toml chain call-cache ethereum remove --ttl-days 7 --ttl-max-contracts 100

