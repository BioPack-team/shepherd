# Throwaway branch: everything at once, for a local stress test

Not for merging. It is the ARAX experiments branch
(`claude/vibrant-mayer-8qctiy`, which contains #287) with the pathfinder's
search graph and entry worker (#299), BTE's template changes (#293) and the fix
for ARS queries that stay Running (`claude/gifted-brahmagupta-j34j0n`) merged in. Everything is on by default in `compose.yml`; its comments that say
THROWAWAY BRANCH mark what differs from the pull requests:

- `arax_lookup` runs ARAX in Shepherd, with all 12 switches, the Node
  Normalizer in `query_nodes` mode, and ARAX's own cache off, so that a repeated
  query is worked out again. `ARAX_KP_CACHE_ENABLED=true` in `.env` turns the
  cache back on, as production has it.
- `ars_merge` has 4 CPUs and up to 10 GB, not 2 and 5 GB. It merges one query
  per CPU, and at 60 queries at once 2 were not enough.
- ARAX's data and the pathfinder's search graph come from the Docker volume
  `arax_fast`, not from the checkout. The volume has to exist.

## Set up

1. The volume. Skip this if `arax_fast` already holds `arax_dbs` (with the TF
   edge file, see `docs/ARAX_EXPERIMENTS.md`) and `arax_pathfinder_dbs`.

   ```
   docker volume create arax_fast
   docker compose run --rm --no-deps --user root -v .:/repo arax_lookup sh -c "cp -r /repo/arax_dbs /repo/arax_pathfinder_dbs /fast/ && chmod -R 777 /fast"
   ```

2. The pathfinder's search graph (built as the README says):

   ```
   docker compose run --rm --no-deps --user root -v .:/repo arax_lookup sh -c "cp -r /repo/arax_pathfinder_search_graph /fast/ && chmod -R 777 /fast"
   ```

3. Start, and check that everything is really in use. Without `--profile ars`
   the ARS workers are not rebuilt and keep running their old code:

   ```
   docker compose --profile ars up -d --build
   python scripts/stress_preflight.py
   ```

4. One query of each kind:

   ```
   python scripts/run_query.py arax-local -t mvp2-increased -c NCBIGene:7124
   python scripts/run_query.py arax-local -t mvp1 -c MONDO:0005148
   python scripts/run_query.py arax-local -t pathfinder -c "CHEBI:45783~MONDO:0004979"
   python scripts/run_query.py bte-local -t mvp2-increased -c NCBIGene:7157
   ```

## During the test

```
docker stats
docker compose logs --since 10m arax_lookup arax_pathfinder bte_lookup | grep -i "not used\|release\|too large\|timed out\|error"
```

`arax_lookup` answers 4 queries at a time (its 4 CPUs) and `arax_pathfinder` 6.
More than that wait in the queue.

For queries sent through the ARS, the watchdog says when it had to move one on:

```
docker compose --profile ars logs --since 30m ars_watchdog
```

`Stalled parents: {'completed': 2}` means two queries had lost the event that
finishes them. `woken` means responses were still waiting to be merged.

A full Redis used to evict the 45-second merge locks first, so that two workers
merged the same query (`its merge counts disagree (merge_count=5 orig_count=3)`).
On this branch a lock outlives every payload, and `ars_merge` records nothing
once it lost its lock. Whether Redis filled up during the test:

```
docker compose exec shepherd_broker redis-cli -a supersecretpassword --no-auth-warning info stats
```

`evicted_keys` above 0 means it did. It starts again from 0 when Redis restarts.
