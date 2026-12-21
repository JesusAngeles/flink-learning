### Notes:

**Why the state is per key**

When state is needed in the processing, a key can be used, so that all processings for all records with that key, can be isolated into one processor instance, and since data is all local and internal (and not shared) to that processor instance, processing is faster, and isolated.  This also helps in easier recovery (for one, all data for that key is in one place, and together). 


**What happens to it if the job restarts**

For batch, the whole stream is usually re-processed.

For streaming data, we have savepoints, checkpoints, snapshots and state backends that can help in the recovery.

For processings that has state, upon restart, the state backend helps as it restores (in a stable point in processing) where things stopped.
  