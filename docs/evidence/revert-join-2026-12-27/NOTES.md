# Notes on this run

- Machine: a Linux cloud VM. One Kafka 3.7.1 broker (KRaft, 3 partitions per topic), Spark 3.5.3 in local mode, Java 17, Python 3.11.
- `run.sh` is the script as it ran; paths under `/work/dec27` are local to that machine.
- Its wait loop (`pgrep -f wikistream.producer`) also matched the shell that launched it, so it never exited. Both producers had already finished (see `reverts_stats.json`, `ended_at`). The last two steps, stopping the streaming job and the final `--once` drain, were run by hand with the same commands; `timeline.txt` records when. The drain found no new input and exited with code 0.
- The Wikimedia stream dropped and reconnected a few times during the run (`producer_*.log`). Events sent during a reconnect gap never reached Kafka, so they are missing from both the streaming and the batch join.
- The Parquet lake and Spark checkpoints are not committed. `evidence.json` and the CSV files were written by `python -m wikistream.revert_report build` from that lake, and `python -m wikistream.revert_report verify` rechecks them.
