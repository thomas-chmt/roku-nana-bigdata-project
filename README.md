# Real-time e-commerce pipeline - team roku-nana

Simulator -> Kafka -> Spark Structured Streaming -> Delta tables (Bronze, then Silver).
The diagram is in [docs/architecture.md](docs/architecture.md).

## Run it
You only need Docker Desktop, with 6 GB of memory. Stop the course lab first: it uses the same ports.

1. Start the stack and the simulator:
   ```
   cd lab
   docker compose --profile sim up -d --build
   ```
2. Start Bronze, and leave it running:
   ```
   docker compose exec spark python process/bronze.py
   ```
3. Wait for about 30 seconds. In a second terminal, also in `lab`, start Silver and leave it running:
   ```
   docker compose exec spark python process/silver.py
   ```
4. After about one minute, look at the tables from a third terminal, also in `lab`:
   ```
   docker compose exec spark python process/check.py
   ```
   `Duplicates in Silver` must be 0. Silver has fewer rows than Bronze, because the duplicates and the broken messages are removed.

Stop the jobs with Ctrl+C, then the stack with `docker compose --profile sim stop`.
Start again from zero: `docker compose --profile sim down -v`.

## Files
| Folder | Content |
|---|---|
| `lab/` | Docker stack of the course: Kafka, Spark, Postgres, simulator |
| `process/` | Spark jobs: `bronze.py`, `silver.py`, and `check.py` to look at the result |
| `docs/` | Architecture diagram |
