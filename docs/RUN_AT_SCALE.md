# Running PipelineSentinel at Scale (1–2 GB / Day)

Follow these commands in order from the repository root in **Windows PowerShell**.

> **Important Prerequisites before Scaling:**
> 1. **Docker Desktop Memory:** Set Docker Desktop **Memory >= 10–12 GB** (`Settings -> Resources -> Memory`) so a 4 GB Spark driver + Airflow + Postgres + Pandas benchmarks do not hit the container OOM killer.
> 2. **Apply Updated Compose Env & Port `4040`:** Recreate containers once so `SPARK_DRIVER_MEMORY=4g`, `SPARK_SHUFFLE_PARTITIONS=16`, `TASK_EXECUTION_TIMEOUT_MINUTES=30`, and port `4040` are active:
>    ```powershell
>    docker compose up -d airflow-scheduler airflow-apiserver airflow-dag-processor
>    ```
> 3. **Reset Old Unpartitioned Tiny Delta Tables (once):** Because Delta tables now partition physically by `_batch_date`, back up or wipe old non-partitioned test Delta tables before writing partitioned data:
>    ```powershell
>    Remove-Item -Recurse -Force data\bronze\*, data\silver\*, data\quarantine\*, data\gold\* -ErrorAction SilentlyContinue
>    ```
> 4. **Optional DuckDB Benchmark Support:** `duckdb` is not baked into `docker/airflow/requirements.txt`. To include DuckDB alongside PySpark and Pandas inside the container benchmark, install it in the running container (no image rebuild required):
>    ```powershell
>    docker compose exec airflow-scheduler pip install --no-cache-dir duckdb
>    ```

---

## 1. Check Free Disk Space

Ensure **at least 25–30 GB free** on the drive hosting both this repo (`C:`) and Docker's virtual disk (`ext4.vhdx`):

```powershell
Get-PSDrive -PSProvider FileSystem | Select-Object Name, @{N="UsedGB";E={[math]::Round($_.Used/1GB,2)}}, @{N="FreeGB";E={[math]::Round($_.Free/1GB,2)}}
```

---

## 2. Generate 1 Day at ~1 GB and Measure Size & Rows

### Smoke Test (tiny data, < 5s)
```powershell
docker compose exec airflow-scheduler python -m simulator.generate_history --days 1 --orders-per-day 10000 --start-date 2026-10-01
Get-Item data\source_archive\orders_2026-10-01.csv | Select-Object Name, @{N="SizeMB";E={[math]::Round($_.Length/1MB,3)}}
```

### Scale Run (~1.05 GB raw CSV = 16,500,000 rows; ~2 GB = 33,000,000 rows) `[SLOW: ~20–60s]`
```powershell
docker compose exec airflow-scheduler python -m simulator.generate_history --days 1 --orders-per-day 16500000 --start-date 2026-10-01
Get-Item data\source_archive\orders_2026-10-01.csv | Select-Object Name, @{N="SizeGB";E={[math]::Round($_.Length/1GB,3)}}
docker compose exec airflow-scheduler wc -l /opt/airflow/data/source_archive/orders_2026-10-01.csv
```

---

## 3. Run One Batch End-to-End With Timing

### Smoke Test (after generating 10k rows above)
```powershell
docker compose exec airflow-scheduler python -m pipeline.backfill --start-date 2026-10-01 --end-date 2026-10-01 --publish
```

### Scale Run (1 GB single day end-to-end) `[SLOW: several minutes]`
*(While this runs, open the live **Spark UI** at `http://localhost:4040`.)*

```powershell
docker compose exec airflow-scheduler python -m pipeline.backfill --start-date 2026-10-01 --end-date 2026-10-01 --publish
```

---

## 4. Generate N More Days (Recommended: 2 More Days = 3 Days Total @ ~1 GB/Day)

### Smoke Test
```powershell
docker compose exec airflow-scheduler python -m simulator.generate_history --days 2 --orders-per-day 10000 --start-date 2026-10-02
```

### Scale Run (`2` more days = `2026-10-02` & `2026-10-03`, 16.5M rows/day) `[SLOW: ~1–2 min]`
```powershell
docker compose exec airflow-scheduler python -m simulator.generate_history --days 2 --orders-per-day 16500000 --start-date 2026-10-02
```
*(If you have >= 35 GB free disk and want 5 days total, use `--days 4` instead of `--days 2`.)*

---

## 5. Run the Backfill Over Those Days

### Smoke Test
```powershell
docker compose exec airflow-scheduler python -m pipeline.backfill --start-date 2026-10-02 --end-date 2026-10-03 --publish
```

### Scale Run `[SLOW: ~10–25 min depending on Windows Docker I/O]`
```powershell
docker compose exec airflow-scheduler python -m pipeline.backfill --start-date 2026-10-02 --end-date 2026-10-03 --publish
```

---

## 6. Run the Engine Benchmark (PySpark vs. Pandas vs. DuckDB)

### Smoke Test (1,000 and 10,000 rows, < 30s)
```powershell
docker compose exec airflow-scheduler python -m tests.benchmark_engines --smoke
```

### Scale Benchmark (`100k`, `1M`, `10M`, `30M` rows; Pandas OOMs are caught cleanly) `[SLOW: ~10–25 min]`
```powershell
docker compose exec airflow-scheduler python -m tests.benchmark_engines --sizes 100000 1000000 10000000 30000000
```

---

## 7. Read Results, Sizes, Row Counts & Spark UI

1. **Per-day backfill timings & row counts (`backfill.csv`):**
   ```powershell
   Import-Csv data\benchmark\backfill.csv | Format-Table -AutoSize
   ```
2. **Engine benchmark (`engine_benchmark.csv`):**
   ```powershell
   Import-Csv data\benchmark\engine_benchmark.csv | Format-Table -AutoSize
   ```
3. **Measure disk sizes (MB / GB) across all layers:**
   ```powershell
   Get-ChildItem -Directory data | ForEach-Object {
       $bytes = (Get-ChildItem $_.FullName -Recurse -File | Measure-Object -Property Length -Sum).Sum
       [PSCustomObject]@{
           Folder = $_.Name
           SizeMB = [math]::Round($bytes / 1MB, 2)
           SizeGB = [math]::Round($bytes / 1GB, 4)
       }
   } | Format-Table -AutoSize
   ```
4. **Verify exact Delta row counts per table:**
   ```powershell
   docker compose exec airflow-scheduler python -c "
   from pipeline.spark_session import get_spark_session
   from pipeline.config import get_data_base_dir
   spark = get_spark_session('RowCountAudit')
   base = get_data_base_dir()
   for rel in ['bronze/orders', 'silver/orders', 'quarantine/orders', 'gold/daily_revenue']:
       p = base / rel
       if p.exists():
           df = spark.read.format('delta').load(str(p))
           print(f'{rel:<22} total_rows={df.count():,} batches={df.select(\"_batch_date\").distinct().count()}')
   "
   ```
5. **Spark UI:** Available at **`http://localhost:4040`** while any Spark job or `benchmark_engines` PySpark worker is actively running inside `airflow-scheduler` (port `4040` stops when the Spark JVM exits).
