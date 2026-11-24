# SIS2 – Data Streaming and Validation Pipeline with Apache Kafka and Pandera

**Topic:** *Colours of art through the centuries.* Paintings from the
[Art Institute of Chicago Public API](https://api.artic.edu/docs) are collected, streamed through a
real **Apache Kafka** broker, validated with **Pandera**, cleaned with **pandas/NumPy**, stored in
**SQLite3** and analysed (EDA with Matplotlib/Seaborn).

Course: Data Collection & Preparation (KBTU)

![Pipeline architecture](docs/pipeline_architecture.png)

## Research questions

| # | Question |
|---|---|
| RQ1 | How are the collected paintings distributed across eras, departments and places of origin? |
| RQ2 | Which dominant colours prevail in each era, and are they mostly warm or cool? |
| RQ3 | Did saturation, lightness and colourfulness of paintings change over time? |
| RQ4 | Did paintings become bigger over time? |

---

## 1. Project structure

```
SIS2/
├── README.md                     <- this file
├── requirements.txt              <- Python dependencies
├── docker-compose.yml            <- Apache Kafka broker (KRaft, single node) + optional UI
├── .env.example                  <- safe example configuration (copy to .env)
├── main.py                       <- runs the whole pipeline
├── src/
│   ├── config.py                 <- all settings (env variables) + logging
│   ├── api_client.py             <- 1. API data collection
│   ├── kafka_setup.py            <-    broker check + topic creation
│   ├── producer.py               <- 2a. Kafka Producer
│   ├── consumer.py               <- 2b. Kafka Consumer
│   ├── validator.py              <- 3. Pandera validation (+ invalid test records)
│   ├── cleaner.py                <- 4. cleaning & transformation (pandas / NumPy)
│   ├── loader.py                 <- 5. SQLite3 loading, idempotency test, SQL checks
│   ├── analysis.py               <- 6. EDA + figures
│   ├── verify.py                 <- 7. pipeline verification (counts per stage)
│   └── utils.py
├── sql/
│   ├── schema.sql                <- table definitions (PK, FK, CHECK constraints)
│   └── verification_queries.sql  <- SQL queries used to verify the database
├── tests/                        <- unit tests (pytest)
├── data/                         <- generated: raw data, Kafka output, validation, processed, output.db
├── figures/                      <- generated: fig1 ... fig7
├── outputs/                      <- generated: SQL results, idempotency test, EDA + verification summaries
├── logs/pipeline.log             <- generated: full execution log (evidence for every stage)
├── docs/
│   ├── data_dictionary.md
│   └── pipeline_architecture.png
└── report/
    └── project_report.pdf        <- project report
```

## 2. Requirements

| Software | Version | Why |
|---|---|---|
| Python | 3.10 – 3.14 | all pipeline code |
| Docker Desktop (or Docker Engine + Compose v2) | any recent | runs the Apache Kafka broker |
| Internet connection | – | access to `api.artic.edu` |

No API key is needed – the AIC API is public (limit: 60 requests/minute; the client sends ≤ 1 request/second).

## 3. Installation

```bash
git clone https://github.com/bohemia998/datacollection26.git
cd datacollection26/SIS2

python -m venv .venv
# Windows (PowerShell):   .venv\Scripts\Activate.ps1
# Windows (cmd):          .venv\Scripts\activate.bat
# macOS / Linux:          source .venv/bin/activate

pip install -r requirements.txt
```

Optional configuration (defaults work without it):

```bash
# Windows: copy .env.example .env      macOS/Linux: cp .env.example .env
```

All settings (API URL, records per era, Kafka address, topic name, consumer group, timeouts)
are in `.env` / `src/config.py`. No credentials are required and `.env` is git-ignored.

## 4. Kafka broker setup and startup

The broker is the official **`apache/kafka:3.9.0`** image in KRaft mode (no ZooKeeper).

```bash
docker compose up -d          # start the broker in the background
docker compose ps             # wait until the STATUS of "kafka" is "healthy" (~20 s)
docker compose logs kafka     # (optional) broker log
```

The broker listens on **`localhost:9092`**.

### Topic configuration

| Setting | Value |
|---|---|
| Topic name | `aic-artworks` |
| Partitions | 3 |
| Replication factor | 1 (single broker) |
| Retention | 7 days |
| Auto-creation of topics | disabled – the topic is created explicitly |

Create (or check) the topic with Python:

```bash
python -m src.kafka_setup
```

…or with the Kafka command-line tools inside the container:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic aic-artworks --partitions 3 --replication-factor 1

docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic aic-artworks
```

(On Windows PowerShell write each command on one line, without the `\`.)

Optional web UI for the demo (topics, messages, consumer groups) at <http://localhost:8080>:

```bash
docker compose --profile ui up -d
```

## 5. API configuration

| Item | Value |
|---|---|
| Endpoint | `GET https://api.artic.edu/api/v1/artworks/search` |
| Parameter | `params` = URL-encoded JSON with `query`, `sort`, `fields`, `limit`, `page` |
| Filter | `artwork_type_id = 1` (Painting) **and** `date_start` in the era range |
| Eras (one query each) | Before 1500 · 1500–1699 · 1700–1799 · 1800–1899 · 1900–1945 · 1946–present |
| Page size | `limit = 100` (API maximum) |
| Records | up to 200 per era -> up to **1,200 records** (`--records-per-era` / `AIC_RECORDS_PER_ERA`) |
| Header | `AIC-User-Agent` (project name + contact, as the API documentation asks) |

Example of one request body (sent as `?params=...`):

```json
{"query": {"bool": {"must": [{"term": {"artwork_type_id": 1}},
                             {"range": {"date_start": {"gte": 1800, "lt": 1900}}}]}},
 "sort": [{"id": "asc"}], "fields": ["id", "title", "date_start", "color", "..."],
 "limit": 100, "page": 1}
```

## 6. Running the pipeline

### Option A – everything with one command

Kafka must be running (section 4). Then:

```bash
python main.py
```

Useful options:

```bash
python main.py --records-per-era 100     # collect fewer records (6 x 100 = 600)
python main.py --skip-collect            # reuse data/raw_artworks.json (no API calls)
python main.py --from-stage validate     # re-run only validation -> ... -> verify
```

### Option B – stage by stage (exact execution order)

```bash
python -m src.api_client                 # 1. collect -> data/raw_artworks.json, data/raw_data.csv
python -m src.kafka_setup                # 2. check broker + create topic
python -m src.consumer --idle-timeout 30 # 3. TERMINAL 2: start the consumer first (it waits)
python -m src.producer                   # 4. TERMINAL 1: publish -> watch terminal 2 receive
python -m src.validator                  # 5. Pandera validation
python -m src.cleaner                    # 6. cleaning + transformation
python -m src.loader --idempotency       # 7. load into SQLite TWICE (idempotency test)
python -m src.loader --verify            # 8. SQL verification queries
python -m src.analysis                   # 9. EDA + figures
python -m src.verify                     # 10. counts of every stage + consistency checks
```

**Producer and consumer are separate scripts.** The consumer stops by itself when
(a) the expected number of messages arrived (`--expected N`), (b) no new message arrived
for `--idle-timeout` seconds, (c) `--max-runtime` was reached, or (d) Ctrl+C.
Offsets are committed, so running the consumer again does not re-read old messages
(it then reports `consumed=0` and keeps the previous output).

## 7. Checking that Kafka really worked

```bash
# read the first 3 messages directly from the broker
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic aic-artworks --from-beginning --max-messages 3 --property print.key=true

# consumer group: LAG = 0 means every message was consumed
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group aic-artworks-consumer
```

Counts are also printed in the console/log and saved in
`data/kafka/producer_summary.json` and `data/kafka/consumer_summary.json`.

## 8. Database generation and verification

`data/output.db` is created automatically by the loader from `sql/schema.sql`:

| Table | Purpose | Key |
|---|---|---|
| `artworks` | one row per painting (47 data columns + hash + timestamps) | `artwork_id` PRIMARY KEY |
| `departments` | lookup table of museum departments | `department_pk`, `department_title` UNIQUE |
| `load_runs` | audit log: one row per execution of the loader | `load_run_id` |

Duplicates are prevented by the primary key and an **UPSERT**
(`INSERT ... ON CONFLICT(artwork_id) DO UPDATE ... WHERE record_hash differs`).
`python -m src.loader --idempotency` loads the same data twice and compares the row count and a
SHA-256 checksum of the whole table -> `outputs/idempotency_test.json`.

SQL verification (`python -m src.loader --verify`) runs `sql/verification_queries.sql`
and writes the results to `outputs/sql_verification.md`. To query the database manually:

```bash
python -c "import sqlite3; c=sqlite3.connect('data/output.db'); print(c.execute('SELECT COUNT(*) FROM artworks').fetchone())"
# or, if the sqlite3 CLI is installed:  sqlite3 data/output.db "SELECT era, COUNT(*) FROM artworks GROUP BY era;"
```

## 9. Analysis results and figures

`python -m src.analysis` reads the data **from SQLite** and creates:

| File | Content |
|---|---|
| `figures/fig1_paintings_per_era.png` | paintings available in the API vs collected per era (RQ1) |
| `figures/fig2_color_family_by_era.png` | dominant colour family share per era – from the pivot table (RQ2) |
| `figures/fig3_color_timeline.png` | every painting by year and hue, drawn in its own colour (RQ2, RQ3) |
| `figures/fig4_saturation_lightness_by_era.png` | saturation & lightness per era – from the melted table (RQ3) |
| `figures/fig5_colorfulness_by_department.png` | mean colourfulness per department (RQ1, RQ3) |
| `figures/fig6_size_by_era.png` | painting area per era, log scale (RQ4) |
| `figures/fig7_correlation_heatmap.png` | Spearman correlations of numeric features |
| `outputs/eda_summary.md` | shape, dtypes, descriptive statistics, grouped tables, findings |

## 10. Expected outputs

After `python main.py` (numbers depend on the live API; with default settings):

| Stage | Expected result |
|---|---|
| Collection | ≈1,200 records (≥ 200 required), raw files in `data/` |
| Kafka | published = collected, consumed = published, `LAG = 0` |
| Validation | 4/4 test records detected; real invalid records quarantined in `data/validation/invalid_records.csv` |
| Cleaning | `data/processed/artworks_clean.csv` (48 columns) + aggregation / pivot / melt tables |
| SQLite | stored rows = cleaned rows; second load: `inserted=0 updated=0`, checksum unchanged |
| EDA | 7 figures in `figures/` |
| Verification | `ALL CHECKS PASSED` in the log and in `outputs/pipeline_verification.md` |

## 11. How to verify a successful execution

1. The last lines of the console / `logs/pipeline.log` show `ALL CHECKS PASSED`.
2. `outputs/pipeline_verification.md` lists the record count of every stage and explains the differences.
3. `outputs/idempotency_test.json` -> `"passed": true`.
4. `outputs/sql_verification.md` -> duplicate check and orphan check return no rows; integrity check `ok`.
5. `python -m pytest -q` -> all unit tests pass.

## 12. Troubleshooting

| Problem | Solution |
|---|---|
| `Cannot connect to Kafka broker at localhost:9092` | start Docker Desktop, then `docker compose up -d`, wait for `healthy` |
| Port 9092 already in use | stop the other Kafka (`docker ps`), or change the port mapping in `docker-compose.yml` and `KAFKA_BOOTSTRAP_SERVERS` |
| Consumer prints `consumed=0` | offsets of the group are already committed – run the producer first, or use `--group-id new-group` |
| `Only N records collected` | no internet / API temporarily unavailable – check `logs/pipeline.log`, try again |
| HTTP 429 from the API | too many requests – the client retries automatically; increase `AIC_DELAY_SEC` |
| Start from scratch | `docker compose down -v` (deletes Kafka data) and delete `data/output.db` |

## 13. Data source & license

Data: Art Institute of Chicago, <https://api.artic.edu/docs>. Artwork metadata is released under
CC0; the `description` field (not used here) under CC-BY. Images are not downloaded.
