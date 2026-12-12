# Mini Data Platform (Dockerized)

An end-to-end data platform that runs in Docker Compose and covers the full data lifecycle: a generator **collects** synthetic sales orders into **MinIO**, an **Airflow** DAG **processes** them (detects new files, cleans and transforms them), **PostgreSQL** **stores** the result, and **Metabase** **visualizes** it as a KPI dashboard. **GitHub Actions** lints and builds every change, publishes the images, deploys the whole platform to a test environment and checks that data flows through it from end to end.

```
Data generator → MinIO (incoming/) → Airflow DAG → PostgreSQL (warehouse) → Metabase dashboard
                                      detect · transform · load · archive
```

## Project Deliverables

| Brief | Deliverable | Link |
|---|---|---|
| Part 1: Infrastructure | Four services, volumes and a bridge network in one Compose file | [`docker-compose.yml`](docker-compose.yml), [`config/`](config/) |
| Part 2: Ingestion | Synthetic sales data generator | [`data_generator/generate_sales.py`](data_generator/generate_sales.py) |
| Part 2: Orchestration | DAG that detects new files in MinIO, cleans and transforms them and loads them into PostgreSQL | [`dags/sales_pipeline_dag.py`](dags/sales_pipeline_dag.py), [`dags/transform.py`](dags/transform.py) |
| Part 3: Visualization | Metabase connected to PostgreSQL, with a KPI and trends dashboard | [Screenshot](#screenshots), [`scripts/setup_metabase.py`](scripts/setup_metabase.py) |
| CI/CD: Continuous Integration | Lint (Python, Dockerfiles, Compose), unit tests and a build of each service's image | [`.github/workflows/main.yml`](.github/workflows/main.yml) |
| CI/CD: Continuous Deployment | Images published to ghcr.io and deployed to a test environment on every merge to `main` | [`.github/workflows/main.yml`](.github/workflows/main.yml) |
| CI/CD: Data flow validation | Integration test: MinIO → Airflow → PostgreSQL → Metabase (API check) | [`tests/test_data_flow.py`](tests/test_data_flow.py) |
| – | Exploration of the generated data, which the cleaning rules come from | [`notebooks/01_explore_sales.ipynb`](notebooks/01_explore_sales.ipynb) |
| – | Unit tests for the cleaning rules | [`tests/test_transform.py`](tests/test_transform.py) |
| – | Architecture and data flow diagrams | [`docs/images/`](docs/images/) |

## Contents

1. [Architecture](#architecture)
2. [Data Flow](#data-flow)
3. [Tech Stack](#tech-stack)
4. [Project Structure](#project-structure)
5. [Setup Guide](#setup-guide)
6. [How It Works](#how-it-works)
7. [CI/CD](#cicd)
8. [Testing](#testing)
9. [Screenshots](#screenshots)
10. [Troubleshooting](#troubleshooting)
11. [Design Decisions](#design-decisions)
12. [Possible Improvements](#possible-improvements)

---

## Architecture

![System architecture](docs/images/architecture-diagram.png)

| Service | Image | Ports (host → container) | Storage | Role |
|---|---|---|---|---|
| PostgreSQL 17 | `config/postgres/Dockerfile` | 5433 → 5432 | volume `postgres_data` | Three databases: `airflow` (Airflow's metadata), `metabase` (Metabase's settings) and `warehouse` (the `sales` table) |
| MinIO | `config/minio/Dockerfile` (Chainguard build) | 9000 (S3 API), 9001 (console) | volume `minio_data` | S3-compatible object storage: the inbox for raw CSV files |
| Airflow 3.4 | `config/airflow/Dockerfile` | 8080 | `./dags` mounted, volume `airflow_logs` | Runs the `sales_pipeline` DAG every 10 minutes |
| Metabase 64 (LTS) | `config/metabase/Dockerfile` | 3000 | its settings live in Postgres | The Sales Overview dashboard |

All four services share one user-defined bridge network, `data-platform`. Inside it, services reach each other by name: Airflow connects to `minio:9000` and `postgres:5432`, and Metabase to `postgres:5432`. From the host, they're reached through the published ports.

Health checks make Airflow and Metabase wait until Postgres is accepting connections (`depends_on: condition: service_healthy`), and let `docker compose up --wait` hold until the whole platform is ready.

## Data Flow

![Data flow diagram](docs/images/data-flow-diagram.png)

1. **Generate:** `generate_sales.py` creates a CSV of orders, with about 8% made messy on purpose, and uploads it to `sales-data/incoming/`.
2. **Detect:** every 10 minutes, the `wait_for_files` sensor checks `incoming/` for CSV files every 30 seconds, for up to a minute.
3. **Transform:** each file is cleaned. Clean rows go to `staging/`, rows that break a rule go to `rejected/` with the reason, and files that can't be read at all go to `failed/`.
4. **Load:** the staged rows are inserted into `warehouse.sales` in one transaction, skipping any order that's already there.
5. **Archive:** loaded files move from `incoming/` to `processed/`, and their staged copies are removed.
6. **Visualize:** Metabase reads `warehouse.sales` for the dashboard.

## Tech Stack

| Tool | Purpose |
|---|---|
| Docker Compose | Runs the four services, their volumes and network |
| PostgreSQL 17 | Warehouse, plus Airflow's and Metabase's own databases |
| MinIO | S3-compatible object storage for raw files |
| Apache Airflow 3.4 | Orchestration: sensor, tasks, retries, schedule |
| Metabase 64 (LTS) | Dashboards |
| Python 3.12 (Airflow, CI) / 3.14 (local) | Generator, cleaning rules, scripts, tests |
| pandas | Cleaning and transformation |
| pytest | Unit and integration tests |
| ruff, hadolint | Linting Python and Dockerfiles |
| GitHub Actions, ghcr.io | CI/CD and the container registry |

## Project Structure

```
Mini-Data-Platform/
├── .github/workflows/main.yml      # CI/CD: lint, tests, builds, publish, deploy, data flow test
├── config/                         # one folder per service: its Dockerfile and settings
│   ├── airflow/Dockerfile          # Airflow 3.4 + the Amazon and Postgres providers
│   ├── airflow/requirements.txt
│   ├── metabase/Dockerfile         # Metabase, pinned to an LTS version
│   ├── minio/Dockerfile            # Chainguard's MinIO, with /data owned by its user
│   ├── postgres/Dockerfile
│   └── postgres/init.sql           # creates the three databases and the sales table
├── dags/
│   ├── sales_pipeline_dag.py       # detect → transform → load → archive
│   └── transform.py                # cleaning rules (plain pandas, no Airflow code)
├── data_generator/
│   └── generate_sales.py           # synthetic orders → MinIO
├── notebooks/
│   └── 01_explore_sales.ipynb      # exploration that led to the cleaning rules
├── scripts/
│   └── setup_metabase.py           # sets up Metabase through its API (used by CI)
├── tests/
│   ├── test_transform.py           # 29 unit tests
│   └── test_data_flow.py           # 3 integration tests across the running platform
├── docs/images/                    # diagrams and screenshots
├── docker-compose.yml
├── requirements.txt                # packages for the host: generator, tests, scripts
├── pytest.ini
├── ruff.toml
├── .env.example                    # template for .env (passwords)
├── .gitignore                      # .env, venv, logs, generated files
└── README.md
```

---

## Setup Guide

Commands are for **Windows PowerShell**. Notes for macOS and Linux are included where the commands differ.

### Prerequisites

- **Docker Desktop**, running, with at least **6 GB of memory** (Settings → Resources)
- **Python 3.11 or newer**
- **Git**
- Free ports **5433, 8080, 9000, 9001 and 3000**

### 1. Clone the repository

```powershell
git clone https://github.com/Molo-M/Mini-Data-Platform.git
cd Mini-Data-Platform
```

### 2. Create `.env`

```powershell
Copy-Item .env.example .env
```

On macOS or Linux: `cp .env.example .env`. Open `.env` and change the passwords. Avoid `"` and `\` in passwords, because they're inserted into JSON connection strings.

### 3. Start the platform

```powershell
docker compose up -d --build
docker compose ps
```

The first build takes several minutes. Wait until `airflow` and `metabase` show `(healthy)`; Metabase can take about two minutes.

### 4. Set up the Python environment

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

On macOS or Linux, activate with `source venv/bin/activate`.

### 5. Generate data

```powershell
1..5 | ForEach-Object { python data_generator/generate_sales.py --rows 300 --days 90 }
```

This uploads five files covering the last 90 days. On macOS or Linux, use `for i in 1 2 3 4 5; do python data_generator/generate_sales.py --rows 300 --days 90; done`. Check them in the MinIO console at http://localhost:9001 (login: `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`), under `sales-data/incoming/`.

### 6. Run the pipeline in Airflow

1. Print the admin password:
   ```powershell
   docker exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
   ```
2. Log in at http://localhost:8080 as `admin`.
3. Under **Dags**, switch on `sales_pipeline` (new DAGs start paused), then click **Trigger**.
4. When the run is green, `incoming/` is empty and the files are in `processed/`.

Check the warehouse:
```powershell
docker exec postgres psql -U platform -d warehouse -c "SELECT count(*), sum(revenue) FROM sales"
```

### 7. Set up Metabase

Open http://localhost:3000 and create the admin account. When asked for data, choose **PostgreSQL**:

| Field | Value |
|---|---|
| Display name | `Sales Warehouse` |
| Host | `postgres` (not `localhost`) |
| Port | `5432` |
| Database name | `warehouse` |
| Username / Password | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

Alternatively, put the admin login you want in `.env` (`METABASE_ADMIN_EMAIL`, `METABASE_ADMIN_PASSWORD`) and run `python scripts/setup_metabase.py` instead of using the web page. Then build the dashboard as described under [Dashboard](#dashboard).

### 8. Run the tests

```powershell
pytest                      # 29 unit tests, no Docker needed
pytest -m integration -v    # 3 integration tests, needs the running platform and Metabase set up
```

For the integration tests, `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` in `.env` must match your Metabase login.

### Stopping and starting

| Command | Effect |
|---|---|
| `docker compose stop` / `docker compose start` | Pause and resume. Everything is kept. |
| `docker compose down` | Removes the containers. Data and dashboards are kept in the volumes. |
| `docker compose down -v` | **Also deletes the volumes**: the warehouse, MinIO files, Airflow history and the Metabase dashboard. |

---

## How It Works

### Infrastructure

Each service has its own small Dockerfile under `config/`, so all four can be built, linted and published the same way:
- **Postgres** copies `init.sql` into `/docker-entrypoint-initdb.d/`. It runs once, on an empty volume, and creates the `airflow`, `metabase` and `warehouse` databases and the `sales` table. The table has `order_id` as its primary key and `CHECK` rules that reject impossible quantities and prices.
- **MinIO:** MinIO stopped publishing free images in 2025, so the Dockerfile uses Chainguard's build. That image runs as a non-root user (ID 65532), so a small first stage creates `/data` owned by that user; otherwise MinIO couldn't write to its volume.
- **Airflow** adds the Amazon and Postgres providers, with `apache-airflow==<version>` repeated so pip can't change Airflow's version.
- **Metabase** is pinned to an LTS version.

Airflow's connections to MinIO and the warehouse are set as environment variables in the Compose file (`AIRFLOW_CONN_MINIO_S3`, `AIRFLOW_CONN_WAREHOUSE`), using the passwords from `.env`. They're never stored in the code or in Airflow's database.

### Data generator

`generate_sales.py` creates orders for an online store in rand: 14 products in 5 categories, 5 South African provinces and 3 payment methods. About 8% of orders are damaged in one of four ways: a duplicate row, a missing value, inconsistent text (`  GAUTENG `, `eft`) or an impossible quantity (0 or below).

Each file gets a random batch code, used in both its name (`sales_20261209_100428_e5cd64a7.csv`) and its order IDs (`ORD-e5cd64a7-0001`). File names and order IDs therefore never repeat, even when two files are made in the same second. Dates are in UTC, so a file means the same thing on any machine.

Options: `--rows`, `--days` (spread orders over the last N days), `--dirty-rate`, `--seed` and `--local-only` (save to `data_generator/output/` instead of uploading).

### Cleaning rules (`dags/transform.py`)

The rules come from [`notebooks/01_explore_sales.ipynb`](notebooks/01_explore_sales.ipynb):

| Problem | Rule |
|---|---|
| Same order twice | Keep the first copy of each `order_id`; the copy is counted as a duplicate, not rejected |
| Extra spaces | Removed in every column |
| `GAUTENG`, `eft`, ` home & kitchen` | Matched against the list of known values, ignoring case and spaces. Title Case can't do this: it would turn `KwaZulu-Natal` into `Kwazulu-Natal` and `EFT` into `Eft`. |
| Missing value | Rejected: there's no correct value to fill in |
| Unknown category, region or payment method | Rejected |
| Date not a real `YYYY-MM-DD` date | Rejected |
| Quantity not a whole number above 0 | Rejected |
| Price not a number above 0 | Rejected |
| Revenue | Calculated: `quantity × unit_price` |

`clean_sales` returns the clean rows, the rejected rows (with their **original** values and the first rule each one broke), and a summary of counts for the log. The module contains no Airflow code, so it's tested in under a second without Docker.

### The DAG (`dags/sales_pipeline_dag.py`)

| Task | What it does |
|---|---|
| `wait_for_files` | `S3KeySensor` on `incoming/*.csv`. It checks every 30 seconds for up to a minute. In `reschedule` mode it frees its worker slot between checks. With `soft_fail=True`, a run with no new files ends as *skipped*, not *failed*. |
| `transform_files` | Cleans every file in `incoming/`. Writes clean rows to `staging/` and rejected rows to `rejected/`. A file that can't be read is moved to `failed/`, and the other files carry on. Returns the list of files through XCom. |
| `load_to_warehouse` | Inserts all staged files in **one transaction** with `ON CONFLICT (order_id) DO NOTHING`, and logs how many rows were new. |
| `archive_files` | Moves loaded files to `processed/` and deletes their staged copies. If any file was unreadable, it then fails the run with `AirflowFailException`, so someone notices. |

The DAG runs every 10 minutes (`*/10 * * * *`), with `catchup=False`, `max_active_runs=1` and 2 retries per task, 30 seconds apart.

**Safe to re-run at any point.** A file leaves `incoming/` only after its rows are committed, the load is all-or-nothing, and orders already in the table are skipped. If a run fails anywhere, the next run processes the same files again, and nothing is lost or counted twice. This was tested by loading the same file twice: the second load added 0 rows.

### Dashboard

The **Sales Overview** dashboard in Metabase is built from nine questions on `warehouse.sales`, with an **Order Date** filter connected to every card:

| Card | Calculation | Chart |
|---|---|---|
| Total Revenue | Sum of revenue | Number |
| Number of Orders | Count of rows | Number |
| Average Order Value | Average of revenue (one row = one order) | Number |
| Units Sold | Sum of quantity | Number |
| Revenue Over Time | Sum of revenue by order date, per week | Line |
| Revenue by Category | Sum of revenue by category | Bar |
| Revenue by Region | Sum of revenue by region | Row |
| Top 5 Products | Sum of revenue by product, sorted, limit 5 | Row |
| Orders by Payment Method | Count by payment method | Pie |

Metabase stores its questions and dashboards in the `metabase` database in Postgres, so they survive restarts, but not `docker compose down -v`.

---

## CI/CD

`.github/workflows/main.yml` runs on pushes and pull requests to `main`, and from the **Run workflow** button.

| Job | Runs on | What it does |
|---|---|---|
| **Lint** | PRs and `main` | `ruff check .`, hadolint on all four Dockerfiles, `docker compose config` |
| **Unit tests** | PRs and `main` | `pytest` (29 tests), on Python 3.12, like the Airflow image |
| **Build** (×4, matrix) | PRs and `main`, after Lint and Unit tests | Builds each service's image, tagged with the commit id and `latest`. On `main`, publishes it to `ghcr.io/<owner>/mini-data-platform-<service>`. |
| **Deploy to test environment and check the data flow** | `main` only, after all builds | Starts the platform on the runner from the **published** images (`docker compose up --wait`), sets up Metabase through its API, runs `pytest -m integration`, prints the service logs if anything failed, and always removes the environment at the end |

Pull requests therefore check every change without publishing or deploying anything; only a merge into `main` publishes and deploys.

- **Build once, deploy the same thing:** the deploy job pulls the exact images the build job published, by commit id.
- **The test environment** is the Compose stack on a fresh runner, inside a GitHub environment called `test` (listed under **Deployments**). It's created and deleted on every run, so leftovers from an earlier run can't hide a problem.
- **Least privilege:** the workflow's token can only read the code by default. Only the build job gets `packages: write`, and the deploy job gets `packages: read`.
- **Image labels:** every image is built with `org.opencontainers.image.source` pointing to this repository. GitHub requires that link before the workflow's token may create a package on ghcr.io.

## Testing

| Tests | Command | Needs | Checks |
|---|---|---|---|
| `tests/test_transform.py` (29) | `pytest` | Nothing | Every spelling fix, every rejection reason, duplicates, original values kept for rejected rows, summary counts, missing columns, empty files |
| `tests/test_data_flow.py` (3) | `pytest -m integration` | The running platform, with Metabase set up | Uploads 50 orders to MinIO, triggers the DAG and checks: all 50 rows and their revenue in Postgres; the file moved to `processed/`; Metabase's API can query the rows |

`pytest.ini` marks the integration tests and excludes them from a plain `pytest`, so the unit tests stay fast and runnable anywhere.

## Screenshots

**Metabase: Sales Overview dashboard**

![Metabase dashboard](docs/images/metabase-dashboard.png)

**Airflow: `sales_pipeline` runs, each task green**

![Airflow DAG runs](docs/images/airflow-dag-graph.png)

**MinIO: the `sales-data` bucket after processing**

![MinIO bucket](docs/images/minio-bucket.png)

**GitHub Actions: lint, tests, builds, publish and deploy all passing**

![GitHub Actions run](docs/images/github-actions-run.png)

## Troubleshooting

| Problem | Fix |
|---|---|
| A port is already in use | Another program, or another project's containers, is using it (for example 8080). Stop them, or change the host side of the port mapping in `docker-compose.yml`. |
| Airflow or Metabase never becomes healthy | Give Docker Desktop more memory (at least 6 GB), then check `docker compose logs airflow` or `docker compose logs metabase`. |
| Changed a password in `.env`, now Airflow or Metabase can't connect | Postgres only reads `POSTGRES_PASSWORD` when it first creates its volume. Either change it back, or reset with `docker compose down -v` (this deletes all data). |
| Metabase can't connect to the warehouse | The host must be `postgres` and the port `5432`. `localhost` means Metabase's own container. |
| The DAG doesn't appear in Airflow | Check for import errors at the top of the **Dags** page, then `docker compose logs airflow`. |
| The DAG never runs | New DAGs are paused; switch it on. |
| A new file isn't picked up straight away | The sensor only watches for a minute at the start of each 10-minute run. Trigger the DAG, or wait for the next run. |
| A run fails in `archive_files` | A file couldn't be read. Its name is in the error, and the file is in `failed/`. The other files were loaded. |
| Lost the Airflow password | Run the `docker exec airflow cat ...` command in step 6 again. It changes when the container is recreated. |
| `minio/minio` image can't be pulled | MinIO no longer publishes free images; this project uses `cgr.dev/chainguard/minio`. |
| CI: *Publish the image* fails with `denied` | The package was created on ghcr.io before it was linked to the repository. Open the package → **Package settings** → **Manage Actions access**, add this repository with the **Write** role, and re-run the failed jobs. |

---

## Design Decisions

- **Explore first, then code.** The cleaning rules were written after exploring a generated file in a notebook. That's where the Title Case problem showed up.
- **Reject, don't guess.** A missing value replaced with a guess looks like real data. Rejected rows are kept in `rejected/` with their original values and a reason.
- **MinIO prefixes as pipeline stages.** `incoming/`, `staging/`, `rejected/`, `processed/` and `failed/` make every file's state visible in the MinIO console, and make retries safe.
- **Idempotent loads.** The primary key, `ON CONFLICT DO NOTHING`, one transaction per load, and archiving only after the commit mean any run can be repeated safely.
- **Cleaning code without Airflow.** `transform.py` is plain pandas, so it's unit tested without Docker, and the DAG stays short.
- **Connections from environment variables.** Passwords stay in `.env` and are passed to Airflow by Compose, not stored in code or in Airflow's database.
- **One Postgres, three databases.** One service to run, but Airflow's, Metabase's and the warehouse's tables never mix.
- **Standalone Airflow.** The scheduler, API server, DAG processor and triggerer run in one container, which is enough for one small DAG. Production would run them separately.
- **A Dockerfile per service.** All four images are linted, built and published the same way, and the base versions are pinned (except Chainguard's MinIO, which is only available as `latest` without a subscription).
- **Pull requests check, merges deploy.** CI runs on every change; publishing and deploying happen only for code merged into `main`.

## Possible Improvements

- Give Metabase a **read-only Postgres user** for the warehouse, instead of the superuser.
- Store the test environment's passwords in **GitHub secrets** instead of using `.env.example`.
- **Alert by email** when a run fails, as in the earlier projects.
- Use **Airflow's event-driven scheduling** (assets with a watcher), so files are processed as soon as they arrive instead of on a schedule.
- Store the cleaned data in MinIO as **Parquet** files as well, as a small data lake.
- Export the Metabase dashboard **as code**, so it can be recreated in a new environment.
- Run the production-style **Airflow setup**, with a separate scheduler and API server.