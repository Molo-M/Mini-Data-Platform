# Mini Data Platform (Dockerized)
## Project Goal
Build a functional, end-to-end data platform using **Docker Compose** to manage the full data lifecycle: Collection, Processing, Storage, and Visualization.

---

## Proposed Repo Structure

```
mini-data-platform/
├── .github/workflows/main.yml      # CI/CD: lint, build, deploy to test env, integration tests
├── config/                         # one folder per service: its Dockerfile + config
│   ├── airflow/Dockerfile
│   ├── postgres/Dockerfile
│   ├── postgres/init.sql           # creates the databases + the sales table
│   ├── minio/Dockerfile
│   └── metabase/Dockerfile
├── dags/
│   ├── sales_pipeline_dag.py       # detect → transform → load → archive
│   └── transform.py                # the cleaning/transform functions (plain pandas)
├── data_generator/
│   └── generate_sales.py           # makes a synthetic sales CSV and uploads it to MinIO
├── scripts/ ★
│   └── setup_metabase.py           # connects Metabase to Postgres through its API (used by CI)
├── tests/ ★
│   ├── test_transform.py           # unit tests (fast, no Docker)
│   └── test_data_flow.py           # integration test: MinIO → Airflow → Postgres → Metabase
├── docs/images/ ★                  # diagrams + screenshots
├── docker-compose.yml
├── requirements.txt ★              # host-side packages: generator, tests, linting
├── .env.example ★
├── .gitignore                      # volumes, logs, .env
└── README.md
```

### Steps (a commit after each one, as before)

1. **Infrastructure:** the compose file with the four services, volumes, network, health checks and `.env`. You check all three UIs open.
2. **Data generator:** creates a CSV and uploads it to MinIO.
3. **Transform + unit tests:** plain pandas functions, which I can test fully on my side.
4. **The DAG:** sensor → transform → load → archive.
5. **Metabase:** connect it to the warehouse, then build the dashboard. You build the dashboard in the UI and I guide you; the API script is for CI.
6. **CI:** lint Python (ruff) and the Dockerfiles (hadolint), build all four images, run the unit tests.
7. **CD + data flow validation:** deploy to the test environment and run the integration test.
8. **Documentation:** the architecture and data flow diagrams, README and screenshots.