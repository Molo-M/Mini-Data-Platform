"""
Set up Metabase through its API, without clicking through the web pages.

1. Wait until Metabase has started.
2. Create the admin user (only on a brand-new Metabase), or log in.
3. Connect the "Sales Warehouse" database (only if it isn't connected yet).

Used by the CI/CD workflow, where each test environment starts empty.
Safe to run more than once. Settings come from .env:
    METABASE_ADMIN_EMAIL, METABASE_ADMIN_PASSWORD, POSTGRES_USER, POSTGRES_PASSWORD

Run from the project root:
    python scripts/setup_metabase.py
"""

import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
METABASE_URL = os.getenv("METABASE_URL", "http://localhost:3000")
DATABASE_NAME = "Sales Warehouse"


def wait_for_metabase(timeout=300):
    """Metabase answers 503 while it starts; wait until /api/health says ok."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(f"{METABASE_URL}/api/health", timeout=5).status_code == 200:
                return
        except requests.ConnectionError:
            pass  # not accepting connections yet
        time.sleep(5)
    raise TimeoutError(f"Metabase didn't start within {timeout} seconds")


def get_session():
    """
    Return a session id for the admin user. On a brand-new Metabase the admin
    doesn't exist yet, so it's created with the one-time setup token.
    """
    email = os.environ["METABASE_ADMIN_EMAIL"]
    password = os.environ["METABASE_ADMIN_PASSWORD"]

    properties = requests.get(f"{METABASE_URL}/api/session/properties", timeout=10).json()
    if not properties.get("has-user-setup"):
        response = requests.post(f"{METABASE_URL}/api/setup", timeout=30, json={
            "token": properties["setup-token"],
            "user": {"email": email, "password": password,
                     "first_name": "Admin", "last_name": "User"},
            "prefs": {"site_name": "Mini Data Platform", "allow_tracking": False},
        })
        response.raise_for_status()
        print(f"Created Metabase admin {email}")

    response = requests.post(f"{METABASE_URL}/api/session", timeout=30,
                             json={"username": email, "password": password})
    response.raise_for_status()
    return response.json()["id"]


def find_or_add_database(session):
    """Return the id of the Sales Warehouse database, connecting it first if needed."""
    headers = {"X-Metabase-Session": session}
    response = requests.get(f"{METABASE_URL}/api/database", headers=headers, timeout=30)
    response.raise_for_status()
    databases = response.json()
    if isinstance(databases, dict):  # newer versions wrap the list in {"data": [...]}
        databases = databases["data"]
    for database in databases:
        if database["name"] == DATABASE_NAME:
            return database["id"]

    # Metabase runs inside Docker, so it reaches Postgres by its service name
    response = requests.post(f"{METABASE_URL}/api/database", headers=headers, timeout=60, json={
        "engine": "postgres",
        "name": DATABASE_NAME,
        "details": {
            "host": "postgres",
            "port": 5432,
            "dbname": "warehouse",
            "user": os.environ["POSTGRES_USER"],
            "password": os.environ["POSTGRES_PASSWORD"],
        },
    })
    response.raise_for_status()  # Metabase tests the connection first; a bad login fails here
    print(f"Connected the '{DATABASE_NAME}' database")
    return response.json()["id"]


def main():
    load_dotenv(PROJECT_ROOT / ".env")
    wait_for_metabase()
    database_id = find_or_add_database(get_session())
    print(f"Metabase is ready. '{DATABASE_NAME}' has id {database_id}.")


if __name__ == "__main__":
    main()
