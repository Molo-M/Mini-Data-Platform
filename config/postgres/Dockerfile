FROM postgres:17

# Scripts in this folder run once, when the database is first created.
COPY init.sql /docker-entrypoint-initdb.d/init.sql
