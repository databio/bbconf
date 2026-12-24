# How to run the tests

The tests need an empty Postgres of their own. **They drop every BEDbase table in it after each test.**

### Create the database before running the tests:

```
docker run --rm -it --name bedbase-test \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=docker \
  -e POSTGRES_DB=bedbase_test \
  -p 127.0.0.1:55432:5432 postgres
```

Then run `pytest`.

To use another port or name, set `BBCONF_TEST_DB_PORT` (default `55432`) or `BBCONF_TEST_DB_NAME` (default `bedbase_test`).
So that they never reach a real database, the tests stop at once if the port is 5432, the host is not this computer, or the name does not end in `_test`.
