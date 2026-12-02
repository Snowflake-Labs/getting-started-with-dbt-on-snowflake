SHOW TABLES IN DATABASE tasty_bytes_dbt_db;

-------------------------------
--||What is a TRANSIENT Table
-------------------------------
/*
-----------------
What
-----------------
A transient table in Snowflake is a table that keeps its data until you explicitly drop it, like a permanent table, but has no Fail-safe period. That makes it cheaper to store, but its data is less protected.

-----------------
Why use one
-----------------
Lower storage cost. You don't pay for the 7 days of Fail-safe storage, which adds up quickly on large tables with a lot of churn.
It suits data you can recreate, such as staging tables, ETL intermediates and dbt models that get rebuilt on every run.
Trade-off After the Time Travel window ends (at most 1 day), the data can't be recovered, not even by Snowflake Support.
*/
-------------------------------

SHOW VIEWS IN DATABASE tasty_bytes_dbt_db;

SHOW VIEWS IN DATABASE tasty_bytes_dbt_db
  ->> SELECT "schema_name", "name", "created_on"
      FROM $1
      WHERE "schema_name" != 'INFORMATION_SCHEMA'
      ORDER BY 1, 2;



--------------------------------------------------------------
--------------------------------------------------------------