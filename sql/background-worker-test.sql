-- jobs run in the database that the scheduler is connected to
\c postgres
CREATE EXTENSION pg_cron;

-- a job survives notices from its own parallel workers while its message
-- queue is full
CREATE TABLE numbers AS SELECT i FROM generate_series(1,5000) i;
ALTER TABLE numbers SET (parallel_workers = 2);
CREATE FUNCTION noisy(i int) RETURNS int LANGUAGE plpgsql PARALLEL SAFE AS $$
BEGIN
  RAISE NOTICE '% %', i, repeat('x', 200);
  RETURN i;
END;
$$;
CREATE MATERIALIZED VIEW noisy_numbers AS
  SELECT noisy(i) AS i FROM numbers WITH NO DATA;
ALTER DATABASE postgres SET parallel_setup_cost = 0;
ALTER DATABASE postgres SET parallel_tuple_cost = 0;

SELECT cron.schedule('noisy', '1 second', 'REFRESH MATERIALIZED VIEW noisy_numbers');

DO $$
BEGIN
  FOR i IN 1..600 LOOP
    EXIT WHEN EXISTS (SELECT 1 FROM cron.job_run_details WHERE end_time IS NOT NULL);
    PERFORM pg_sleep(0.1);
  END LOOP;
END;
$$;
SELECT cron.unschedule('noisy');
SELECT status, return_message FROM cron.job_run_details ORDER BY runid LIMIT 1;
SELECT count(*) FROM noisy_numbers;

-- cleaning
ALTER DATABASE postgres RESET parallel_setup_cost;
ALTER DATABASE postgres RESET parallel_tuple_cost;
DROP EXTENSION pg_cron;
DROP MATERIALIZED VIEW noisy_numbers;
DROP FUNCTION noisy(int);
DROP TABLE numbers;
