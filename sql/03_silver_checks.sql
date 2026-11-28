WITH raw_cnt AS (
  SELECT h.type AS event_type, COUNT(*) AS c
  FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_20170401`, UNNEST(hits) AS h
  GROUP BY 1),
silver_cnt AS (
  SELECT event_type, COUNT(*) AS c
  FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
  WHERE event_date = '2017-04-01'
  GROUP BY 1)
SELECT event_type, r.c AS raw_rows, s.c AS silver_rows, r.c - s.c AS diff
FROM raw_cnt r FULL OUTER JOIN silver_cnt s USING (event_type);