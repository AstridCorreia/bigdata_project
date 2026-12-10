-- Silver -> gold with Trino (catalog lakehouse = Iceberg REST on Polaris)
-- Home advantage = points per match at home - points per match away (3 for a win, 1 for a draw).
-- Each team is compared with itself, so the strength of the teams cancels out.

CREATE SCHEMA IF NOT EXISTS lakehouse.football_gold;

CREATE OR REPLACE TABLE lakehouse.football_gold.home_advantage_by_decade AS
SELECT
    decade,
    count(*) FILTER (WHERE venue = 'home') AS matches,
    avg(points) FILTER (WHERE venue = 'home') AS home_points_per_match,
    avg(points) FILTER (WHERE venue = 'away') AS away_points_per_match,
    avg(points) FILTER (WHERE venue = 'home') - avg(points) FILTER (WHERE venue = 'away') AS home_advantage,
    avg(IF(points = 3, 1, 0)) FILTER (WHERE venue = 'home') AS home_win_rate,
    avg(IF(points = 1, 1, 0)) FILTER (WHERE venue = 'home') AS draw_rate,
    avg(IF(points = 3, 1, 0)) FILTER (WHERE venue = 'away') AS away_win_rate
FROM lakehouse.football_silver.team_matches
WHERE venue IN ('home', 'away')
GROUP BY decade;

CREATE OR REPLACE TABLE lakehouse.football_gold.home_advantage_by_competition AS
SELECT
    competition_type,
    count(*) FILTER (WHERE venue = 'home') AS matches,
    avg(points) FILTER (WHERE venue = 'home') AS home_points_per_match,
    avg(points) FILTER (WHERE venue = 'away') AS away_points_per_match,
    avg(points) FILTER (WHERE venue = 'home') - avg(points) FILTER (WHERE venue = 'away') AS home_advantage,
    avg(IF(points = 3, 1, 0)) FILTER (WHERE venue = 'home') AS home_win_rate,
    avg(IF(points = 3, 1, 0)) FILTER (WHERE venue = 'away') AS away_win_rate
FROM lakehouse.football_silver.team_matches
WHERE venue IN ('home', 'away') AND match_date >= DATE '2000-01-01'
GROUP BY competition_type;

CREATE OR REPLACE TABLE lakehouse.football_gold.shootout_first_shooter AS
SELECT
    count(*) AS shootouts,
    count(*) FILTER (WHERE first_shooter IS NULL) AS first_shooter_unknown,
    count(*) FILTER (WHERE first_shooter IS NOT NULL) AS first_shooter_known,
    count(*) FILTER (WHERE first_shooter_won) AS first_shooter_wins,
    avg(IF(first_shooter_won, 1, 0)) FILTER (WHERE first_shooter IS NOT NULL) AS first_shooter_win_rate
FROM lakehouse.football_silver.shootouts;

SELECT decade, matches,
       round(home_points_per_match, 3) AS home_ppm,
       round(away_points_per_match, 3) AS away_ppm,
       round(home_advantage, 3) AS home_advantage,
       round(100 * home_win_rate, 1) AS home_win_pct,
       round(100 * away_win_rate, 1) AS away_win_pct
FROM lakehouse.football_gold.home_advantage_by_decade
ORDER BY decade;

SELECT competition_type, matches,
       round(home_advantage, 3) AS home_advantage,
       round(100 * home_win_rate, 1) AS home_win_pct,
       round(100 * away_win_rate, 1) AS away_win_pct
FROM lakehouse.football_gold.home_advantage_by_competition
ORDER BY home_advantage DESC;

SELECT shootouts, first_shooter_unknown, first_shooter_known, first_shooter_wins,
       round(100 * first_shooter_win_rate, 1) AS first_shooter_win_pct
FROM lakehouse.football_gold.shootout_first_shooter;
