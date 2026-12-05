-- COVID-19 Database Queries

-- 1. Top 10 countries by total cases
SELECT country, total_cases, total_deaths, last_date
FROM country_totals
ORDER BY total_cases DESC NULLS LAST
LIMIT 10;


-- 2. Latest daily global summary
SELECT *
FROM daily_summary
ORDER BY date DESC
LIMIT 1;


-- 3. Daily cases and deaths
SELECT date, new_cases, new_deaths
FROM daily_summary
ORDER BY date;


-- 4. Daily trends for a specific country (replace Egypt if needed)
SELECT *
FROM daily_trends
WHERE country = 'Egypt'
ORDER BY date;


-- 5. Top 10 countries by total deaths
SELECT country, total_cases, total_deaths, last_date
FROM country_totals
ORDER BY total_deaths DESC NULLS LAST
LIMIT 10;


-- 6. Latest trends for all countries
SELECT DISTINCT ON (country)
    country, date, new_cases, new_deaths,
    total_cases, total_deaths, total_recovered, active_cases
FROM daily_trends
ORDER BY country, date DESC;
