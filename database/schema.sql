-- COVID-19 Database Schema
-- Database: covid_db

CREATE TABLE IF NOT EXISTS daily_trends (
    country         TEXT NOT NULL,
    date            DATE NOT NULL,
    new_cases       BIGINT CHECK (new_cases >= 0),
    new_deaths      BIGINT CHECK (new_deaths >= 0),
    total_cases     BIGINT CHECK (total_cases >= 0),
    total_deaths    BIGINT CHECK (total_deaths >= 0),
    total_recovered BIGINT CHECK (total_recovered >= 0),
    active_cases    BIGINT CHECK (active_cases >= 0),
    PRIMARY KEY (country, date)
);

CREATE TABLE IF NOT EXISTS country_totals (
    country      TEXT PRIMARY KEY,
    total_cases  BIGINT CHECK (total_cases >= 0),
    total_deaths BIGINT CHECK (total_deaths >= 0),
    last_date    DATE
);

CREATE TABLE IF NOT EXISTS daily_summary (
    date         DATE PRIMARY KEY,
    new_cases    BIGINT,
    new_deaths   BIGINT,
    total_cases  BIGINT,
    total_deaths BIGINT,
    countries    INTEGER
);
