CREATE SCHEMA IF NOT EXISTS raw;

CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS raw.cbr_rates (
    rate_date date NOT NULL,
    char_code text NOT NULL,
    num_code text NOT NULL,
    name text NOT NULL,
    nominal integer NOT NULL,
    value numeric(18, 8) NOT NULL,
    unit_rate numeric(24, 12) NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rate_date, char_code)
);
CREATE TABLE IF NOT EXISTS mart.daily_rates (
    calendar_date    date            NOT NULL,
    char_code        text            NOT NULL,
    name             text            NOT NULL,
    unit_rate        numeric(24, 12) NOT NULL,
    source_rate_date date            NOT NULL,
    PRIMARY KEY (calendar_date, char_code)
);
