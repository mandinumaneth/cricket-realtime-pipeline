CREATE SCHEMA IF NOT EXISTS balls;

CREATE TABLE IF NOT EXISTS balls.matches (
    id SERIAL PRIMARY KEY,
    match_id VARCHAR(50) UNIQUE NOT NULL,
    team1 VARCHAR(100),
    team2 VARCHAR(100),
    venue VARCHAR(200),
    match_date DATE,
    status VARCHAR(50),
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS balls.deliveries (
    id SERIAL PRIMARY KEY,
    match_id VARCHAR(50) NOT NULL,
    inning SMALLINT NOT NULL,
    over_number SMALLINT NOT NULL,
    ball_number SMALLINT NOT NULL,
    batsman VARCHAR(100),
    bowler VARCHAR(100),
    runs_scored SMALLINT NOT NULL DEFAULT 0,
    is_wicket BOOLEAN DEFAULT FALSE,
    wicket_type VARCHAR(50),
    is_wide BOOLEAN DEFAULT FALSE,
    is_no_ball BOOLEAN DEFAULT FALSE,
    commentary TEXT,
    polled_at TIMESTAMP WITHOUT TIME ZONE,
    processed_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
    CONSTRAINT uq_deliveries_unique_ball UNIQUE (match_id, inning, over_number, ball_number),
    CONSTRAINT chk_runs_scored_range CHECK (runs_scored >= 0 AND runs_scored <= 6),
    CONSTRAINT chk_over_number_range CHECK (over_number >= 0 AND over_number <= 19),
    CONSTRAINT chk_ball_number_range CHECK (ball_number >= 1 AND ball_number <= 9)
);

CREATE TABLE IF NOT EXISTS balls.failed_log (
    id SERIAL PRIMARY KEY,
    raw_message TEXT,
    error_reason VARCHAR(255),
    failed_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_deliveries_match_id ON balls.deliveries(match_id);
CREATE INDEX IF NOT EXISTS idx_deliveries_batsman ON balls.deliveries(batsman);
CREATE INDEX IF NOT EXISTS idx_deliveries_bowler ON balls.deliveries(bowler);
CREATE INDEX IF NOT EXISTS idx_deliveries_over ON balls.deliveries(over_number);
CREATE INDEX IF NOT EXISTS idx_deliveries_processed_at ON balls.deliveries(processed_at);
CREATE INDEX IF NOT EXISTS idx_failed_log_failed_at ON balls.failed_log(failed_at);
