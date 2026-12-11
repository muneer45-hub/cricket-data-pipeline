-- Stage 2: tables for CricAPI match data

-- One row per match
CREATE TABLE IF NOT EXISTS matches (
    match_id        VARCHAR(50) PRIMARY KEY,
    match_name      TEXT,
    match_type      VARCHAR(20),
    status          TEXT,
    venue           TEXT,
    match_date      DATE,
    match_datetime  TIMESTAMP,
    team1           VARCHAR(100),
    team2           VARCHAR(100),
    series_id       VARCHAR(50),
    match_started   BOOLEAN,
    match_ended     BOOLEAN,
    loaded_at       TIMESTAMP DEFAULT NOW()
);

-- One row per innings of a match
CREATE TABLE IF NOT EXISTS match_scores (
    match_id   VARCHAR(50) REFERENCES matches(match_id),
    inning     VARCHAR(150),
    runs       INT,
    wickets    INT,
    overs      NUMERIC(4,1),
    PRIMARY KEY (match_id, inning)
);
