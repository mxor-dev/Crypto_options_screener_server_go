CREATE TABLE all_tickers_data (
    id SERIAL PRIMARY KEY,
    exchange_name VARCHAR(20) NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    tickers_data JSONB NOT NULL,
    ts BIGINT NOT NULL,
    CONSTRAINT unique_all_tickers_data UNIQUE (exchange_name, symbol, ts)
);

CREATE TABLE kline_data_15m (
    exchange TEXT NOT NULL,
    contract TEXT NOT NULL,
    open_time TIMESTAMPTZ NOT NULL,
    open DOUBLE PRECISION NOT NULL,
    high DOUBLE PRECISION NOT NULL,
    low DOUBLE PRECISION NOT NULL,
    close DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (exchange, contract, open_time)
);

CREATE TABLE all_rv_cone_data (
    exchange_name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    rv_cone_data JSONB NOT NULL,
    ts BIGINT NOT NULL,
    PRIMARY KEY (exchange_name, symbol, ts)
);



CREATE TABLE all_users_data (
    id SERIAL PRIMARY KEY,
    login TEXT NOT NULL UNIQUE,
    pass_hash TEXT NOT NULL DEFAULT '',
    
    bybit_api_key TEXT NOT NULL DEFAULT '',
    bybit_api_secret_encrypted BYTEA NOT NULL DEFAULT ''::bytea,

    fee_rates JSONB NOT NULL DEFAULT '{}'::jsonb,

    registry_time BIGINT NOT NULL DEFAULT 0
);