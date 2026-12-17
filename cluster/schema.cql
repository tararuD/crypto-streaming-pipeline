CREATE KEYSPACE IF NOT EXISTS ks_raw
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};

CREATE KEYSPACE IF NOT EXISTS ks_curated
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};

CREATE TABLE IF NOT EXISTS ks_raw.events_raw (
    key_str text PRIMARY KEY,
    event_time timestamp,
    feed text,
    payload text
);

CREATE TABLE IF NOT EXISTS ks_raw.ticker (
    symbol text,
    eventtime bigint,
    price double,
    volume double,
    highprice double,
    lowprice double,
    pricechangepercent double,
    PRIMARY KEY (symbol, eventtime)
) WITH CLUSTERING ORDER BY (eventtime DESC);

CREATE TABLE IF NOT EXISTS ks_curated.moving_avg (
    symbol text,
    eventtime timestamp,
    ma10 double,
    PRIMARY KEY (symbol, eventtime)
) WITH CLUSTERING ORDER BY (eventtime DESC);

CREATE TABLE IF NOT EXISTS ks_curated.tick_returns (
    symbol text,
    eventtime timestamp,
    avg_price double,
    high_price double,
    low_price double,
    prev_avg double,
    return_pct double,
    PRIMARY KEY (symbol, eventtime)
) WITH CLUSTERING ORDER BY (eventtime DESC);

CREATE TABLE IF NOT EXISTS ks_curated.ticker_ohlc_hourly (
    symbol text,
    ts_hour timestamp,
    open double,
    high double,
    low double,
    close double,
    volume_24h double,
    PRIMARY KEY (symbol, ts_hour)
) WITH CLUSTERING ORDER BY (ts_hour DESC);

CREATE TABLE IF NOT EXISTS ks_curated.news_sentiment (
    key_str text PRIMARY KEY,
    event_time timestamp,
    feed text,
    url text,
    title text,
    summary text,
    sentiment_compound double,
    sentiment_pos double,
    sentiment_neg double,
    sentiment_neu double
);
