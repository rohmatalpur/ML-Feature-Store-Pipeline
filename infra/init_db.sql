CREATE TABLE IF NOT EXISTS users (
    user_id     VARCHAR(36) PRIMARY KEY,
    age_group   VARCHAR(10)  NOT NULL,
    days_since_signup INTEGER NOT NULL,
    tier        VARCHAR(20)  NOT NULL,
    country     VARCHAR(100) NOT NULL,
    created_at  TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS products (
    product_id  VARCHAR(36)    PRIMARY KEY,
    category    VARCHAR(50)    NOT NULL,
    list_price  DECIMAL(10, 2) NOT NULL,
    rating      DECIMAL(3, 1)  NOT NULL,
    brand       VARCHAR(100)   NOT NULL
);

CREATE TABLE IF NOT EXISTS transactions (
    txn_id      VARCHAR(36)    PRIMARY KEY,
    user_id     VARCHAR(36)    NOT NULL REFERENCES users(user_id),
    product_id  VARCHAR(36)    NOT NULL REFERENCES products(product_id),
    amount      DECIMAL(10, 2) NOT NULL,
    channel     VARCHAR(20)    NOT NULL,
    timestamp   TIMESTAMP      NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_txn_user_ts    ON transactions(user_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_txn_product_ts ON transactions(product_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_txn_ts         ON transactions(timestamp);

-- Metrics table written by monitoring scripts and read by Grafana
CREATE TABLE IF NOT EXISTS feature_metrics (
    id             SERIAL PRIMARY KEY,
    recorded_at    TIMESTAMP NOT NULL DEFAULT NOW(),
    feature_view   VARCHAR(100) NOT NULL,
    metric_name    VARCHAR(100) NOT NULL,
    metric_value   DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metrics_fv_ts ON feature_metrics(feature_view, recorded_at);
