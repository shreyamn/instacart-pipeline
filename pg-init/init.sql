CREATE TABLE IF NOT EXISTS raw_orders (
    order_id INTEGER,
    user_id INTEGER,
    product_id INTEGER,
    add_to_cart_order INTEGER,
    reordered INTEGER,
    order_dow INTEGER,
    order_hour_of_day INTEGER,
    days_since_prior_order REAL,
    event_date DATE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(order_id, product_id)
);

CREATE TABLE IF NOT EXISTS daily_demand (
    event_date DATE,
    product_id INTEGER,
    units INTEGER,
    UNIQUE(event_date, product_id)
);

CREATE TABLE IF NOT EXISTS demand_forecast (
    forecast_date DATE,
    product_id INTEGER,
    predicted_date DATE,
    forecast_units INTEGER,
    method VARCHAR(64),
    created_at TIMESTAMPTZ DEFAULT NOW()
);
