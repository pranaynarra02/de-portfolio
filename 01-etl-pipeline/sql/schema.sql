-- ============================================================================
-- Database Schema for Sales Data Warehouse
-- ============================================================================
-- This script creates the complete schema for the sales data warehouse
-- including fact tables, dimension tables, and supporting objects
-- ============================================================================

-- Drop existing tables (for clean setup)
DROP TABLE IF EXISTS mv_customer_segments CASCADE;
DROP TABLE IF EXISTS mv_sales_summary CASCADE;
DROP TABLE IF EXISTS fact_daily_sales CASCADE;
DROP TABLE IF EXISTS fact_sales CASCADE;
DROP TABLE IF EXISTS dim_product CASCADE;
DROP TABLE IF EXISTS dim_customer CASCADE;
DROP TABLE IF EXISTS dim_store CASCADE;
DROP TABLE IF EXISTS dim_date CASCADE;
DROP TABLE IF EXISTS etl_pipeline_log CASCADE;

-- ============================================================================
-- Dimension Tables
-- ============================================================================

-- Date Dimension
CREATE TABLE dim_date (
    date_key INTEGER PRIMARY KEY,
    date DATE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    week INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(20) NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_month_start BOOLEAN NOT NULL,
    is_month_end BOOLEAN NOT NULL,
    is_quarter_start BOOLEAN NOT NULL,
    is_quarter_end BOOLEAN NOT NULL,
    days_ago INTEGER
);

-- Create indexes on date dimension
CREATE INDEX idx_dim_date_year ON dim_date(year);
CREATE INDEX idx_dim_date_month ON dim_date(month);
CREATE INDEX idx_dim_date_quarter ON dim_date(quarter);

-- Store Dimension
CREATE TABLE dim_store (
    store_key SERIAL PRIMARY KEY,
    store_id VARCHAR(50) UNIQUE NOT NULL,
    store_name VARCHAR(255) NOT NULL,
    store_type VARCHAR(50),
    region VARCHAR(100),
    country VARCHAR(100),
    city VARCHAR(100),
    address TEXT,
    opening_date DATE,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_store_region ON dim_store(region);
CREATE INDEX idx_dim_store_country ON dim_store(country);

-- Product Dimension
CREATE TABLE dim_product (
    product_key SERIAL PRIMARY KEY,
    product_id VARCHAR(50) UNIQUE NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    product_category VARCHAR(100),
    product_subcategory VARCHAR(100),
    brand VARCHAR(100),
    unit_price DECIMAL(10, 2),
    cost DECIMAL(10, 2),
    weight DECIMAL(10, 2),
    size VARCHAR(50),
    color VARCHAR(50),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_product_category ON dim_product(product_category);
CREATE INDEX idx_dim_product_brand ON dim_product(brand);

-- Customer Dimension (SCD Type 2)
CREATE TABLE dim_customer (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    customer_name VARCHAR(255) NOT NULL,
    email VARCHAR(255),
    phone VARCHAR(50),
    country VARCHAR(100),
    city VARCHAR(100),
    segment VARCHAR(50),
    tier VARCHAR(20),
    is_current BOOLEAN DEFAULT TRUE,
    effective_date DATE NOT NULL DEFAULT CURRENT_DATE,
    end_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (customer_id, effective_date)
);

CREATE INDEX idx_dim_customer_id ON dim_customer(customer_id);
CREATE INDEX idx_dim_customer_current ON dim_customer(customer_id, is_current);
CREATE INDEX idx_dim_customer_segment ON dim_customer(segment);

-- ============================================================================
-- Fact Tables
-- ============================================================================

-- Sales Fact Table
CREATE TABLE fact_sales (
    sales_key SERIAL PRIMARY KEY,
    order_id VARCHAR(100) NOT NULL,
    customer_key INTEGER REFERENCES dim_customer(customer_key),
    product_key INTEGER REFERENCES dim_product(product_key),
    store_key INTEGER REFERENCES dim_store(store_key),
    date_key INTEGER REFERENCES dim_date(date_key),
    order_date DATE NOT NULL,
    ship_date DATE,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price DECIMAL(10, 2) NOT NULL CHECK (unit_price >= 0),
    discount DECIMAL(5, 2) DEFAULT 0 CHECK (discount >= 0 AND discount <= 100),
    revenue DECIMAL(12, 2) GENERATED ALWAYS AS (quantity * unit_price * (1 - discount / 100)) STORED,
    cost DECIMAL(10, 2),
    profit DECIMAL(12, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for query performance
CREATE INDEX idx_fact_sales_order_id ON fact_sales(order_id);
CREATE INDEX idx_fact_sales_customer_key ON fact_sales(customer_key);
CREATE INDEX idx_fact_sales_product_key ON fact_sales(product_key);
CREATE INDEX idx_fact_sales_store_key ON fact_sales(store_key);
CREATE INDEX idx_fact_sales_date_key ON fact_sales(date_key);
CREATE INDEX idx_fact_sales_order_date ON fact_sales(order_date);
CREATE INDEX idx_fact_sales_revenue ON fact_sales(revenue);

-- Daily Sales Fact Table (Aggregated)
CREATE TABLE fact_daily_sales (
    daily_sales_key SERIAL PRIMARY KEY,
    date_key INTEGER REFERENCES dim_date(date_key),
    product_key INTEGER REFERENCES dim_product(product_key),
    store_key INTEGER REFERENCES dim_store(store_key),
    date DATE NOT NULL,
    product_category VARCHAR(100),
    store_region VARCHAR(100),
    total_orders INTEGER NOT NULL DEFAULT 0,
    total_quantity INTEGER NOT NULL DEFAULT 0,
    total_revenue DECIMAL(15, 2) NOT NULL DEFAULT 0,
    total_cost DECIMAL(15, 2) NOT NULL DEFAULT 0,
    total_profit DECIMAL(15, 2) NOT NULL DEFAULT 0,
    average_discount DECIMAL(5, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (date_key, product_key, store_key)
);

CREATE INDEX idx_fact_daily_sales_date ON fact_daily_sales(date);
CREATE INDEX idx_fact_daily_sales_category ON fact_daily_sales(product_category);
CREATE INDEX idx_fact_daily_sales_region ON fact_daily_sales(store_region);

-- ============================================================================
-- Materialized Views
-- ============================================================================

-- Sales Summary Materialized View
CREATE MATERIALIZED VIEW mv_sales_summary AS
SELECT
    d.year,
    d.quarter,
    d.month,
    p.product_category,
    s.region AS store_region,
    COUNT(*) AS total_orders,
    SUM(fs.quantity) AS total_quantity,
    SUM(fs.revenue) AS total_revenue,
    SUM(fs.cost) AS total_cost,
    SUM(fs.profit) AS total_profit,
    AVG(fs.revenue) AS avg_order_value,
    AVG(fs.discount) AS avg_discount
FROM fact_sales fs
JOIN dim_date d ON fs.date_key = d.date_key
JOIN dim_product p ON fs.product_key = p.product_key
JOIN dim_store s ON fs.store_key = s.store_key
GROUP BY
    d.year, d.quarter, d.month,
    p.product_category, s.region;

CREATE INDEX idx_mv_sales_summary_year ON mv_sales_summary(year);
CREATE INDEX idx_mv_sales_summary_category ON mv_sales_summary(product_category);

-- Customer Segments Materialized View
CREATE MATERIALIZED VIEW mv_customer_segments AS
SELECT
    c.customer_id,
    c.customer_name,
    c.segment,
    c.tier,
    COUNT(DISTINCT fs.order_id) AS total_orders,
    SUM(fs.revenue) AS total_revenue,
    AVG(fs.revenue) AS avg_order_value,
    MIN(fs.order_date) AS first_order_date,
    MAX(fs.order_date) AS last_order_date,
    EXTRACT(DAY FROM (MAX(fs.order_date) - MIN(fs.order_date))) AS customer_days,
    CASE
        WHEN COUNT(DISTINCT fs.order_id) > 10 THEN 'VIP'
        WHEN COUNT(DISTINCT fs.order_id) > 5 THEN 'High Value'
        WHEN COUNT(DISTINCT fs.order_id) > 2 THEN 'Regular'
        ELSE 'New'
    END AS calculated_segment
FROM dim_customer c
JOIN fact_sales fs ON c.customer_key = fs.customer_key AND c.is_current = TRUE
GROUP BY
    c.customer_id, c.customer_name, c.segment, c.tier;

CREATE UNIQUE INDEX idx_mv_customer_segments_id ON mv_customer_segments(customer_id);
CREATE INDEX idx_mv_customer_segments_segment ON mv_customer_segments(segment);

-- ============================================================================
-- ETL Logging Table
-- ============================================================================

CREATE TABLE etl_pipeline_log (
    id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    duration_seconds INTEGER,
    records_processed INTEGER,
    error_message TEXT,
    metadata JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_etl_log_pipeline ON etl_pipeline_log(pipeline_name);
CREATE INDEX idx_etl_log_status ON etl_pipeline_log(status);
CREATE INDEX idx_etl_log_start_time ON etl_pipeline_log(start_time);

-- ============================================================================
-- Sample Data Insertion
-- ============================================================================

-- Insert date dimension data (2020-2025)
INSERT INTO dim_date (date_key, date, year, month, day, quarter, week, day_of_week, day_name, month_name,
                      is_weekend, is_month_start, is_month_end, is_quarter_start, is_quarter_end, days_ago)
SELECT
    (EXTRACT(YEAR FROM d)::INT * 10000 +
     EXTRACT(MONTH FROM d)::INT * 100 +
     EXTRACT(DAY FROM d)::INT)::INTEGER AS date_key,
    d::DATE AS date,
    EXTRACT(YEAR FROM d)::INT AS year,
    EXTRACT(MONTH FROM d)::INT AS month,
    EXTRACT(DAY FROM d)::INT AS day,
    EXTRACT(QUARTER FROM d)::INT AS quarter,
    EXTRACT(WEEK FROM d)::INT AS week,
    EXTRACT(DOW FROM d)::INT AS day_of_week,
    TO_CHAR(d, 'Day') AS day_name,
    TO_CHAR(d, 'Month') AS month_name,
    EXTRACT(DOW FROM d)::INT IN (0, 6) AS is_weekend,
    d = DATE_TRUNC('month', d) AS is_month_start,
    d = (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::DATE AS is_month_end,
    EXTRACT(MONTH FROM d)::INT IN (1, 4, 7, 10) AND
    EXTRACT(DAY FROM d)::INT <= 7 AS is_quarter_start,
    EXTRACT(MONTH FROM d)::INT IN (3, 6, 9, 12) AND
    d >= (DATE_TRUNC('quarter', d) + INTERVAL '2 months')::DATE AND
    d <= (DATE_TRUNC('quarter', d) + INTERVAL '3 months - 1 day')::DATE AS is_quarter_end,
    (CURRENT_DATE - d::DATE)::INT AS days_ago
FROM generate_series('2020-01-01'::DATE, '2025-12-31'::DATE, INTERVAL '1 day') d;

-- Insert sample stores
INSERT INTO dim_store (store_id, store_name, store_type, region, country, city, opening_date) VALUES
('STORE001', 'Downtown Manhattan', 'Retail', 'North America', 'USA', 'New York', '2018-01-15'),
('STORE002', 'Chicago Loop', 'Retail', 'North America', 'USA', 'Chicago', '2018-03-20'),
('STORE003', 'San Francisco Center', 'Retail', 'North America', 'USA', 'San Francisco', '2018-06-10'),
('STORE004', 'London Oxford Street', 'Retail', 'Europe', 'UK', 'London', '2019-02-14'),
('STORE005', 'Paris Champs-Élysées', 'Retail', 'Europe', 'France', 'Paris', '2019-05-22'),
('STORE006', 'Tokyo Shibuya', 'Retail', 'Asia', 'Japan', 'Tokyo', '2019-08-30'),
('STORE007', 'Sydney CBD', 'Retail', 'Oceania', 'Australia', 'Sydney', '2020-01-10'),
('STORE008', 'Toronto Eaton Centre', 'Retail', 'North America', 'Canada', 'Toronto', '2020-04-18');

-- Insert sample products
INSERT INTO dim_product (product_id, product_name, product_category, product_subcategory, brand, unit_price, cost) VALUES
('PROD001', 'Wireless Bluetooth Headphones', 'Electronics', 'Audio', 'SoundMax', 149.99, 75.00),
('PROD002', 'Smart Watch Series 5', 'Electronics', 'Wearables', 'TechWatch', 399.99, 200.00),
('PROD003', 'Organic Cotton T-Shirt', 'Clothing', 'Tops', 'EcoWear', 29.99, 12.00),
('PROD004', 'Running Shoes Pro', 'Footwear', 'Athletic', 'SpeedRunner', 129.99, 60.00),
('PROD005', 'Stainless Steel Water Bottle', 'Accessories', 'Hydration', 'EcoBottle', 24.99, 10.00),
('PROD006', 'Laptop Backpack', 'Accessories', 'Bags', 'TechPack', 79.99, 35.00),
('PROD007', 'Yoga Mat Premium', 'Sports', 'Fitness', 'ZenFit', 49.99, 20.00),
('PROD008', 'Ceramic Coffee Mug Set', 'Home', 'Kitchen', 'HomeStyle', 34.99, 15.00);

-- Insert sample customers
INSERT INTO dim_customer (customer_id, customer_name, email, country, city, segment, tier, is_current) VALUES
('CUST001', 'John Smith', 'john.smith@email.com', 'USA', 'New York', 'High', 'Gold', TRUE),
('CUST002', 'Sarah Johnson', 'sarah.j@email.com', 'USA', 'Chicago', 'Medium', 'Silver', TRUE),
('CUST003', 'Michael Chen', 'm.chen@email.com', 'Canada', 'Toronto', 'High', 'Gold', TRUE),
('CUST004', 'Emma Wilson', 'emma.w@email.com', 'UK', 'London', 'Medium', 'Silver', TRUE),
('CUST005', 'David Brown', 'd.brown@email.com', 'USA', 'San Francisco', 'VIP', 'Platinum', TRUE),
('CUST006', 'Lisa Anderson', 'lisa.a@email.com', 'Australia', 'Sydney', 'Low', 'Bronze', TRUE),
('CUST007', 'James Taylor', 'j.taylor@email.com', 'USA', 'New York', 'Medium', 'Silver', TRUE),
('CUST008', 'Sophie Martinez', 'sophie.m@email.com', 'France', 'Paris', 'High', 'Gold', TRUE);

-- ============================================================================
-- Grants
-- ============================================================================

-- Grant necessary permissions
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO airflow_user;
-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO airflow_user;

-- ============================================================================
-- Comments
-- ============================================================================

COMMENT ON TABLE dim_date IS 'Date dimension table with all date attributes';
COMMENT ON TABLE dim_store IS 'Store dimension with location and attributes';
COMMENT ON TABLE dim_product IS 'Product dimension with category and pricing';
COMMENT ON TABLE dim_customer IS 'Customer dimension with SCD Type 2 support';
COMMENT ON TABLE fact_sales IS 'Sales fact table with transaction-level data';
COMMENT ON TABLE fact_daily_sales IS 'Daily aggregated sales fact table';
COMMENT ON TABLE mv_sales_summary IS 'Pre-aggregated sales summary by period and category';
COMMENT ON TABLE mv_customer_segments IS 'Customer segmentation and metrics';
COMMENT ON TABLE etl_pipeline_log IS 'ETL pipeline execution log';
