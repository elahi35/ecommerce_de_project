-- ================================================================
-- FILE: 01_create_database.sql
-- PURPOSE: Create the SQL Server database and all staging tables
-- RUN THIS ONCE before starting the pipeline
-- ================================================================

CREATE DATABASE ecommerce_de;
GO

USE ecommerce_de;
GO

-- Schema for pipeline audit tables
CREATE SCHEMA pipeline_audit;
GO

-- Schema for staging tables (Silver layer equivalent in SQL Server)
CREATE SCHEMA staging;
GO

-- ================================================================
-- AUDIT TABLE: Track every file loaded in Bronze
-- ================================================================
CREATE TABLE pipeline_audit.bronze_load_log (
    id          BIGINT       NOT NULL IDENTITY(1,1) PRIMARY KEY,
    table_name  VARCHAR(50)  NOT NULL,
    source_file VARCHAR(500) NOT NULL,
    output_file VARCHAR(500) NOT NULL,
    row_count   INT          NOT NULL,
    batch_date  VARCHAR(10)  NOT NULL,
    loaded_at   DATETIME2    NOT NULL DEFAULT GETUTCDATE(),
    status      VARCHAR(20)  NOT NULL DEFAULT 'SUCCESS'
);
GO

-- ================================================================
-- AUDIT TABLE: Track Silver transformations
-- ================================================================
CREATE TABLE pipeline_audit.silver_transform_log (
    id              BIGINT       NOT NULL IDENTITY(1,1) PRIMARY KEY,
    table_name      VARCHAR(50)  NOT NULL,
    input_rows      INT          NOT NULL,
    output_rows     INT          NOT NULL,
    rejected_rows   INT          NOT NULL DEFAULT 0,
    batch_date      VARCHAR(10)  NOT NULL,
    transformed_at  DATETIME2    NOT NULL DEFAULT GETUTCDATE(),
    status          VARCHAR(20)  NOT NULL DEFAULT 'SUCCESS',
    notes           NVARCHAR(MAX) NULL
);
GO

-- ================================================================
-- STAGING TABLE: Customers (Silver cleaned version in SQL Server)
-- ================================================================
CREATE TABLE staging.customers (
    customer_id      INT           NOT NULL PRIMARY KEY,
    first_name       NVARCHAR(100) NOT NULL,
    last_name        NVARCHAR(100) NOT NULL,
    email            VARCHAR(255)  NOT NULL,
    phone            VARCHAR(20),
    city             NVARCHAR(100),
    country          CHAR(2),
    signup_date      DATE,
    is_premium       BIT           NOT NULL DEFAULT 0,
    age              INT,
    email_verified   BIT,
    customer_segment VARCHAR(20),
    batch_date       VARCHAR(10)   NOT NULL,
    loaded_at        DATETIME2     NOT NULL DEFAULT GETUTCDATE()
);
GO

CREATE INDEX IX_customers_email ON staging.customers(email);
GO

-- ================================================================
-- STAGING TABLE: Products
-- ================================================================
CREATE TABLE staging.products (
    product_id       INT            NOT NULL PRIMARY KEY,
    product_name     NVARCHAR(255)  NOT NULL,
    category         VARCHAR(50)    NOT NULL,
    brand            NVARCHAR(100),
    price            DECIMAL(10,2)  NOT NULL,
    discounted_price DECIMAL(10,2),
    stock_qty        INT            NOT NULL DEFAULT 0,
    weight_kg        DECIMAL(8,2),
    is_active        BIT            NOT NULL DEFAULT 1,
    price_currency   CHAR(3)        NOT NULL DEFAULT 'INR',
    discount_pct     DECIMAL(5,2)   NOT NULL DEFAULT 0,
    batch_date       VARCHAR(10)    NOT NULL,
    loaded_at        DATETIME2      NOT NULL DEFAULT GETUTCDATE()
);
GO

CREATE INDEX IX_products_category ON staging.products(category);
GO

-- ================================================================
-- STAGING TABLE: Orders
-- ================================================================
CREATE TABLE staging.orders (
    order_id         VARCHAR(20)    NOT NULL PRIMARY KEY,
    customer_id      INT            NOT NULL,
    order_date       DATETIME2      NOT NULL,
    status           VARCHAR(20)    NOT NULL,
    payment_method   VARCHAR(30),
    shipping_city    NVARCHAR(100),
    shipping_country CHAR(2),
    total_amount     DECIMAL(12,2),
    discount_code    VARCHAR(20),
    delivery_date    DATE,
    order_year       INT,
    order_month      INT,
    order_day        INT,
    batch_date       VARCHAR(10)    NOT NULL,
    loaded_at        DATETIME2      NOT NULL DEFAULT GETUTCDATE()
);
GO

CREATE INDEX IX_orders_customer   ON staging.orders(customer_id);
CREATE INDEX IX_orders_date       ON staging.orders(order_date);
CREATE INDEX IX_orders_status     ON staging.orders(status);
GO

-- ================================================================
-- STAGING TABLE: Order Items
-- ================================================================
CREATE TABLE staging.order_items (
    item_id           BIGINT         NOT NULL PRIMARY KEY,
    order_id          VARCHAR(20)    NOT NULL,
    product_id        INT            NOT NULL,
    quantity          INT            NOT NULL,
    unit_price        DECIMAL(10,2)  NOT NULL,
    total_price       DECIMAL(12,2)  NOT NULL,
    discount_applied  DECIMAL(5,2)   NOT NULL DEFAULT 0,
    price_mismatch    BIT            NOT NULL DEFAULT 0,
    batch_date        VARCHAR(10)    NOT NULL,
    loaded_at         DATETIME2      NOT NULL DEFAULT GETUTCDATE()
);
GO

CREATE INDEX IX_items_order   ON staging.order_items(order_id);
CREATE INDEX IX_items_product ON staging.order_items(product_id);
GO
