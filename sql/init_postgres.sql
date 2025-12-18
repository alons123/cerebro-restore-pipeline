-- PostgreSQL initialization script
-- This runs automatically when the database first starts

-- Create the datawarehouse database
CREATE DATABASE datawarehouse;

-- Create the dwuser
CREATE USER dwuser WITH PASSWORD 'dwpassword';

-- Grant privileges
GRANT ALL PRIVILEGES ON DATABASE datawarehouse TO dwuser;
GRANT ALL PRIVILEGES ON DATABASE airflow TO dwuser;

