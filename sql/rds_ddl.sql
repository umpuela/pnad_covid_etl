-- =============================================================
-- CRIAÇÃO DO BANCO DE DADOS
-- =============================================================

-- CREATE DATABASE db_pnad;
-- GO

USE db_pnad;
GO

-- =============================================================
-- APAGAR TABELAS CASO JÁ EXISTAM
-- =============================================================

IF OBJECT_ID('dbo.fact_monthly_health_summary', 'U') IS NOT NULL
DROP TABLE dbo.fact_monthly_health_summary;

IF OBJECT_ID('dbo.fact_symptom_summary', 'U') IS NOT NULL
DROP TABLE dbo.fact_symptom_summary;

IF OBJECT_ID('dbo.fact_action_summary', 'U') IS NOT NULL
DROP TABLE dbo.fact_action_summary;

IF OBJECT_ID('dbo.fact_location_summary', 'U') IS NOT NULL
DROP TABLE dbo.fact_location_summary;

IF OBJECT_ID('dbo.dim_time', 'U') IS NOT NULL
DROP TABLE dbo.dim_time;

IF OBJECT_ID('dbo.dim_location', 'U') IS NOT NULL
DROP TABLE dbo.dim_location;
GO

-- =============================================================
-- CRIAÇÃO DAS TABELAS DE DIMENSÃO
-- =============================================================

CREATE TABLE dbo.dim_time (
    month_key NVARCHAR(6) NOT NULL PRIMARY KEY,
    [year] NVARCHAR(4) NOT NULL,
    [month] NVARCHAR(2) NOT NULL,
    month_name NVARCHAR(20) NOT NULL
);
GO

CREATE TABLE dbo.dim_location (
    location_key NVARCHAR(50) NOT NULL PRIMARY KEY,
    [state] NVARCHAR(50) NOT NULL,
    region NVARCHAR(50) NOT NULL
);
GO

-- =============================================================
-- CRIAÇÃO DAS TABELAS DE FATO
-- =============================================================

CREATE TABLE dbo.fact_monthly_health_summary (
    month_key NVARCHAR(6) NOT NULL FOREIGN KEY REFERENCES dbo.dim_time(month_key),
    location_key NVARCHAR(50) NOT NULL FOREIGN KEY REFERENCES dbo.dim_location(location_key),
    [year] NVARCHAR(4) NOT NULL,
    [month] NVARCHAR(2) NOT NULL,
    month_name NVARCHAR(20) NOT NULL,
    region NVARCHAR(50) NOT NULL,
    [state] NVARCHAR(50) NOT NULL,
    household_location_type NVARCHAR(10) NOT NULL,
    gender NVARCHAR(10) NOT NULL,
    race NVARCHAR(20) NOT NULL,
    income_bracket NVARCHAR(20) NOT NULL,
    education_level NVARCHAR(50) NOT NULL,
    age_group NVARCHAR(5) NOT NULL,
    contact_restriction_level NVARCHAR(200) NOT NULL,
    has_covid BIT NOT NULL,
    has_health_insurance NVARCHAR(20) NOT NULL,
    reason_for_work_absence NVARCHAR(200) NOT NULL,
    employment_type NVARCHAR(200) NOT NULL,
    total_interviewed INT,
    symptomatic_count INT,
    is_risk_group_count INT,
    sought_healthcare_count INT,
    has_health_insurance_count INT,
    total_symptoms_in_group INT,
    was_tested_for_covid_count INT,
    has_covid_count INT,
    received_emergency_aid_count INT,
    worked_last_week_count INT,
    is_remote_work_count INT,
    was_away_from_work_count INT
);
GO

CREATE TABLE dbo.fact_symptom_summary (
    month_key NVARCHAR(6) NOT NULL FOREIGN KEY REFERENCES dbo.dim_time(month_key),
    location_key NVARCHAR(50) NOT NULL FOREIGN KEY REFERENCES dbo.dim_location(location_key),
    [year] NVARCHAR(4) NOT NULL,
    [month] NVARCHAR(2) NOT NULL,
    month_name NVARCHAR(20) NOT NULL,
    region NVARCHAR(50) NOT NULL,
    [state] NVARCHAR(50) NOT NULL,
    [description] NVARCHAR(255) NOT NULL,
    [count] INT NOT NULL
);
GO

CREATE TABLE dbo.fact_action_summary (
    month_key NVARCHAR(6) NOT NULL FOREIGN KEY REFERENCES dbo.dim_time(month_key),
    location_key NVARCHAR(50) NOT NULL FOREIGN KEY REFERENCES dbo.dim_location(location_key),
    [year] NVARCHAR(4) NOT NULL,
    [month] NVARCHAR(2) NOT NULL,
    month_name NVARCHAR(20) NOT NULL,
    region NVARCHAR(50) NOT NULL,
    [state] NVARCHAR(50) NOT NULL,
    [description] NVARCHAR(255) NOT NULL,
    [count] INT NOT NULL
);
GO

CREATE TABLE dbo.fact_location_summary (
    month_key NVARCHAR(6) NOT NULL FOREIGN KEY REFERENCES dbo.dim_time(month_key),
    location_key NVARCHAR(50) NOT NULL FOREIGN KEY REFERENCES dbo.dim_location(location_key),
    [year] NVARCHAR(4) NOT NULL,
    [month] NVARCHAR(2) NOT NULL,
    month_name NVARCHAR(20) NOT NULL,
    region NVARCHAR(50) NOT NULL,
    [state] NVARCHAR(50) NOT NULL,
    [description] NVARCHAR(255) NOT NULL,
    [count] INT NOT NULL
);
GO

PRINT 'Estrutura das tabelas do RDS SQL SERVER criada com sucesso!';