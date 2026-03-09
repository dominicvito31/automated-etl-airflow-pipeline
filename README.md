# Automated ETL Pipeline with Data Validation

This project implements an automated ETL pipeline with integrated data quality validation.

## Pipeline Workflow

Extract → Validate → Transform → Load

## Features

* Modular ETL architecture
* Data validation using Great Expectations
* Automated orchestration with Apache Airflow
* Data storage in MongoDB

## Data Validation Rules

* Unique primary keys
* Valid numerical ranges
* Non-null constraints
* Categorical value checks

## Tech Stack

Python, PySpark, Great Expectations, Apache Airflow, MongoDB