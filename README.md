# Weather data ETL Pipeline 

## Overview
This project is an ETL pipeline built with **Apache Airflow (Astro CLI)** to fetch weather data from the Open-Meteo API, transform it, and load it into a Postgres database.

## Features
- Extracts daily weather data from Open-Meteo API
- Transforms data (JSON → structured format)
- Loads into Postgres for analysis
- Containerized with Astro CLI (Docker)
- To see whether data is loaded or not DBeaver is used

## Requirements
- Docker & Docker Desktop
- Astro CLI installed
- DBeaver for viewing data

## Setup
1. Clone the repo:
   ```bash
   git clone https://github.com/Khushi-Kumari947/ETL_pipeline_Airflow_weather_data.git
   cd ETL_pipeline_Airflow_weather_data
