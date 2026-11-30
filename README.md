# Python API to PostgreSQL ETL Pipeline

A beginner-friendly data engineering project that extracts economic indicators from the World Bank API, transforms the response with Pandas, and loads the cleaned records into PostgreSQL.

## What it does

1. **Extract:** Calls the World Bank API for India's GDP (current US$) and population indicators.
2. **Transform:** Converts API responses into a tidy tabular format, handles missing values, validates numeric values, and removes duplicates.
3. **Load:** Creates a PostgreSQL table and inserts or updates records using an upsert (`ON CONFLICT`) operation.
4. **Logging:** Prints and records the main ETL steps and errors.

> The World Bank API is public and does not require an API key. Some recent indicator values may be missing or revised; the pipeline skips records without a numeric value.

## Tech stack

- Python 3.10+
- Requests
- Pandas
- PostgreSQL
- SQLAlchemy
- psycopg2-binary
- python-dotenv

## Project structure

```text
python-api-postgresql-etl/
├── src/
│   └── pipeline.py
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

## 1. Set up PostgreSQL

Install PostgreSQL and make sure the database server is running.

Create a database, for example:

```sql
CREATE DATABASE world_bank_data;
```

You can run this in pgAdmin's Query Tool or with `psql`.

## 2. Set up the Python environment

```bash
python -m venv .venv
```

Activate it:

**Windows PowerShell**
```powershell
.venv\Scripts\Activate.ps1
```

**macOS / Linux**
```bash
source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## 3. Configure the database connection

Copy `.env.example` to a new file named `.env` and update the values for your local PostgreSQL setup.

Example:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=world_bank_data
DB_USER=postgres
DB_PASSWORD=your_local_password
```

Do not upload `.env` or publish your database password.

## 4. Run the pipeline

From the project root:

```bash
python src/pipeline.py
```

The script fetches GDP and population data for India, transforms it, creates the `india_economic_indicators` table if needed, and upserts the records.

## 5. Check the loaded data

Run this query in pgAdmin or `psql`:

```sql
SELECT country_name, indicator_name, year, value
FROM india_economic_indicators
ORDER BY indicator_code, year DESC
LIMIT 20;
```

## Data source

World Bank Indicators API:
- GDP (current US$): `NY.GDP.MKTP.CD`
- Population, total: `SP.POP.TOTL`

API documentation: https://datahelpdesk.worldbank.org/knowledgebase/articles/889392-about-the-indicators-api-documentation

## Possible improvements

- Add more countries and indicators through command-line arguments.
- Schedule the pipeline with cron or Windows Task Scheduler.
- Add automated tests with `pytest`.
- Add Docker Compose for PostgreSQL and the Python application.
- Add data-quality checks and a summary report.

## Important

This is a learning project. Run it locally, inspect the code, and make at least one change of your own before presenting it as a personal portfolio project. Be prepared to explain the API request, Pandas transformation, PostgreSQL connection, and upsert logic in an interview.
