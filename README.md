# SQL Portfolio: Data Cleaning and Exploratory Analysis

Two MySQL projects using the [2022 tech layoffs dataset](https://www.kaggle.com/datasets/swaptr/layoffs-2022) from Kaggle: first cleaning the raw data, then exploring it for trends.

## 1. Data cleaning

File: `Portfolio_Project_1_Data_Cleaning.sql`

- Created a staging table so the raw data stays untouched
- Found and removed duplicate rows using `ROW_NUMBER()` inside a CTE
- Standardised text: trimmed company names, merged industry labels (for example all "Crypto" variants) and removed trailing full stops from country names
- Converted the date column from text to a proper `DATE` type
- Filled missing industry values by matching other rows from the same company with a self-join
- Removed rows with no layoff figures and dropped the helper column

## 2. Exploratory data analysis

File: `Exploratory Data Analysis.sql`

- Total layoffs by company, industry, country, funding stage and year
- Companies that laid off 100% of their staff
- Monthly layoffs with a rolling total, using a CTE and a window function
- Top 5 companies by layoffs for each year, using `DENSE_RANK()`

## Skills used

MySQL: CTEs, window functions (`ROW_NUMBER`, `DENSE_RANK`, running totals), self-joins, string and date functions, `GROUP BY` aggregation
