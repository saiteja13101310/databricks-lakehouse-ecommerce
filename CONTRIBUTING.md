# Contributing to E-Commerce Databricks Lakehouse

Thank you for your interest in contributing! This guide covers how to add
notebooks, dbt models, tests, and utilities to this project.

## Getting Started

```bash
git clone https://github.com/saiteja13101310/databricks-lakehouse-ecommerce.git
cd databricks-lakehouse-ecommerce
pip install -r requirements.txt
python scripts/data_generator.py
pytest tests/ -v
```

## Branch Naming Convention

| Type     | Pattern                  | Example                       |
|----------|--------------------------|-------------------------------|
| Feature  | `feat/<description>`     | `feat/add-returns-pipeline`   |
| Fix      | `fix/<description>`      | `fix/silver-null-handling`    |
| Docs     | `docs/<description>`     | `docs/update-architecture`    |
| Test     | `test/<description>`     | `test/gold-aggregation-tests` |
| Refactor | `refactor/<description>` | `refactor/bronze-ingestion`   |

## Commit Message Format

Follow Conventional Commits:

```
<type>(<scope>): <short description>

<body — optional>
```

Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `chore`

## Adding a New Notebook

1. Place it in the correct layer folder: `notebooks/bronze/`, `silver/`, or `gold/`
2. Use the notebook header template (see existing notebooks)
3. Add Bronze metadata columns if ingesting raw data
4. Add DLT Expectations if adding to the streaming pipeline
5. Write at least one unit test in `tests/`

## Adding a dbt Model

1. Staging models go in `dbt/models/staging/` — materialized as `view`
2. Intermediate models go in `dbt/models/intermediate/` — materialized as `table`
3. Mart models go in `dbt/models/marts/` — materialized as `table` with Z-ORDER post-hook
4. Add schema YAML with column descriptions and tests
5. Run `dbt compile` to validate SQL before opening a PR

## Code Standards

- **Python**: Black formatting, max line length 120, flake8 clean
- **SQL**: sqlfluff with `spark` dialect, lowercase keywords
- **Notebooks**: All notebooks must have `%md` header cells with description
- **Tests**: All new functions need at least 2 unit tests (happy path + edge case)

## Pull Request Checklist

- [ ] `pytest tests/ -v` passes locally
- [ ] `dbt compile` succeeds
- [ ] New notebook has header markdown cell
- [ ] New dbt model has schema YAML with tests
- [ ] No hardcoded secrets or credentials

## Author

**Sai Teja** — vsteja.de@gmail.com
