# Analytics Engineering

*Real-world data modeling for analytics & ML.*

Messy data in.  
Reliable models out.

---

## What this repo is about

- Transforming raw operational data into usable models
- Enforcing business logic at the data layer
- Enabling analytics, monitoring, and ML in production

No toy datasets.  
No Kaggle assumptions.

---

## Use case

**Document Fraud Detection at Subscription**

- identity document reuse
- inconsistent user data
- abnormal signup patterns

Early detection reduces downstream risk.

---

## Outcome

- analytics-ready tables
- ML-ready datasets
- foundations for rule-based and supervised fraud detection

---

## Stack

- SQL
- Postgres
- dbt
- analytics engineering practices

---

## Run it locally

Needs Docker and Python 3.13. The database starts with synthetic data.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
cd document_fraud
dbt deps
dbt build
```

`docker compose down -v` resets the database.

---

Built quietly.  
Designed for production.
