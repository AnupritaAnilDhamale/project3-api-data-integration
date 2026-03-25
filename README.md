# 🔌 REST API Data Integration Pipeline

> **Built by:** Anuprita Dhamale | [LinkedIn](https://linkedin.com/in/dhamaleanuprita) | [Portfolio](https://dhamaleanuprita.github.io)

A production-style pipeline that ingests data from **3 live REST APIs**, validates JSON schema, transforms payloads, and loads into PostgreSQL — with a FastAPI wrapper exposing the clean data downstream. Documented with OpenAPI/Swagger spec.

---

## 🏗️ Architecture

```
OpenWeather API ──┐
                   ├──► APIClient (retry + rate limit) ──► Schema Validation
Alpha Vantage  ──┤                                      ──► Transform
REST Countries ──┘                                      ──► PostgreSQL Warehouse
                                                              │
                                                              ▼
                                                        FastAPI /data endpoints
                                                        (OpenAPI/Swagger docs)
```

---

## 🛠️ Tech Stack

| Layer | Tools |
|-------|-------|
| API Calls | Python `requests`, retry + backoff logic |
| Data Layer | Pandas |
| Schema Docs | FastAPI + OpenAPI/Swagger (auto-generated) |
| Storage | PostgreSQL via SQLAlchemy |
| Serialization | JSON, Pydantic models |

---

## 📁 Folder Structure

```
api-data-integration/
├── pipeline.py          # Main ingestion pipeline (3 APIs)
├── api.py               # FastAPI app — GET endpoints with Swagger docs
├── models.py            # Pydantic data models (OpenAPI schema)
├── tests/
│   └── test_pipeline.py
├── sql/
│   └── create_tables.sql
├── docs/
│   └── openapi.yaml     # Exported OpenAPI spec
├── requirements.txt
├── .env.example
└── README.md
```

---

## 🚀 Quick Start

```bash
git clone https://github.com/dhamaleanuprita/api-data-integration.git
cd api-data-integration
pip install -r requirements.txt
cp .env.example .env
# Add your API keys (REST Countries works without a key)

# Run the full pipeline
python pipeline.py

# Start the FastAPI server
uvicorn api:app --reload
# Swagger UI: http://localhost:8000/docs
```

---

## 📊 What It Demonstrates

- **Retry logic + rate limiting** — handles 429s and timeouts gracefully
- **Schema validation** — catches missing columns and high null rates before load
- **OpenAPI spec** — FastAPI auto-generates Swagger docs
- **Pydantic models** — type-safe JSON deserialization
- **PostgreSQL loader** — production-style `to_sql` with replace strategy
- **Multi-source join** — countries dim enriches weather + stock data downstream

---

## 📄 License

MIT
