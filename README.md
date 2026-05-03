# Instacart Demand Forecasting Pipeline

A production-grade real-time data pipeline that processes Instacart order data through Kafka, stores it in PostgreSQL, and generates demand forecasts using Apache Airflow.

## 🏗️ Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  CSV Data   │───▶│   Kafka     │───▶│  Consumer   │───▶│ PostgreSQL  │───▶│   Airflow   │
│  (Producer) │    │  (Streaming)│    │  (Ingestion)│    │  (Storage)  │    │ (Forecast)  │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
```

## 🚀 Features

- **Real-time Data Streaming**: Kafka-based event streaming with 8,500+ order events
- **Automated ETL Pipeline**: Airflow DAGs for data aggregation and forecasting
- **Demand Forecasting**: Moving average-based prediction for next-day demand
- **Scalable Architecture**: Containerized with Docker for easy deployment
- **Data Quality**: Idempotent operations with upsert patterns
- **Monitoring Dashboard**: Real-time visualization of pipeline metrics

## 📊 Key Metrics

| Component | Metric | Value |
|-----------|--------|-------|
| **Data Volume** | Total Orders Processed | 8,538 |
| **Aggregation** | Daily Demand Records | 7,464 |
| **Forecasting** | Product Forecasts | 833 |
| **Pipeline** | DAG Success Rate | 100% |
| **Latency** | End-to-End Processing | < 10 seconds |

## 🛠️ Tech Stack

- **Data Streaming**: Apache Kafka 7.4.0
- **Orchestration**: Apache Airflow 2.9.3
- **Database**: PostgreSQL 15
- **Processing**: Python 3.11, Pandas 2.0+
- **Visualization**: Streamlit Dashboard
- **Containerization**: Docker & Docker Compose

## 📋 Prerequisites

- Docker & Docker Compose
- Python 3.11+ (for dashboard)
- 4GB RAM minimum
- 10GB disk space

## 🚀 Quick Start

### 1. Start the Pipeline

```bash
docker-compose up -d
```

### 2. Unpause the DAG (First Time Only)

```bash
docker exec instacartpipeline-airflow-scheduler-1 airflow dags unpause instacart_demand_forecast
```

### 3. Access Services

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow UI | http://localhost:8080 | admin/admin |
| Dashboard | http://localhost:8501 | - |
| PostgreSQL | localhost:5432 | postgres/postgres |

### 4. Launch Dashboard

```bash
pip install streamlit plotly
streamlit run dashboard.py
```

## 📁 Project Structure

```
instacart-pipeline/
├── docker-compose.yml          # Main orchestration file
├── Dockerfile                  # Airflow image
├── Dockerfile.producer         # Kafka producer image
├── Dockerfile.consumer         # Kafka consumer image
├── requirements.txt            # Airflow dependencies
├── requirements-producer.txt   # Producer dependencies
├── requirements-consumer.txt   # Consumer dependencies
├── requirements-dashboard.txt  # Dashboard dependencies
├── dags/
│   └── demand_forecast_dag.py  # Main forecasting DAG
├── scripts/
│   ├── kafka_producer.py       # Data streaming script
│   ├── kafka_consumer.py       # Data ingestion script
│   ├── insights_report.py      # Reporting utilities
│   └── dataset_trends_and_insights.py  # Dataset analysis & visualizations
├── pg-init/
│   └── init.sql                # Database schema
├── archive/                    # Source data (Instacart dataset)
├── insights_output/            # Generated charts & reports
├── dashboard.py                # Streamlit monitoring dashboard
└── README.md                   # This file
```

## 🔧 Configuration

### Environment Variables

Key configuration in `docker-compose.yml`:

```yaml
AIRFLOW__CORE__EXECUTOR: LocalExecutor
AIRFLOW__CORE__FERNET_KEY: <your-fernet-key>
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://postgres:postgres@postgres:5432/instacart
```

### Kafka Topics

- `instacart_orders`: Main order event stream

### Database Schema

- `raw_orders`: Individual order items (8,538 records)
- `daily_demand`: Aggregated daily demand by product (7,464 records)
- `demand_forecast`: Next-day demand predictions (833 records)

## 📈 Monitoring

### Airflow Dashboard
- DAG execution status
- Task logs and metrics
- Historical run data

### Custom Dashboard (`dashboard.py`)
- Real-time pipeline metrics
- Database statistics
- Forecast visualization
- Kafka consumer lag
- System health

## 📊 Dataset Trends & Insights

This project includes a standalone analysis script that reads the raw Instacart CSV dataset, generates 10 visualizations, and produces a markdown report with key takeaways.

### How to Run the Insights Report

```bash
# 1. Install dependencies (if not already installed)
pip install pandas matplotlib seaborn

# 2. Run the analysis script
python scripts/dataset_trends_and_insights.py
```

### What It Generates

| File | Description |
|------|-------------|
| `insights_output/01_orders_by_dow.png` | Order volume by day of week |
| `insights_output/02_orders_by_hour.png` | Order volume by hour of day |
| `insights_output/03_top_departments.png` | Top 15 departments by order volume |
| `insights_output/04_top_aisles.png` | Top 15 aisles by order volume |
| `insights_output/05_reorder_behavior.png` | Reorder vs first-time distribution |
| `insights_output/06_days_since_prior.png` | Days since prior order distribution |
| `insights_output/07_most_reordered_products.png` | Top 20 most reordered products |
| `insights_output/08_reorder_rate_by_dept.png` | Reorder rate by department |
| `insights_output/09_add_to_cart_dist.png` | Add-to-cart position distribution |
| `insights_output/10_orders_per_user.png` | Distribution of orders per user |
| `insights_output/dataset_insights_report.md` | Full markdown report with insights |

### 🔑 Sample Insights

- **Peak Shopping:** Saturday & Sunday see the highest order volumes.
- **Peak Hours:** 10 AM – 3 PM is the busiest window.
- **Top Departments:** Produce, Dairy & Eggs, and Beverages dominate orders.
- **Reorder Rate:** ~60% of items are reorders, indicating strong customer loyalty.
- **Shopping Cycles:** Prominent weekly (7-day) and monthly (30-day) cycles.

## 🔍 Troubleshooting

### Check Service Status
```bash
docker-compose ps
```

### View Logs
```bash
docker-compose logs -f <service-name>
```

### Restart Services
```bash
docker-compose restart <service-name>
```

### Database Connection Test
```bash
docker exec instacartpipeline-postgres-1 psql -U postgres -d instacart -c "SELECT COUNT(*) FROM raw_orders;"
```

## 🎯 Resume Highlights

### Skills Demonstrated
- **Data Engineering**: ETL pipeline design, data modeling, batch/stream processing
- **Cloud Technologies**: Containerization, microservices architecture
- **Programming**: Python, SQL, shell scripting
- **Tools**: Kafka, Airflow, PostgreSQL, Docker, Pandas
- **Best Practices**: Idempotency, error handling, monitoring, documentation

### Quantifiable Achievements
- Built end-to-end data pipeline processing 8,500+ orders
- Implemented real-time streaming with Kafka and automated forecasting
- Achieved 100% DAG success rate with robust error handling
- Created monitoring dashboard for operational visibility

## 📄 License

MIT License - See LICENSE file for details.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Submit a pull request

---

**Built with ❤️ using Apache Airflow, Kafka, and PostgreSQL**

## 🌐 GitHub Repository

[https://github.com/shreyamn/instacart-pipeline.git](https://github.com/shreyamn/instacart-pipeline.git)
