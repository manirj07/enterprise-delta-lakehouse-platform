from fastapi import FastAPI
from sqlalchemy import create_engine
import pandas as pd

app = FastAPI()

# PostgreSQL connection
engine = create_engine(
    "postgresql://admin:admin123@localhost:5432/lakehouse"
)

@app.get("/")
def home():
    return {
        "message": "Investment Analytics API Running"
    }

@app.get("/portfolio-valuation")
def portfolio_valuation():

    query = """
    SELECT *
    FROM customer_revenue
    """

    df = pd.read_sql(query, engine)

    return df.to_dict(orient="records")