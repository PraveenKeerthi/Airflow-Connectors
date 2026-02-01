from datetime import timedelta
from airflow.decorators import dag, task
from datetime import datetime,timedelta
import pandas as pd
from psycopg2 import connect
import os

@dag(
    dag_id="ingest-data-to-snowflake",
    start_date=datetime(2026, 2, 1),
    schedule=timedelta(minutes=1),
    catchup=False,
)
def ingest_data():

    def get_data():
        dag_dir = os.path.dirname(os.path.abspath(__file__))
        file_path = os.path.join(dag_dir, "retail_sales_dataset.csv")
        df = pd.read_csv(file_path)
        df.drop('Customer ID',axis= 1,inplace=True)
        df['Date'] = pd.to_datetime(df['Date'])
        return df
    
    def postgres_connection():
        try:
            # To use docker's service and its port
            print("Postgres connection successful")
            conn = connect(
                host="db",
                port="5432",
                user="postgres",
                password="postgres",
                dbname="db"
            )
            print("Postgres connection successful",conn)
            return conn
        except Exception as e:
            print(f"Error while connecting to Postgres: {e}")
            return None
    
    def create_table(conn):
        try:
            cursor = conn.cursor()
            # Few comments for understanding postgres sql
            # serial -> similar to identity column in sql server
            cursor.execute("""
                DROP TABLE IF EXISTS dev.sales;
                CREATE SCHEMA IF NOT EXISTS dev;
                CREATE TABLE IF NOT EXISTS dev.sales(
                    transaction_id INT PRIMARY KEY,
                    date DATE,
                    gender TEXT,
                    age INT,
                    product_category TEXT,
                    quantity INT,
                    price_per_unit INT,
                    total_amount INT
                );
            """)
            conn.commit()
            print("sales table created successfully")
        except Exception as e:
            print(f"Error while creating table: {e}")

    def ingest_data_postgres(conn,data):
        try:
            cursor = conn.cursor()
            rows = list(data.itertuples(index=False, name=None))
            cursor.executemany("""
                INSERT INTO dev.sales(
                transaction_id,
                date, 
                gender, 
                age, 
                product_category, 
                quantity, 
                price_per_unit, 
                total_amount
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING;
                """, 
                rows
            )
            conn.commit()
            print("Data ingested successfully")
        except Exception as e:
            print(f"Error while ingesting data to postgres: {e}")
            conn.rollback()


    @task()
    def load_data():
        try:
            data = get_data()
            conn = postgres_connection()
            if conn is not None:
                create_table(conn)
                ingest_data_postgres(conn,data)
        except Exception as e:
            print(f"Error while loading data: {e}")
        finally:
            if conn is not None:
                conn.close()
    
    load_data()

ingest_data()

    