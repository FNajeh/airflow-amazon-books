from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta
import requests
from bs4 import BeautifulSoup
import psycopg2

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 8),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

amazon_dag = DAG(
    'fetch_and_store_amazon_books',
    default_args=default_args,
    description='A simple DAG to fetch book data from amazon and store it in postgres',
    schedule='@daily',
)

def get_amazon_data_books(num_books, ti):
    url = f"https://openlibrary.org/search.json?q=data+engineering&limit={num_books}"
    response = requests.get(url)
    data = response.json()
    
    books = []
    for book in data.get('docs', []):
        books.append({
            "title": book.get('title', 'N/A'),
            "authors": ', '.join(book.get('author_name', ['N/A'])),
            "price": 'N/A',
            "rating": str(book.get('ratings_average', 'N/A'))
        })
    
    print(f"Livres extraits: {len(books)}")
    ti.xcom_push(key='books', value=books)

def insert_book_data_into_postgres(ti):
    books = ti.xcom_pull(key='books', task_ids='fetch_book_data')
    conn = psycopg2.connect(
        host="postgres",
        database="books",
        user="airflow",
        password="airflow"
    )
    cur = conn.cursor()
    for book in books:
        cur.execute(
            "INSERT INTO books (title, authors, price, rating) VALUES (%s, %s, %s, %s)",
            (book['title'], book['authors'], book['price'], book['rating'])
        )
    conn.commit()
    cur.close()
    conn.close()

fetch_books_data_task = PythonOperator(
    task_id='fetch_book_data',
    python_callable=get_amazon_data_books,
    op_args=[50],
    dag=amazon_dag,
)

create_table_task = SQLExecuteQueryOperator(
    task_id='create_table',
    conn_id='books_connections',
    sql="""
    CREATE TABLE IF NOT EXISTS books(
        id SERIAL PRIMARY KEY,
        title TEXT NOT NULL,
        authors TEXT,
        price TEXT,
        rating TEXT
    );
    """,
    dag=amazon_dag,
)

insert_book_data_task = PythonOperator(
    task_id='insert_book_data',
    python_callable=insert_book_data_into_postgres,
    dag=amazon_dag,
)

fetch_books_data_task >> create_table_task >> insert_book_data_task