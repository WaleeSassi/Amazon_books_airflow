# dag : directed acyclic graph
#tasks : 1) fetch amazon data(extract) 2) clean data(transform)
#3) create ad store data in table on postgres(load)
#Operators : Python Operator , postgresOperator 
#Hooks - allows connection to postgres
#dependencies
from airflow import DAG
from datetime import datetime,timedelta
import requests
import pandas as pd
from bs4 import BeautifulSoup
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options
from webdriver_manager.chrome import ChromeDriverManager
import time
import random

def get_amazon_books(num_books, max_pages=20,ti):
    """
    Scrape Amazon for data engineering books using Selenium.
    """
    base_url = "https://www.amazon.com/s?k=data+engineering+books"
    books = []
    seen_titles = set()
    
    # Setup headless Chrome
    options = Options()
    options.add_argument("--headless")  # Run browser in background
    options.add_argument("--disable-gpu")
    options.add_argument("--no-sandbox")
    options.add_argument("start-maximized")
    options.add_argument("window-size=1920,1080")
    driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=options)

    page = 1
    while len(books) < num_books and page <= max_pages:
        url = f"{base_url}&page={page}"
        print(f"Fetching page {page} ...")
        driver.get(url)
        time.sleep(random.uniform(2, 4))  # wait for page to load

        results = driver.find_elements(By.XPATH, "//span[@data-component-type='s-search-results']")
        if not results:
            print("No results found, stopping.")
            break

        for book in results:
            try:
                title = book.find_element(By.XPATH, ".//div/a/h2").text.strip()
            except:
                title = None
            try:
                price = book.find_element(By.XPATH, ".//span[@class='a-price-whole']").text.strip()
            except:
                price = None
            try:
                rating = book.find_element(By.XPATH, ".//div[@class='a-section a-spacing-none a-spacing-top-micro']/div[@class='a-row a-size-small']/span[@class='a-size-small a-color-base']").text.strip()
            except:
                rating = None

            if not title or title in seen_titles:
                continue

            seen_titles.add(title)
            books.append({
                "Title": title,
                "Price": price,
                "Rating": rating
            })

            if len(books) >= num_books:
                break

        page += 1

    driver.quit()
    df = pd.DataFrame(books)
    ti.xcom_push(key="book_data",value=df.to_dict('records'))


#create and store data in table on postgres
def insert_book_data_into_postgres(ti):
    book_data = ti.xcom_pull(key="book_data",task_ids="fetch book_data")
    if not book_data:
        raise ValueError("No book data found")
    postgres_hook =PostgresHook(postgres_conn_id="books_connection")
    insert_query = """
    INSERT INTO books (title,authors,price,rating)
    Values (%S,%S,%S,%S)
    """
    for book in book_data:
        postgres_hook.run(insert_query,parameter=(book['Title'],book['Author'],book['Price'],book['Rating']))





default_args ={
'owner':'airflow',
'depends_on_past':False,
'start_date':datetime(2026,1,11),
'retries':1,
'retry_delay':timedelta(minutes=5)
}

dag= DAG(
    'fetch_and_store_amazon_books',
    default_args=default_args,
    description ="a dag to fetch amazon books",
    schedule_interval=timedelta(days=1)
)
fetch_book_data_task = PythonOperator(
    task_id="fetch_book_data",
    python_callable=get_amazon_books,
    op_args=[50],
    dag=dag
)
create_table_task = PostgresOperator(
    task_id="create_table",
    postgres_conn_id="books_connection",
    sql="""
    CREATE TABLE IF NOT EXIST books(
    id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    authors TEXT,
    price TEXT,
    rating TEXT
    )

    """,
    dag=dag
)
insert_book_data_task = PythonOperator(
    task_id="insert_book_data",
    python_callable=insert_book_data_into_postgres,
    dag=dag
)
#dependencies
fetch_book_data_task >> create_table_task >> insert_book_data_task