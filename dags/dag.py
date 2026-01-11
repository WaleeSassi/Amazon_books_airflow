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
from bs4 import BeautifulStoneSoupful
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
def get_amazon_books(num_books,ti):
    base_url = 'https://www.amazon.com/s?k=data+engineering+books'

    books=[]
    seen_titles=set()
    page=1
    