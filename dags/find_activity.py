from airflow.decorators import dag,task
from pendulum import datetime
import requests

@dag(
    start_date=datetime(2026,5,8),
    schedule="@daily",
    tags= ["activity"],
    catchup=False,
)
def find_activity():
    pass
find_activity()