from airflow import DAG
from airflow.providers.https.hooks.http import HttpHook
from airflow.providers.postgres.hook.postgres import PostgresHook
from airflow.decorators import task
from airflow.utils.dates import days_ago
import json
import requests

LATITUDE = '51.5671'
LONGITUDE = '-0.1278'
POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner':'airflow',
    'start_date':days_ago(1)
}

#DAG
with DAG(dag_id = 'weather_etl_pipline',
         default_args = default_args,
         schedule_interval = '@daily',
         catchup = False) as dag:
    @task()
    def extract_weather_data():
        """Extracting weather data from the api using airflow connection"""
        # using http hook to get the weather data
        http_hook = HttpHook(http_conn_id = API_CONN_ID,
                             method = 'GET')
        # building the api endpoints
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

        #make the request
        response = http_hook.run(endpoint)
        if response.status_code == 200:
            return response.json()
        else:
            raise Exception (f"failed to fetch weather data : {response.status_code}")
        
    @task()
    def transform_weather_data(weather_data):
        """ transforming the extracted data"""
        current_weather = weather_data['current_weather']
        transformed_data = {
            'latitude':LATITUDE,
            'longitude':LONGITUDE,
            'temperature':current_weather['temperature'],
            'windspeed':current_weather['windspeed'],
            'winddirection':current_weather['winddirection'],
            'weathercode':current_weather['weathercode']
        }
        return transformed_data
    
    @task()
    def load_weather_data(transformed_data):
        """ Load data into PostgreSQL"""
        pg_hook = PostgresHook(postgres_conn_id = POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        # create table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS weather_data(
                       latitude FLOAT,
                       longitude FLOAT,
                       temperature FLOAT,
                       windspeed FLOAT,
                       winddirection FLOAT,
                       weathercode INT,
                       timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
                       ''')
        #insert transformed data into the table
        cursor.execute(""" INSERT INTO weather_data(latitude,longitude,temperature,windspeed,winddirection,weathercode) 
                       VALUES (%s,%s,%s,%s,%s,%s)
                       """,( transformed_data['latitude'],
                             transformed_data['longitude'],
                             transformed_data['temperature'],
                             transformed_data['windspeed'],
                             transformed_data['winddirection'],
                             transformed_data['weathercode']
                           
                       ))
        conn.commit()
        cursor.close()
    # DAG workflow - ETL pipeline
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)
