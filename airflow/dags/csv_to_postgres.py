from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import logging


default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'email_on_failure': False,
    'email_on_retry': False,
}


def extract_data(**kwargs):
    """Extract data from CSV file"""
    try:
        logging.info("Starting data extraction")
        df = pd.read_csv('/opt/airflow/dags/uber_data.csv')
        logging.info(f"Extracted {len(df)} rows")
        
        # Save to XCom
        kwargs['ti'].xcom_push(key='raw_data_shape', value=df.shape)
        df.to_csv('/opt/airflow/dags/extracted_data.csv', index=False)
        return "Data extracted successfully"
    except Exception as e:
        logging.error(f"Error in extraction: {str(e)}")
        raise


def transform_data(**kwargs):
    """Transform data into star schema"""
    try:
        logging.info("Starting data transformation")
        df = pd.read_csv('/opt/airflow/dags/extracted_data.csv')
        
        # Convert datetime columns
        df['tpep_pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
        df['tpep_dropoff_datetime'] = pd.to_datetime(df['tpep_dropoff_datetime'])
        
        # Create datetime dimension
        datetime_df = df[['tpep_pickup_datetime', 'tpep_dropoff_datetime']].drop_duplicates().reset_index(drop=True)
        datetime_df['pick_hour'] = datetime_df['tpep_pickup_datetime'].dt.hour
        datetime_df['pick_day'] = datetime_df['tpep_pickup_datetime'].dt.day
        datetime_df['pick_month'] = datetime_df['tpep_pickup_datetime'].dt.month
        datetime_df['pick_year'] = datetime_df['tpep_pickup_datetime'].dt.year
        datetime_df['pick_weekday'] = datetime_df['tpep_pickup_datetime'].dt.weekday
        datetime_df['drop_hour'] = datetime_df['tpep_dropoff_datetime'].dt.hour
        datetime_df['drop_day'] = datetime_df['tpep_dropoff_datetime'].dt.day
        datetime_df['drop_month'] = datetime_df['tpep_dropoff_datetime'].dt.month
        datetime_df['drop_year'] = datetime_df['tpep_dropoff_datetime'].dt.year
        datetime_df['drop_weekday'] = datetime_df['tpep_dropoff_datetime'].dt.weekday
        datetime_df['datetime_id'] = datetime_df.index
        
        # Create passenger count dimension
        passenger_count_df = df[['passenger_count']].drop_duplicates().reset_index(drop=True)
        passenger_count_df['passenger_count_id'] = passenger_count_df.index
        
        # Create trip distance dimension
        trip_distance_df = df[['trip_distance']].drop_duplicates().reset_index(drop=True)
        trip_distance_df['trip_distance_id'] = trip_distance_df.index
        
        # Create rate code dimension
        rate_code_type = {
            1: "Standard rate",
            2: "JFK",
            3: "Newark",
            4: "Nassau or Westchester",
            5: "Negotiated fare",
            6: "Group ride"
        }
        rate_code_df = df[['RatecodeID']].drop_duplicates().reset_index(drop=True)
        rate_code_df['rate_code_id'] = rate_code_df.index
        rate_code_df['rate_code_name'] = rate_code_df['RatecodeID'].map(rate_code_type)
        
        # Create payment type dimension
        payment_type_name = {
            1: "Credit card",
            2: "Cash",
            3: "No charge",
            4: "Dispute",
            5: "Unknown",
            6: "Voided trip"
        }
        payment_type_df = df[['payment_type']].drop_duplicates().reset_index(drop=True)
        payment_type_df['payment_type_id'] = payment_type_df.index
        payment_type_df['payment_type_name'] = payment_type_df['payment_type'].map(payment_type_name)
        
        # Create pickup location dimension
        pickup_location_df = df[['pickup_longitude', 'pickup_latitude']].drop_duplicates().reset_index(drop=True)
        pickup_location_df['pickup_location_id'] = pickup_location_df.index
        
        # Create dropoff location dimension
        dropoff_location_df = df[['dropoff_longitude', 'dropoff_latitude']].drop_duplicates().reset_index(drop=True)
        dropoff_location_df['dropoff_location_id'] = dropoff_location_df.index
        
        # Create fact table
        fact_table = df.merge(passenger_count_df, on='passenger_count') \
                       .merge(trip_distance_df, on='trip_distance') \
                       .merge(rate_code_df, on='RatecodeID') \
                       .merge(pickup_location_df, on=['pickup_longitude', 'pickup_latitude']) \
                       .merge(dropoff_location_df, on=['dropoff_longitude', 'dropoff_latitude']) \
                       .merge(datetime_df, on=['tpep_pickup_datetime', 'tpep_dropoff_datetime']) \
                       .merge(payment_type_df, on='payment_type')[
            ['VendorID', 'datetime_id', 'passenger_count_id', 'trip_distance_id', 'rate_code_id',
             'store_and_fwd_flag', 'pickup_location_id', 'dropoff_location_id', 'payment_type_id',
             'fare_amount', 'extra', 'mta_tax', 'tip_amount', 'tolls_amount',
             'improvement_surcharge', 'total_amount']
        ]
        
        # Save transformed data
        datetime_df.to_csv('/opt/airflow/dags/datetime_dim.csv', index=False)
        passenger_count_df.to_csv('/opt/airflow/dags/passenger_count_dim.csv', index=False)
        trip_distance_df.to_csv('/opt/airflow/dags/trip_distance_dim.csv', index=False)
        rate_code_df.to_csv('/opt/airflow/dags/rate_code_dim.csv', index=False)
        payment_type_df.to_csv('/opt/airflow/dags/payment_type_dim.csv', index=False)
        pickup_location_df.to_csv('/opt/airflow/dags/pickup_location_dim.csv', index=False)
        dropoff_location_df.to_csv('/opt/airflow/dags/dropoff_location_dim.csv', index=False)
        fact_table.to_csv('/opt/airflow/dags/fact_table.csv', index=False)
        
        logging.info("Data transformation completed")
        return "Transformation successful"
    except Exception as e:
        logging.error(f"Error in transformation: {str(e)}")
        raise


def load_to_postgres(**kwargs):
    """Load transformed data to PostgreSQL"""
    try:
        logging.info("Starting data load to PostgreSQL")
        
        pg_hook = PostgresHook(postgres_conn_id='uber_connection')
        engine = pg_hook.get_sqlalchemy_engine()
        
        # Load dimension tables
        datetime_df = pd.read_csv('/opt/airflow/dags/datetime_dim.csv')
        datetime_df.to_sql('datetime_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        passenger_count_df = pd.read_csv('/opt/airflow/dags/passenger_count_dim.csv')
        passenger_count_df.to_sql('passenger_count_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        trip_distance_df = pd.read_csv('/opt/airflow/dags/trip_distance_dim.csv')
        trip_distance_df.to_sql('trip_distance_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        rate_code_df = pd.read_csv('/opt/airflow/dags/rate_code_dim.csv')
        rate_code_df.to_sql('rate_code_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        payment_type_df = pd.read_csv('/opt/airflow/dags/payment_type_dim.csv')
        payment_type_df.to_sql('payment_type_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        pickup_location_df = pd.read_csv('/opt/airflow/dags/pickup_location_dim.csv')
        pickup_location_df.to_sql('pickup_location_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        dropoff_location_df = pd.read_csv('/opt/airflow/dags/dropoff_location_dim.csv')
        dropoff_location_df.to_sql('dropoff_location_dim', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        # Load fact table
        fact_table = pd.read_csv('/opt/airflow/dags/fact_table.csv')
        fact_table.to_sql('fact_table', engine, schema='uber_analytics', if_exists='replace', index=False)
        
        logging.info(f"Loaded {len(fact_table)} rows to fact_table")
        return "Data loaded to PostgreSQL successfully"
    except Exception as e:
        logging.error(f"Error in loading to PostgreSQL: {str(e)}")
        raise


with DAG(
    dag_id='uber_etl_postgres_pipeline1',
    default_args=default_args,
    description='ETL pipeline for Uber data with PostgreSQL',
    start_date=datetime(2025, 10, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['uber', 'etl', 'postgres'],
) as dag:
    
    # Create schema task
    create_schema = PostgresOperator(
        task_id='create_uber_schema',
        postgres_conn_id='uber_connection',
        sql="""
            CREATE SCHEMA IF NOT EXISTS uber_analytics;
        """
    )
    
    # Extract task
    extract_task = PythonOperator(
        task_id='extract_uber_data',
        python_callable=extract_data,
    )
    
    # Transform task
    transform_task = PythonOperator(
        task_id='transform_to_star_schema',
        python_callable=transform_data,
    )
    
    # Load task
    load_task = PythonOperator(
        task_id='load_to_postgres',
        python_callable=load_to_postgres,
    )
    
    # Validate task
    validate_load = PostgresOperator(
        task_id='validate_data_load',
        postgres_conn_id='uber_connection',
        sql="""
            SET search_path TO uber_analytics;
            SELECT 
                'fact_table' as table_name, COUNT(*) as row_count 
            FROM fact_table
            UNION ALL
            SELECT 'datetime_dim', COUNT(*) FROM datetime_dim
            UNION ALL
            SELECT 'passenger_count_dim', COUNT(*) FROM passenger_count_dim;
        """
    )
    
    # Task dependencies
    create_schema >> extract_task >> transform_task >> load_task >> validate_load
