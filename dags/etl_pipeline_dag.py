# Import libraries
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
import datetime as dt


# DAG description
default_args = {
    'owner': 'ecommerce',
    'start_date': dt.datetime(2024, 11, 1),
    'retries': 1
}

# DAG
with DAG('ecommerce_etl',
         default_args=default_args,
         schedule_interval='10-30/10 9 * * 6',
         catchup=False,
         ) as dag:

    extract = BashOperator(task_id='extract', bash_command='sudo -u airflow python /opt/airflow/scripts/milestone3/extract.py')
    transform = BashOperator(task_id='transform', bash_command='sudo -u airflow python /opt/airflow/scripts/milestone3/transform.py')
    load = BashOperator(task_id='load', bash_command='sudo -u airflow python /opt/airflow/scripts/milestone3/load.py')
    

# DAG pipeline definition
extract >> transform >> load