from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from lib.utils import Utils 

uts = Utils()

with DAG(
    dag_id='life_cycle',
) as dag:
    t1 = PythonOperator(
        task_id='extract_data',
        python_callable=uts.extract_data
    )

    t2 = PythonOperator(
        task_id='transform',
        python_callable=uts.transform
    )

    t3 = PythonOperator(
        task_id='model_creation',
        python_callable=uts.model_creation
    )

    t4 = PythonOperator(
        task_id='release_endpoint'
    )