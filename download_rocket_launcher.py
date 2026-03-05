import json
import pathlib
from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


dag = DAG(
    dag_id='download_rocket_launch',
    start_date=datetime.now() - timedelta(days=14),
    schedule="0 6 * * 1,3,5",
    catchup=False,
)

# ---------------------------
# Task 1: Download JSON
# ---------------------------
download_launches = BashOperator(
    task_id='download_launches',
    bash_command=(
        "mkdir -p /opt/airflow/output && "
        "curl -o /opt/airflow/output/launches.json "
        "-L 'https://ll.thespacedevs.com/2.0.0/launch/upcoming'"
    ),
    dag=dag,
)


# ---------------------------
# Task 2: Download Images
# ---------------------------
def _get_pictures():
    image_folder = "/opt/airflow/output/images"
    pathlib.Path(image_folder).mkdir(parents=True, exist_ok=True)

    with open('/opt/airflow/output/launches.json') as f:
        launches = json.load(f)

    image_urls = [
        launch["image"]
        for launch in launches['results']
        if launch.get("image")
    ]

    for image_url in image_urls:
        try:
            response = requests.get(image_url)
            response.raise_for_status()

            image_filename = image_url.split('/')[-1]
            target_file = f"{image_folder}/{image_filename}"

            with open(target_file, 'wb') as img_file:
                img_file.write(response.content)

            print(f"Downloaded image to {target_file}")

        except requests.exceptions.RequestException:
            print(f"Could not download {image_url}")


get_pictures_task = PythonOperator(
    task_id="get_pictures",
    python_callable=_get_pictures,
    dag=dag,
)


# ---------------------------
# Task 3: Notify
# ---------------------------
notify = BashOperator(
    task_id='notify',
    bash_command="echo 'There are now $(ls /opt/airflow/output/images/ | wc -l) images'",
    dag=dag,
)


download_launches >> get_pictures_task >> notify

