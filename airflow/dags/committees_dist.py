import datetime
from functools import partial

from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models import DagRun
from airflow import settings
from sqlalchemy import desc, select
from sqlalchemy.orm import sessionmaker

from knesset_data_pipelines.committees.dist_site import main as render_committee_site
from knesset_data_pipelines.config import AIRFLOW_DEFAULT_EMAILS


dag_kwargs = dict(
    default_args={
        'owner': 'airflow',
    },
    schedule_interval='10 0 * * *',
    start_date=days_ago(1),
    catchup=False,
)

# These DAGs write the Postgres tables this render reads.
# sync-dist still publishes the legacy HTML; this DAG runs after it and
# replaces the committee and meeting pages with pages built from Postgres.
UPSTREAM_DAG_IDS = [
    'committees.kns_committee',
    'committees.kns_committeesession_dataservice',
    'committees.kns_cmtsessionitem',
    'members.kns_person',
    'members.kns_position',
    'members.kns_persontoposition',
    'members.kns_mksitecode',
    'bills.kns_bill',
    'committees.parsed_document_committee_sessions',
    'committees.dist.sync-dist',
]


def get_execution_dates(execution_date, external_dag_id, **kwargs):
    Session = sessionmaker()
    session = Session(bind=settings.engine)
    delta = datetime.timedelta(hours=6)
    earliest_time = execution_date - delta
    try:
        latest_run = session.scalars(
            select(DagRun).where(
                DagRun.dag_id == external_dag_id,
                DagRun.execution_date >= earliest_time,
                DagRun.state == 'success'
            ).order_by(desc(DagRun.execution_date))
        ).first()
        if latest_run:
            return [latest_run.execution_date]
        return []
    finally:
        session.close()


with DAG('committees.dist.render_site', **dag_kwargs) as dag:
    render_task = PythonOperator(
        python_callable=render_committee_site,
        task_id='render_site',
        email=AIRFLOW_DEFAULT_EMAILS,
    )
    for upstream_dag_id in UPSTREAM_DAG_IDS:
        ExternalTaskSensor(
            task_id='wait_{}'.format(upstream_dag_id),
            external_dag_id=upstream_dag_id,
            execution_date_fn=partial(get_execution_dates, external_dag_id=upstream_dag_id),
            mode='reschedule',
            dag=dag,
            email=AIRFLOW_DEFAULT_EMAILS,
        ) >> render_task
