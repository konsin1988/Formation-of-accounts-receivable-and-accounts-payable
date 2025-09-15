from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sdk import Variable
from airflow.providers.ssh.hooks.ssh import SSHHook
from datetime import datetime, timedelta
import logging

import pandas as pd
from sqlalchemy import create_engine, text
import os
from datetime import datetime
from dotenv import load_dotenv
import psycopg2

def get_file_from_astra():
    """Download TurnoverAndAccountsReceivablePayable.csv file via SSH"""
    try:
        ssh_hook = SSHHook(ssh_conn_id='Astra_ssh')
        ssh_client = ssh_hook.get_conn()
        sftp = ssh_client.open_sftp()

        sftp.get("/mnt/Exchange/atp/TurnoverAndAccountsReceivablePayable.csv", "/tmp/TurnoverAndAccountsReceivablePayable.csv")
        logging.info("File upload successfully")
        return "/tmp/TurnoverAndAccountsReceivablePayable.csv"
    except Exception as e:
        logging.error(f"Ошибка при загрузке файла: {str(e)}")
        raise
    finally:
        if 'sftp' in locals():
            sftp.close()
        if 'ssh_client' in locals():
            ssh_client.close()

def get_engine():
    user = Variable.get("SKID_DB_USER")
    password = Variable.get("SKID_DB_PASSWORD")
    host = Variable.get("SKID_DB_HOST")
    port = Variable.get("SKID_DB_PORT")
    db_name = Variable.get("SKID_DB_DB_NAME")
    engine = create_engine(
            f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}",
        connect_args={"options": f"-c search_path=fin"}, pool_pre_ping=True)
    logging.info("Engine create successfully")
    return engine

def get_csv():
    df = pd.read_csv('/tmp/TurnoverAndAccountsReceivablePayable.csv', sep=';')
    df_csv = (df
        .rename(columns = dict(zip(['Счет', 'Контрагент', 'Договор', 'Документ', 'Регистратор', 'ДатаВозникновения',
   'ДатаИзменения', 'СуммаОборотДт', 'СуммаОборотКт',
   'СуммаНачальныйОстатокДт', 'СуммаНачальныйОстатокКт',
   'ВидВзаиморасчетов', 'ВидДоговора', 'бип_ЦФО', 'Unnamed: 14'],
      ['acc', 'C_agent', 'contract', 'doc', 'reg', 'date_create',
       'date_upd', 'DT', 'KR', 'RemDT', 'RemKR',
       'frc-base', 'buy_supply', 'frc', 'Un'])))
        .assign(date_create = lambda x: pd.to_datetime(x['date_create'], dayfirst=True),
               date_upd = lambda x: pd.to_datetime(x['date_upd'], dayfirst=True),
                DT = lambda x: x['DT'].str.replace('\xa0', '').str.replace(',', '.').astype('float64'),
                KR = lambda x: x['KR'].str.replace('\xa0', '').str.replace(',', '.').astype('float64'),
                RemDT = lambda x: x['RemDT'].str.replace('\xa0', '').str.replace(',', '.').astype('float64'),
                RemKR = lambda x: x['RemKR'].str.replace('\xa0', '').str.replace(',', '.').astype('float64')
               )
        .dropna(subset=['doc'], axis=0, how='any')
    )
    logging.info("Csv file read successfully")
    return df_csv

def get_db_data():
    query = "select * from accrecpay"
    engine = get_engine()
    with engine.begin() as con:
        df_db = pd.read_sql_query(query, con)
    logging.info("DB data uploaded successfully")
    return df_db

# get reminders from dataset
def get_reg_data(df_csv):
    return df_csv.query("((DT != 0) or (KR != 0)) and (reg != '') and (doc != '')")

# If both DT and KR in row
def get_dt_kr(x, acc_type):
    if x[0] > 0 and x[1] > 0:
        if x[0] > x[1]:
            return x[0] - x[1] if acc_type == 'DT' else 0
        if x[0] < x[1]:
            return 0 if acc_type == 'DT' else x[1] - x[0]
    return x[0] if acc_type == 'DT' else x[1]

def append_non_intersect():
    df_db = get_db_data()
    df_from_csv = get_reg_data(get_csv())
    engine = get_engine()

    df_exclude = (
        pd.merge(df_from_csv[['contract', 'doc', 'reg']], df_db[['contract', 'doc', 'reg']], on=['contract', 'doc', 'reg'], how='outer', indicator=True)
       .query("_merge == 'left_only'")
       .drop('_merge', axis=1)
    )
    result = (df_exclude.merge(df_from_csv, on =['contract', 'doc', 'reg'], how = 'inner')
             .assign(date_dt = lambda x: x['date_upd'])
    [['acc', 'C_agent', 'frc', 'frc-base', 'contract', 'doc', 'buy_supply',
        'reg', 'date_create', 'date_dt', 'DT', 'KR' ]])
    dt_without_both = list(map(lambda y: get_dt_kr(y, 'DT'), list(zip(result['DT'], result['KR']))))
    kr_without_both = list(map(lambda y: get_dt_kr(y, 'KR'), list(zip(result['DT'], result['KR']))))
    df_append_to_db = (
        result
        .assign(DT = dt_without_both, KR = kr_without_both)
        .rename(columns = dict(zip(['DT', 'KR'], ['acc_rec', 'acc_pay'])))
    )
    with engine.connect() as con:
        df_append_to_db.to_sql("accrecpay", con, if_exists='append', index=False)

    logging.info("Data append successfully to db")


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 20)
}

with DAG(
    'accrecpay_db_updater',
    default_args=default_args,
    catchup=False,
    max_active_runs =1,
    description='DAG reads excel file with data from 1C, check differences and paste/change data from db accrecpay',
    schedule='@daily',
) as dag:

    # Определение задач
    get_file_from_astra = PythonOperator(
        task_id = "get_file_from_astra",
        python_callable=get_file_from_astra,
        retries=1,
        retry_delay = timedelta(minutes=1),
        execution_timeout=timedelta(minutes=10)
    )
    append_non_intersect = PythonOperator(
        task_id='append_non_intersect',
        python_callable=append_non_intersect,
    )

get_file_from_astra >> append_non_intersect
