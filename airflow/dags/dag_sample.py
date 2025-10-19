from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import logging
import csv

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 12, 1),
}

def run_sql_safely(sql: str):
    try:
        hook = PostgresHook(postgres_conn_id='write_to_pg')
        hook.run(sql)
    except Exception:
        logging.exception('Ignored SQL error')
        return


def run_sql_file_safely(path: str):
    try:
        hook = PostgresHook(postgres_conn_id='write_to_pg')
        with open(path, 'r') as f:
            content = f.read()
        statements = [s.strip() for s in content.split(';') if s.strip()]
        for stmt in statements:
            try:
                hook.run(stmt + ';')
            except Exception:
                logging.exception('Ignored statement error')
                continue
    except Exception:
        logging.exception('Ignored file read/run error for %s', path)


def generate_crm():
    try:
        CSV_FILE_PATH = './dags/data/crm_sample.csv'
        with open( CSV_FILE_PATH, 'r') as csvfile:
            csvreader = csv.reader(csvfile, delimiter=";")
    
            insert_queries = []
            is_header = True
            for row in csvreader:
                if is_header:
                    is_header = False
                    continue
                insert_query = (
                    "INSERT INTO crm_table (id,user_id,user_name,email,prosthesis_model,prosthesis_serial,installation_date) "
                    f"VALUES ({row[0]}, '{row[1]}', '{row[2]}','{row[3]}','{row[4]}','{row[5]}','{row[6]}') "
                    "ON CONFLICT (id) DO NOTHING;"
                )
                insert_queries.append(insert_query)
        
            with open('./dags/sql/insert_crm.sql', 'w') as f:
                for query in insert_queries:
                    f.write(f"{query}\n")
    except Exception:
        logging.exception('Ignored error in generate_crm')
        return

def generate_telemetry():
    try:
        CSV_FILE_PATH = './dags/data/telemetry_sample.csv'
        with open( CSV_FILE_PATH, 'r') as csvfile:
            csvreader = csv.reader(csvfile, delimiter=";")
    
            insert_queries = []
            is_header = True
            for row in csvreader:
                if is_header:
                    is_header = False
                    continue
                insert_query = (
                    "INSERT INTO telemetry_table (id,user_id,usage_date,session_count,total_usage_minutes,max_force_application,avg_battery_level,error_codes,last_active) "
                    f"VALUES ({row[0]}, '{row[1]}', '{row[2]}',{row[3]},{row[4]},{row[5]},{row[6]},'{row[7]}','{row[8]}') "
                    "ON CONFLICT (id) DO NOTHING;"
                )
                insert_queries.append(insert_query)
        
            with open('./dags/sql/insert_telemetry.sql', 'w') as f:
                for query in insert_queries:
                    f.write(f"{query}\n")
    except Exception:
        logging.exception('Ignored error in generate_telemetry')
        return

with DAG('init_data',
         default_args=default_args,
         schedule_interval='@once',
         tags=['init', 'etl'],
         catchup=False) as dag:

    cleanup_database = PythonOperator(
        task_id='cleanup_database',
        python_callable=lambda: run_sql_safely("""
        DO $$
        DECLARE
            r RECORD;
        BEGIN
            -- Удаляем все таблицы с именем crm_table во всех схемах
            FOR r IN (SELECT schemaname, tablename 
                     FROM pg_tables 
                     WHERE tablename = 'crm_table') 
            LOOP
                EXECUTE format('DROP TABLE IF EXISTS %I.%I CASCADE', r.schemaname, r.tablename);
            END LOOP;
            
            -- Удаляем все типы с именем crm_table
            FOR r IN (SELECT n.nspname, t.typname 
                     FROM pg_type t 
                     JOIN pg_namespace n ON t.typnamespace = n.oid 
                     WHERE t.typname = 'crm_table' AND t.typtype = 'c') 
            LOOP
                EXECUTE format('DROP TYPE IF EXISTS %I.%I CASCADE', r.nspname, r.typname);
            END LOOP;
            
            -- Удаляем все последовательности с именем crm_table_id_seq
            FOR r IN (SELECT schemaname, sequencename 
                     FROM pg_sequences 
                     WHERE sequencename = 'crm_table_id_seq') 
            LOOP
                EXECUTE format('DROP SEQUENCE IF EXISTS %I.%I CASCADE', r.schemaname, r.sequencename);
            END LOOP;
        END $$;
        """)
    )
    
    create_crm_table = PythonOperator(
        task_id='create_crm_table',
        python_callable=lambda: run_sql_safely("""
        -- Создаем таблицу без использования SERIAL
        CREATE TABLE crm_table (
            id INTEGER NOT NULL PRIMARY KEY,
            user_id UUID NOT NULL,
            user_name VARCHAR(100) NOT NULL,
            email VARCHAR(150) NOT NULL,
            prosthesis_model VARCHAR(100) NOT NULL,
            prosthesis_serial VARCHAR(50) NOT NULL UNIQUE,
            installation_date DATE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """)
    )

    create_telemetry_table = PythonOperator(
        task_id='create_telemetry_table',
        python_callable=lambda: run_sql_safely("""
        DROP SEQUENCE IF EXISTS telemetry_table_id_seq CASCADE;
        DROP TABLE IF EXISTS telemetry_table CASCADE;
        CREATE TABLE telemetry_table (
            id SERIAL PRIMARY KEY,
            user_id UUID NOT NULL,
            usage_date DATE NOT NULL,
            session_count INTEGER NOT NULL DEFAULT 0,
            total_usage_minutes INTEGER NOT NULL DEFAULT 0,
            max_force_application FLOAT NOT NULL DEFAULT 0,
            avg_battery_level FLOAT NOT NULL DEFAULT 0,
            error_codes JSONB DEFAULT '[]'::jsonb,
            last_active TIMESTAMP NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """)
    )

    generate_crm_queries = PythonOperator(
        task_id='generate_crm_queries',
        python_callable=generate_crm
    )

    generate_telemetry_queries = PythonOperator(
        task_id='generate_telemetry_queries',
        python_callable=generate_telemetry
    )

    run_insert_crm_queries = PythonOperator(
        task_id='run_insert_crm_queries',
        python_callable=lambda: run_sql_file_safely('/opt/airflow/dags/sql/insert_crm.sql')
    )

    run_insert_telemetry_queries = PythonOperator(
        task_id='run_insert_telemetry_queries',
        python_callable=lambda: run_sql_file_safely('/opt/airflow/dags/sql/insert_telemetry.sql')
    )

    cleanup_database>>create_crm_table>>create_telemetry_table>>generate_crm_queries>>generate_telemetry_queries>>run_insert_crm_queries>>run_insert_telemetry_queries