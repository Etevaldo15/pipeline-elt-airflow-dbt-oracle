from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.oracle.hooks.oracle import OracleHook

default_args = {'owner': 'etevaldo', 'retries': 1}

def extrair_carregar_tudo():
    pg_hook = PostgresHook(postgres_conn_id='postgres_producao')
    oracle_hook = OracleHook(oracle_conn_id='oracle_dw')
    
    tabelas = {
        'produtos': ['ID_PRODUTO', 'NOME_PRODUTO', 'CATEGORIA', 'PRECO_CATALOGO'],
        'clientes': ['ID_CLIENTE', 'NOME_CLIENTE', 'CIDADE', 'ESTADO'],
        'lojas': ['ID_LOJA', 'NOME_LOJA', 'REGIAO'],
        'vendas': ['ID_VENDA', 'DATA_VENDA', 'ID_PRODUTO', 'ID_CLIENTE', 'ID_LOJA', 'QUANTIDADE', 'PRECO_UNITARIO', 'DESCONTO']
    }
    
    conn = oracle_hook.get_conn()
    cursor = conn.cursor()
    
    for tabela_pg, colunas_oracle in tabelas.items():
        print(f" Processando {tabela_pg}...")
        df = pg_hook.get_pandas_df(f"SELECT * FROM {tabela_pg}")
        
        cols_def = ", ".join([f"{c} VARCHAR2(255)" for c in colunas_oracle])
        cursor.execute(f"CREATE TABLE IF NOT EXISTS STG_{tabela_pg.upper()} ({cols_def})")
        cursor.execute(f"TRUNCATE TABLE STG_{tabela_pg.upper()}")
        
        placeholders = ", ".join([f":{i+1}" for i in range(len(colunas_oracle))])
        sql_insert = f"INSERT INTO STG_{tabela_pg.upper()} ({', '.join(colunas_oracle)}) VALUES ({placeholders})"
        data_to_insert = [tuple(x) for x in df.to_numpy()]
        
        if data_to_insert:
            cursor.executemany(sql_insert, data_to_insert)
            print(f"   -> {len(data_to_insert)} registos inseridos no Staging.")
            
    conn.commit()
    print("✅ Processo EL concluído!")

with DAG(
    'etl_profissional_v2', 
    default_args=default_args, 
    schedule_interval=None, 
    start_date=datetime(2026, 8, 1), 
    catchup=False, 
    tags=['profissional']
) as dag:

    tarefa_el = PythonOperator(
        task_id='extrair_carregar_staging', 
        python_callable=extrair_carregar_tudo
    )

    tarefa_dbt_build = BashOperator(
        task_id='executar_dbt_build_com_testes',
        bash_command='cd /opt/airflow/dbt_project/dw_oracle_project && dbt build --profiles-dir .'
    )

    # NOVA TAREFA: Gerar documentação automaticamente se o build for bem-sucedido
    tarefa_dbt_docs = BashOperator(
        task_id='gerar_documentacao_dbt',
        bash_command='cd /opt/airflow/dbt_project/dw_oracle_project && dbt docs generate --profiles-dir .'
    )

    # Cadeia de dependência: Extração -> Build/Testes -> Documentação
    tarefa_el >> tarefa_dbt_build >> tarefa_dbt_docs
