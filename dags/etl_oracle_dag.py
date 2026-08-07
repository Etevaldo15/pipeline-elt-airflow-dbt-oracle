from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
import oracledb
import os

# ==========================================
# 1. CONFIGURAÇÃO DE CONEXÃO
# ==========================================
DB_USER = "dw_lab"
DB_PASS = "DWLAB2026" # A password em maiúsculas que funcionou no Power BI
# CORREÇÃO 1: host.docker.internal permite que o container Airflow fale com o Oracle no teu PC
DB_HOST = "host.docker.internal" 
DB_PORT = "1521"
DB_SERVICE = "FREEPDB1"

# Forçar o modo "Thin" do oracledb
oracledb.defaults.config_dir = None

# ==========================================
# 2. FUNÇÃO QUE CONTÉM A LÓGICA DO ETL
# ==========================================
def run_etl():
    print("🔄 Iniciando processo de ETL via Airflow...")
    
    # CORREÇÃO 2: Caminho absoluto dentro do container Docker
    csv_path = "/opt/airflow/dags/vendas_brutas.csv"
    
    try:
        # A) EXTRACT
        print("📥 Lendo ficheiro CSV...")
        df_raw = pd.read_csv(csv_path)
        print(f"   -> {len(df_raw)} registos lidos com sucesso.")

        # B) TRANSFORM
        print("⚙️ Transformando dados...")
        map_produto = {'Laptop Pro 15': 1, 'Smartphone X': 2, 'Auriculares Bluetooth': 3}
        map_cliente = {'João Silva': 1, 'Maria Santos': 2}
        map_loja = {'Loja Central': 1, 'Loja Norte': 2}
        map_tempo = {'2026-07-28': 1, '2026-07-29': 2, '2026-07-30': 3}

        df_raw['ID_PRODUTO'] = df_raw['Produto'].map(map_produto)
        df_raw['ID_CLIENTE'] = df_raw['Cliente'].map(map_cliente)
        df_raw['ID_LOJA'] = df_raw['Loja'].map(map_loja)
        df_raw['ID_TEMPO'] = df_raw['Data'].map(map_tempo)

        df_raw['VALOR_TOTAL'] = (df_raw['Quantidade'] * df_raw['Preco_Unitario'] * (1 - (df_raw['Desconto'] / 100))).round(2)

        df_fato = df_raw[['ID_TEMPO', 'ID_PRODUTO', 'ID_CLIENTE', 'ID_LOJA', 'Quantidade', 'Preco_Unitario', 'Desconto', 'VALOR_TOTAL']].copy()
        df_fato.columns = ['ID_TEMPO', 'ID_PRODUTO', 'ID_CLIENTE', 'ID_LOJA', 'QUANTIDADE', 'PRECO_UNITARIO', 'DESCONTO', 'VALOR_TOTAL']
        
        data_to_insert = [tuple(x) for x in df_fato.to_numpy()]
        print("   -> Transformações concluídas.")

        # C) LOAD
        print("📤 Conectando ao Oracle e inserindo dados em lote...")
        sql_insert = """
            INSERT INTO FATO_VENDAS (ID_TEMPO, ID_PRODUTO, ID_CLIENTE, ID_LOJA, QUANTIDADE, PRECO_UNITARIO, DESCONTO, VALOR_TOTAL)
            VALUES (:1, :2, :3, :4, :5, :6, :7, :8)
        """
        
        dsn = f"{DB_HOST}:{DB_PORT}/{DB_SERVICE}"
        
        with oracledb.connect(user=DB_USER, password=DB_PASS, dsn=dsn) as connection:
            with connection.cursor() as cursor:
                cursor.executemany(sql_insert, data_to_insert)
                connection.commit()
                
        print(f"✅ ETL concluída com sucesso! {len(data_to_insert)} registos inseridos na FATO_VENDAS.")
        
    except Exception as e:
        print(f"❌ Erro durante a ETL: {e}")
        raise e # No Airflow, usamos raise para que a tarefa fique marcada como "Failed" no painel

# ==========================================
# 3. DEFINIÇÃO DA DAG (O que faz o Airflow a mostrar na lista)
# ==========================================
default_args = {
    'owner': 'etevaldo',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'etl_oracle_vendas', # <--- Este é o nome que vai aparecer no Airflow
    default_args=default_args,
    description='Pipeline ETL de Vendas para Oracle DW',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2026, 7, 30),
    catchup=False,
    tags=['laboratorio', 'oracle', 'etl'],
) as dag:

    tarefa_etl = PythonOperator(
        task_id='executar_etl_vendas',
        python_callable=run_etl,
    )

    tarefa_etl
