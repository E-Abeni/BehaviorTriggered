import trino
import pandas as pd
from main import Database_Connector
import string
import logging
import tomllib

db_connector = Database_Connector()
"""
conn = trino.dbapi.connect(
    host='172.20.137.129',
    port=8091,
    user='ubuntu',
    catalog='hive',   
    schema='bankdb',   
)
"""
with open("/usr/local/airflow/include/etl_jobs/config.toml", "rb") as f:
    config = tomllib.load(f)

table_name = config['trino']['table_name']

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)
logger.info(f"Loading table {table_name} from Trino to Local Database...")

"""
cur = conn.cursor()


def get_columns(table_name=table_name):
    stm = f"SHOW COLUMNS FROM {table_name}"
    columns = []
    try:
        cur.execute(stm)
        rows = cur.fetchall()
        for row in rows:
            columns.append(row[0])
        return columns
    except Exception as e:
        print(e)
        return []
    

def get_data(table_name=table_name, size=-1):    
    data = []

    limit_stm = "" if size==-1 else f"LIMIT {size}"    
    stm = f"SELECT * FROM {table_name} {limit_stm}"

    try:
        cur.execute(stm)
        rows = cur.fetchall()
        for row in rows:
            data.append(row)
        return data
    except Exception as e:
        print(e)
        return []
    


def save_pandas_df(table_name=table_name, size=1):
    df = pd.DataFrame(get_data(table_name=table_name, size=size), columns=get_columns(table_name=table_name))
    df.to_sql(config['data_cleaning']['input_table_name'], db_connector.get_engine(), if_exists='replace', index=False)
"""
    

if __name__ == "__main__":
    #save_pandas_df(size=config['trino']['load_table_size'])
    logger.info(f"Loading completed!")

"""
while True:
    command = input(">> ")
    try:
        cur.execute(command)
        
        rows = cur.fetchall()
        for row in rows:
            print(row)
    except Exception as e:
        print(e)
        continue
"""
