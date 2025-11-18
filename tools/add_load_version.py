from src.utils.config_loader import load_config
from snowflake.snowpark import Session
import json
from pathlib import Path

cfg = load_config(path=str(Path('config') / 'connection_config.json'))
conn = cfg.get('connection')
# build connection dict compatible with Session.builder.configs
conn_params = {
    'account': conn.get('account'),
    'user': conn.get('user'),
    'password': conn.get('password'),
    'role': conn.get('role'),
    'warehouse': conn.get('warehouse'),
    'database': conn.get('database'),
    'schema': conn.get('schema')
}
print('Connecting with account:', conn_params.get('account'))
sess = Session.builder.configs(conn_params).create()
try:
    print('Running ALTER TABLE to add LOAD_VERSION if missing...')
    sess.sql("ALTER TABLE RAW_ONLINE_RETAIL ADD COLUMN IF NOT EXISTS LOAD_VERSION VARCHAR(50)").collect()
    sess.sql("ALTER TABLE RAW_ONLINE_RETAIL ADD COLUMN IF NOT EXISTS LOAD_TIMESTAMP TIMESTAMP_NTZ").collect()
    sess.sql("ALTER TABLE RAW_ONLINE_RETAIL ADD COLUMN IF NOT EXISTS ROW_HASH VARCHAR(64)").collect()
    print('ALTER TABLE completed')
finally:
    sess.close()
    print('Session closed')
