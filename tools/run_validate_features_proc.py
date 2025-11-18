from src.utils.config_loader import load_config
from snowflake.snowpark import Session
from pathlib import Path

cfg = load_config()
conn = cfg.get('connection', {})
params = {k: v for k, v in {
    'account': conn.get('account'),
    'user': conn.get('user'),
    'password': conn.get('password'),
    'role': conn.get('role'),
    'warehouse': conn.get('warehouse'),
    'database': conn.get('database'),
    'schema': conn.get('schema'),
    'authenticator': conn.get('authenticator'),
}.items() if v is not None}

print('Creating Snowpark session...')
session = Session.builder.configs(params).create()
print('Session created')

sql_path = Path('src/02_feature_engineering/validate_features.sql')
sql_text = sql_path.read_text(encoding='utf-8')

print('Executing CREATE PROCEDURE ...')
session.sql(sql_text).collect()
print('Procedure created')

print('Calling VALIDATE_FEATURES()')
res = session.sql("CALL VALIDATE_FEATURES()").collect()
print('Procedure call result:', res)

print('Done. Closing session...')
session.close()
print('Closed')
