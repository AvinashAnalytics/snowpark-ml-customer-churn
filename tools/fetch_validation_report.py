from src.utils.config_loader import load_config
from snowflake.snowpark import Session
from pathlib import Path
import json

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

out_dir = Path('outputs')
out_dir.mkdir(parents=True, exist_ok=True)

print('Querying VW_LATEST_VALIDATION_REPORT...')
try:
    vr = session.table('VW_LATEST_VALIDATION_REPORT').limit(200).to_pandas()
    vr_out = vr.to_dict(orient='records')
    (out_dir / 'validation_view.json').write_text(json.dumps(vr_out, default=str, indent=2), encoding='utf-8')
    print(f'Wrote {len(vr_out)} rows to outputs/validation_view.json')
except Exception as e:
    print('Failed to read VW_LATEST_VALIDATION_REPORT:', e)

print('Querying recent FEATURE_VALIDATION_RESULTS...')
try:
    q = "SELECT * FROM FEATURE_VALIDATION_RESULTS ORDER BY VALIDATION_RUN_DATE DESC, VALIDATION_ID DESC LIMIT 200"
    fr = session.sql(q).to_pandas()
    fr_out = fr.to_dict(orient='records')
    (out_dir / 'feature_validation_results.json').write_text(json.dumps(fr_out, default=str, indent=2), encoding='utf-8')
    print(f'Wrote {len(fr_out)} rows to outputs/feature_validation_results.json')
except Exception as e:
    print('Failed to query FEATURE_VALIDATION_RESULTS:', e)

print('Done. Closing session...')
session.close()
print('Closed')
