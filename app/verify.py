"""Fresh-process verification of persisted Iceberg tables and both snapshots."""
import collections
import hashlib
import json
from pathlib import Path
from urllib.parse import urlparse
import os

import boto3
from pipeline import get_catalog


def digest_records(records):
    ordered=sorted(records,key=lambda r:(r['stack_size'],tuple(r['skills'])))
    return hashlib.sha256(json.dumps(ordered,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()


result={}
for mode in ['local','s3']:
    catalog=get_catalog(mode)
    tables={name:catalog.load_table('lab.'+name) for name in ['bronze','silver','gold']}
    assert len(catalog.list_tables('lab'))==3
    assert all(str(field.field_type)=='string' for field in tables['bronze'].schema().fields)
    bronze_rows=sum(r['record_count'] for r in tables['bronze'].inspect.files().to_pylist())
    silver_records=tables['silver'].scan().to_arrow().to_pylist()
    assert bronze_rows==229388 and len(silver_records)==3894
    assert 'month' in str(tables['silver'].spec())
    gold=tables['gold'];old_id=gold.refs()['hw3'].snapshot_id
    old=gold.scan(snapshot_id=old_id).to_arrow().to_pylist()
    current=gold.scan().to_arrow().to_pylist()
    assert len(old)==len(current)==141151
    old_by_key={(r['stack_size'],tuple(r['skills'])):r for r in old}
    newly=collections.Counter();stable=0
    for r in current:
        prev=old_by_key[(r['stack_size'],tuple(r['skills']))]
        assert prev['vacancy_count']==r['vacancy_count'] and prev['salary_count']==r['salary_count']
        if prev['median_salary_net'] is None and r['median_salary_net'] is not None:
            assert 10<=r['salary_count']<30
            newly[r['stack_size']]+=1
        elif prev['median_salary_net'] is not None:
            assert prev['median_salary_net']==r['median_salary_net'];stable+=1
    assert sum(newly.values())==1041
    result[mode]={'bronze_rows':bronze_rows,'silver_rows':len(silver_records),'gold_rows':len(current),
                  'hw3_snapshot':old_id,'current_snapshot':gold.current_snapshot().snapshot_id,
                  'sha256_hw3':digest_records(old),'sha256_current':digest_records(current),
                  'newly_visible_medians':dict(newly),'existing_medians_unchanged':stable,
                  'read_in_fresh_process':True}
    if mode=='s3':
        client=boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
                            aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],region_name='us-east-1')
        checks=[]
        for name,table in tables.items():
            for task in table.scan().plan_files():
                path=task.file.file_path;assert path.startswith('s3://')
                u=urlparse(path);head=client.head_object(Bucket=u.netloc,Key=u.path.lstrip('/'))
                assert head['ContentLength']==task.file.file_size_in_bytes
                checks.append({'table':name,'file':path,'size':head['ContentLength']})
        result['s3']['active_data_files_verified']=len(checks)
        Path('/results/s3/active_files_verified.json').write_text(json.dumps(checks,indent=2))
assert result['local']['sha256_hw3']==result['s3']['sha256_hw3']
assert result['local']['sha256_current']==result['s3']['sha256_current']
result['local_and_s3_full_gold_equal']=True
Path('/results/verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(result,ensure_ascii=False,indent=2),flush=True)
