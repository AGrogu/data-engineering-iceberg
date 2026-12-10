"""Export/restore the required Silver and Gold tables including Iceberg history."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from urllib.parse import urlparse
import zipfile

import boto3
from pyiceberg.catalog import load_catalog

BUCKET='iceberg-homework'


def client():
    return boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
                         aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],region_name='us-east-1')


def export(path):
    s3=client();objects=[]
    for batch in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET):
        objects.extend(o for o in batch.get('Contents',[]) if o['Key'].startswith(('warehouse/lab/silver/','warehouse/lab/gold/')))
    catalog=Path('/state/s3-catalog.sqlite')
    with tempfile.TemporaryDirectory() as temp:
        copied=Path(temp)/'s3-catalog.sqlite'
        with sqlite3.connect(catalog) as src,sqlite3.connect(copied) as dst:
            src.backup(dst)
            # Only the COPY is trimmed: the original catalog retains all 3 layers.
            dst.execute("DELETE FROM iceberg_tables WHERE table_name NOT IN ('silver','gold')")
            dst.commit()
        manifest={'bucket':BUCKET,'tables':['lab.silver','lab.gold'],'objects':[]}
        with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED,compresslevel=6) as archive:
            archive.write(copied,'catalog/s3-catalog.sqlite')
            for obj in objects:
                body=s3.get_object(Bucket=BUCKET,Key=obj['Key'])['Body'];digest=hashlib.sha256();size=0
                with archive.open('objects/'+obj['Key'],'w') as stream:
                    for block in body.iter_chunks(chunk_size=1024*1024):stream.write(block);digest.update(block);size+=len(block)
                body.close();assert size==obj['Size']
                manifest['objects'].append({'key':obj['Key'],'bytes':size,'sha256':digest.hexdigest()})
            archive.writestr('manifest.json',json.dumps(manifest,ensure_ascii=False,indent=2))
        with zipfile.ZipFile(path) as check:assert check.testzip() is None
    print(json.dumps({'archive':path,'objects':len(objects),'data_bytes':sum(o['Size'] for o in objects),'archive_bytes':Path(path).stat().st_size},indent=2),flush=True)


def restore(path,catalog_path):
    target=Path(catalog_path)
    if target.exists():raise SystemExit('Refusing to overwrite an existing catalog')
    s3=client()
    with zipfile.ZipFile(path) as archive:
        manifest=json.loads(archive.read('manifest.json'))
        try:s3.head_bucket(Bucket=manifest['bucket'])
        except s3.exceptions.ClientError as exc:
            if exc.response['Error']['Code'] not in ['404','NoSuchBucket','NotFound']:raise
            s3.create_bucket(Bucket=manifest['bucket'])
        for item in manifest['objects']:
            content=archive.read('objects/'+item['key'])
            assert len(content)==item['bytes'] and hashlib.sha256(content).hexdigest()==item['sha256']
            s3.put_object(Bucket=manifest['bucket'],Key=item['key'],Body=content)
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_bytes(archive.read('catalog/s3-catalog.sqlite'))
    cat=load_catalog('lab_s3',type='sql',uri='sqlite:///'+str(target),warehouse=f's3://{BUCKET}/warehouse',
          **{'s3.endpoint':os.environ['S3_ENDPOINT'],'s3.access-key-id':os.environ['AWS_ACCESS_KEY_ID'],
             's3.secret-access-key':os.environ['AWS_SECRET_ACCESS_KEY'],'s3.region':'us-east-1'})
    assert sorted(cat.list_tables('lab'))==[('lab','gold'),('lab','silver')]
    silver=cat.load_table('lab.silver');gold=cat.load_table('lab.gold')
    known_keys={x['key'] for x in manifest['objects']}
    for table in [silver,gold]:assert urlparse(table.metadata_location).path.lstrip('/') in known_keys
    for table,snapshot in [(silver,None),(gold,None),(gold,gold.refs()['hw3'].snapshot_id)]:
        for task in table.scan(snapshot_id=snapshot).plan_files():
            assert urlparse(task.file.file_path).path.lstrip('/') in known_keys
    result={'restored_tables':[list(t) for t in cat.list_tables('lab')],
            'silver_rows':silver.scan().to_arrow().num_rows,'gold_rows':gold.scan().to_arrow().num_rows,
            'hw3_rows':gold.scan(snapshot_id=gold.refs()['hw3'].snapshot_id).to_arrow().num_rows,
            'all_referenced_data_present_in_archive':True}
    assert result['silver_rows']==3894 and result['gold_rows']==result['hw3_rows']==141151
    Path('/results/archive_verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=['export','restore'])
    parser.add_argument('--archive',required=True);parser.add_argument('--catalog',default='/state/restored-s3-catalog.sqlite')
    args=parser.parse_args()
    if args.mode=='export':export(args.archive)
    else:restore(args.archive,args.catalog)
