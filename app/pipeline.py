"""Homework: PySpark transformations, SQLite catalog, PyIceberg tables, RustFS extension.

No pandas computation: Spark performs filtering, typing, cleaning, combinations,
counts, exact medians, validation and comparisons. PyIceberg owns table commits.
"""
import argparse
import csv
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import time
from urllib.parse import urlparse
import uuid

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pyiceberg
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import MonthTransform
from pyspark.sql import SparkSession, functions as F, types as T

STATE = Path('/state')
RESULT = None
MODE = None
SPARK = None
BUCKET = 'iceberg-homework'
S3 = None


def emit(stage, **data):
    value = {'stage': stage, 'mode': MODE, **data}
    print(json.dumps(value, ensure_ascii=False, default=str), flush=True)
    return value


def save(name, value):
    (RESULT / (name + '.json')).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n')
    return value


def export_csv(name, rows):
    if not rows:
        (RESULT / (name + '.csv')).write_text('')
        return
    keys = list(rows[0])
    with (RESULT / (name + '.csv')).open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=keys); writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v for k, v in row.items()})


def rows(df, limit=None):
    return [r.asDict(recursive=True) for r in (df.limit(limit) if limit else df).collect()]


def sha256(path):
    digest = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''): digest.update(block)
    return digest.hexdigest()


def get_catalog(mode):
    props = {'type': 'sql', 'uri': 'sqlite:////state/' + mode + '-catalog.sqlite',
             'warehouse': 'file:///state/local-warehouse' if mode == 'local' else f's3://{BUCKET}/warehouse'}
    if mode == 's3':
        props.update({'s3.endpoint': os.environ['S3_ENDPOINT'],
                      's3.access-key-id': os.environ['AWS_ACCESS_KEY_ID'],
                      's3.secret-access-key': os.environ['AWS_SECRET_ACCESS_KEY'],
                      's3.region': 'us-east-1', 's3.force-virtual-addressing': 'false'})
    catalog = load_catalog('lab_' + mode, **props)
    catalog.create_namespace_if_not_exists('lab')
    return catalog


def to_local(file_path):
    if file_path.startswith('s3://'):
        u = urlparse(file_path)
        local = STATE / 'cache' / (hashlib.sha256(file_path.encode()).hexdigest() + '.parquet')
        local.parent.mkdir(exist_ok=True)
        if not local.exists(): S3.download_file(u.netloc, u.path.lstrip('/'), str(local))
        return str(local)
    return file_path.removeprefix('file://')


def read_spark(table, snapshot=None):
    # Resolve files THROUGH Iceberg's live snapshot; never glob historical data files.
    tasks = list(table.scan(snapshot_id=snapshot).plan_files())
    if any(t.delete_files for t in tasks):
        raise RuntimeError('This append/overwrite homework does not use position/equality deletes')
    files = [to_local(t.file.file_path) for t in tasks]
    return SPARK.read.parquet(*files)


def stage_df(df, name, partition=False):
    path = STATE / 'stage' / MODE / (name + '-' + uuid.uuid4().hex[:8])
    if partition:
        # Each Parquet file contains one month. The Iceberg spec below uses the
        # actual month transform on published_date, not merely a folder name.
        df.repartition('publication_month').write.partitionBy('publication_month').parquet(str(path))
    else:
        df.repartition(4 if name == 'bronze' else 2).write.parquet(str(path))
    return sorted(path.rglob('*.parquet'))


def create_table(catalog, name, files, month_partition=False):
    schema = pq.ParquetFile(str(files[0])).schema_arrow
    table = catalog.create_table('lab.' + name, schema=schema)
    if month_partition:
        with table.update_spec() as update:
            update.add_field('published_date', MonthTransform(), 'published_month')
        table.refresh()
    return table


def attach_files(table, files):
    locations = []
    for source in files:
        target = table.location().rstrip('/') + '/data/' + uuid.uuid4().hex + '.parquet'
        if target.startswith('s3://'):
            u = urlparse(target); S3.upload_file(str(source), u.netloc, u.path.lstrip('/'))
        else:
            path = Path(target.removeprefix('file://')); path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, path)
        locations.append(target)
    table.add_files(locations)
    return locations


def table_info(table):
    return {'identifier': table.name(), 'location': table.location(), 'schema': str(table.schema()),
            'partition_spec': str(table.spec()), 'metadata_location': table.metadata_location,
            'current_snapshot': table.current_snapshot().snapshot_id,
            'files': [task.file.file_path for task in table.scan().plan_files()]}


def typed_segment(bronze):
    segment = bronze.filter((F.col('role') == 'Программист, разработчик') & F.lower('name').contains('python'))
    # Keep one input record as one observation, as in homework 3. No new dedup rule.
    return (segment.withColumn('salary_from_num', F.expr('try_cast(salary_from as double)'))
        .withColumn('salary_to_num', F.expr('try_cast(salary_to as double)'))
        .withColumn('published_at_ts', F.coalesce(F.try_to_timestamp('published_at'),
                    F.try_to_timestamp('published_at', F.lit("yyyy-MM-dd'T'HH:mm:ssZ"))))
        .withColumn('published_date', F.to_date('published_at_ts'))
        .withColumn('snapshot_date_typed', F.to_date(F.try_to_timestamp('snapshot_date')))
        .withColumn('gross_bool', F.when(F.lower(F.trim('gross')) == 'true', F.lit(True))
                    .when(F.lower(F.trim('gross')) == 'false', F.lit(False)))
        .withColumn('skills', F.array_sort(F.array_distinct(F.filter(
            F.transform(F.split(F.coalesce(F.col('key_skills'), F.lit('')), ';'), lambda s: F.trim(s)), lambda s: s != ''))))
        .withColumn('_salary_raw', F.when(F.col('salary_from_num').isNotNull() & F.col('salary_to_num').isNotNull(),
                    (F.col('salary_from_num') + F.col('salary_to_num')) / 2)
                    .otherwise(F.coalesce('salary_from_num', 'salary_to_num')))
        .withColumn('_salary_rur_legacy', F.when(F.col('currency') == 'RUR', F.col('_salary_raw')))
        .withColumn('_net_pre', F.when((F.col('currency') == 'RUR') & (F.col('gross_bool') == True), F.round(F.col('_salary_raw') * .87, 2))
                    .when((F.col('currency') == 'RUR') & (F.col('gross_bool') == False), F.col('_salary_raw'))))


def silver_clean(typed):
    today = F.lit(dt.datetime.now(dt.timezone.utc).date()).cast('date')
    required_bad = (F.trim(F.coalesce(F.col('vacancy_id'), F.lit(''))) == '') | (F.trim(F.coalesce(F.col('name'), F.lit(''))) == '') | (F.trim(F.coalesce(F.col('role'), F.lit(''))) == '')
    date_bad = F.col('published_date').isNull() | (F.col('published_date') > today)
    numeric_bad = ((F.length(F.trim(F.coalesce(F.col('salary_from'), F.lit('')))) > 0) & F.col('salary_from_num').isNull()) | ((F.length(F.trim(F.coalesce(F.col('salary_to'), F.lit('')))) > 0) & F.col('salary_to_num').isNull())
    bounds_bad = F.col('salary_from_num').isNotNull() & F.col('salary_to_num').isNotNull() & (F.col('salary_from_num') > F.col('salary_to_num'))
    range_bad = F.col('_net_pre').isNotNull() & ((F.col('_net_pre') < 10000) | (F.col('_net_pre') > 2000000))
    skills_bad = (F.size('skills') != F.size(F.array_distinct('skills'))) | F.exists('skills', lambda s: (s == '') | (s != F.trim(s)))
    gross_bad = F.col('_salary_rur_legacy').isNotNull() & F.col('gross_bool').isNull()
    # Q1: Required fields identify the observation and its segment; empty values
    # cannot be interpreted reliably. Reject the record, not replace with fake IDs.
    # Q2: An unparseable/future publication date breaks monthly partitioning and
    # temporal meaning. Reject the record and record the violation count.
    # Q3: Nonempty but unparseable salary text must not become a numeric zero.
    # Retain the vacancy, but exclude its salary from the median.
    # Q4: salary_from > salary_to is an inconsistent range; null its net salary.
    # Q5: Net RUR salaries outside [10000, 2000000] are outliers under the stated
    # lab quality rule. Keep the vacancy and null salary, preserving vacancy counts.
    # Q6: Skill items must be trimmed, nonempty and unique inside one vacancy;
    # otherwise one vacancy overcounts combinations. Empty skill ARRAY is allowed.
    # Q7: Unknown gross cannot determine net; retain vacancy and null its net salary.
    specs = [
        ('required_fields', required_bad, 'Обязательные vacancy_id, name, role', 'Исключить запись'),
        ('publication_date', date_bad, 'Дата распознана и не из будущего', 'Исключить запись'),
        ('salary_numeric', numeric_bad, 'Заполненные границы зарплаты преобразуются в числа', 'Оставить запись, salary_net=NULL'),
        ('salary_bounds', bounds_bad, 'Нижняя граница не превышает верхнюю', 'Оставить запись, salary_net=NULL'),
        ('salary_range', range_bad, 'Известная net-зарплата RUR в диапазоне 10000–2000000', 'Оставить запись, salary_net=NULL'),
        ('skills_normalized', skills_bad, 'Навыки без пустых элементов, пробелов по краям и повторов', 'Проверить после нормализации'),
        ('gross_known', gross_bad, 'Для известной зарплаты RUR понятен gross', 'Оставить запись, salary_net=NULL')]
    counts = typed.agg(*[F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name,cond,_,_ in specs]).first().asDict()
    quality = [{'check': name, 'logic': logic, 'action': action, 'violations': int(counts[name])} for name,_,logic,action in specs]
    save('quality_checks', quality)
    examples={name: rows(typed.filter(cond).select('vacancy_id','name','published_at','salary_from','salary_to','currency','gross','_net_pre'),10)
              for name,cond,_,_ in specs if counts[name]}
    save('quality_examples', examples)
    dirty_skills = ((F.length(F.coalesce(F.col('key_skills'), F.lit(''))) > 0) &
        (F.exists(F.split('key_skills', ';'), lambda s: (s == '') | (s != F.trim(s))) |
         (F.size(F.array_distinct(F.split('key_skills',';'))) != F.size(F.split('key_skills',';')))))
    modified = typed.filter(dirty_skills).count()
    cleaned = (typed.filter(~required_bad & ~date_bad)
        .withColumn('salary_net', F.when(~F.coalesce(numeric_bad | bounds_bad | range_bad | gross_bad, F.lit(False)), F.col('_net_pre')))
        .withColumn('published_at', F.col('published_at_ts')).withColumn('snapshot_date', F.col('snapshot_date_typed'))
        .withColumn('salary_from', F.col('salary_from_num')).withColumn('salary_to', F.col('salary_to_num'))
        .withColumn('gross', F.col('gross_bool')).withColumn('publication_month', F.date_format('published_date', 'yyyy-MM'))
        .drop('salary_from_num','salary_to_num','published_at_ts','snapshot_date_typed','gross_bool','_net_pre'))
    return cleaned, quality, modified


def stacks(df, salary_col):
    columns = [F.col(salary_col).alias('salary')]
    one = df.filter(F.size('skills') >= 1).select(*columns, F.explode(F.transform('skills', lambda s: F.array(s))).alias('skills')).withColumn('stack_size', F.lit(1))
    pair_expr = 'flatten(transform(sequence(0, size(skills)-2), i -> transform(sequence(i+1, size(skills)-1), j -> array(skills[i],skills[j]))))'
    triple_expr = 'flatten(flatten(transform(sequence(0,size(skills)-3), i -> transform(sequence(i+1,size(skills)-2), j -> transform(sequence(j+1,size(skills)-1), k -> array(skills[i],skills[j],skills[k]))))))'
    pair = df.filter(F.size('skills') >= 2).select(*columns,F.explode(F.expr(pair_expr)).alias('skills')).withColumn('stack_size',F.lit(2))
    triple = df.filter(F.size('skills') >= 3).select(*columns,F.explode(F.expr(triple_expr)).alias('skills')).withColumn('stack_size',F.lit(3))
    return one.unionByName(pair).unionByName(triple)


def aggregate(df, salary_col):
    return stacks(df,salary_col).groupBy('stack_size','skills').agg(
        F.count('*').alias('vacancy_count'), F.count('salary').alias('salary_count'), F.median('salary').alias('_median'))


def version(aggregated, minimum):
    return aggregated.select('stack_size','skills','vacancy_count','salary_count',
        F.when(F.col('salary_count') >= minimum,F.round('_median',2)).alias('median_salary_net'),
        F.lit(minimum).alias('minimum_salary_count'))


def top10(df, name):
    out={}
    for size in [1,2,3]:
        # Rank by the number of known salaries, as in homework 3. Total vacancy
        # count remains a separate Gold metric and is not mixed with salary_count.
        selected=rows(df.filter(F.col('stack_size')==size).orderBy(F.desc('salary_count'),'skills'),10)
        export_csv(f'{name}_{size}',selected);out[str(size)]=selected
    save(name,out)
    return out


def compare_hw3(typed, gold):
    # Control calculation follows the OLD program exactly: RUR only, known
    # salary, midpoint/one bound, no gross conversion, at least FIVE salaries.
    legacy = aggregate(typed.filter(F.col('_salary_rur_legacy').isNotNull()), '_salary_rur_legacy').cache()
    legacy.count()
    reference=[]
    for size in [1,2,3]:
        with open(f'/reference/salary_medians_{size}.csv',encoding='utf-8',newline='') as stream:
            for record in csv.DictReader(stream):
                reference.append((size,record['skills'].split('; '),int(record['count']),float(record['median_salary'])))
    ref=SPARK.createDataFrame(reference, schema=T.StructType([
        T.StructField('stack_size',T.IntegerType()),T.StructField('skills',T.ArrayType(T.StringType())),
        T.StructField('hw3_count',T.LongType()),T.StructField('hw3_median',T.DoubleType())]))
    joined=ref.join(legacy.filter(F.col('salary_count')>=5),['stack_size','skills'],'full')
    mismatches=joined.filter(F.col('hw3_count').isNull() | F.col('salary_count').isNull() |
        (F.col('hw3_count') != F.col('salary_count')) | (F.abs(F.col('hw3_median')-F.col('_median')) > 0.000001)).count()
    assert mismatches==0, f'Legacy control differs from homework CSV: {mismatches}'
    comparison=[]
    for size in [1,2,3]:
        ref_top=ref.filter(F.col('stack_size')==size).orderBy(F.desc('hw3_count'),'skills').limit(10)
        detailed=ref_top.join(gold,['stack_size','skills'],'left').orderBy(F.desc('hw3_count'),'skills')
        values=rows(detailed);export_csv(f'hw3_comparison_{size}',values);comparison.extend(values)
    result={'reference_rows':len(reference),'legacy_control_mismatches':mismatches,'comparisons':comparison,
            'explanation':['ДЗ3: только известные зарплаты RUR, без gross→net, порог 5.',
             'Gold: число всех вакансий и отдельный salary_count; медиана net по известным зарплатам, порог 30.',
             'Для gross=true применяется 0.87. Аномальные зарплаты обнуляются до NULL, не до числового нуля.',
             'Топ-10 ранжируется по salary_count, как в ДЗ3; общее число вакансий хранится отдельно.']}
    save('hw3_comparison',result);legacy.unpersist();return result


def run(mode):
    global MODE,RESULT,SPARK,S3
    MODE=mode;RESULT=Path('/results')/mode;RESULT.mkdir(parents=True,exist_ok=True)
    start=time.monotonic()
    S3=boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
                    aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],region_name='us-east-1')
    if mode=='s3':
        for attempt in range(60):
            try:S3.list_buckets();break
            except Exception:
                if attempt==59:raise
                time.sleep(2)
        try:S3.head_bucket(Bucket=BUCKET)
        except S3.exceptions.ClientError as exc:
            if exc.response['Error']['Code'] not in ['404','NoSuchBucket','NotFound']:raise
            S3.create_bucket(Bucket=BUCKET)
    SPARK=(SparkSession.builder.master('local[4]').appName('Iceberg homework '+mode)
        .config('spark.driver.memory','2g').config('spark.sql.shuffle.partitions','8')
        .config('spark.sql.session.timeZone','UTC').config('spark.sql.parquet.outputTimestampType','TIMESTAMP_MICROS')
        .config('spark.driver.bindAddress','127.0.0.1').getOrCreate())
    SPARK.sparkContext.setLogLevel('WARN')
    emit('environment',spark=SPARK.version,pyiceberg=pyiceberg.__version__,pyarrow=pa.__version__,master=SPARK.sparkContext.master)
    catalog=get_catalog(mode)
    assert not catalog.list_tables('lab'),'Fresh catalog required. Choose a new state directory.'
    # Bronze: every CSV field remains a string; no segment filter at ingestion.
    with open('/input/it_vacancies_2024.csv',encoding='utf-8-sig',newline='') as stream: names=next(csv.reader(stream))
    schema=T.StructType([T.StructField(name,T.StringType(),True) for name in names])
    raw=SPARK.read.schema(schema).option('header',True).option('multiLine',True).option('escape','"').option('mode','FAILFAST').csv('/input/it_vacancies_2024.csv')
    raw_count=raw.count();assert raw_count==229388,raw_count
    raw_files=stage_df(raw,'bronze');bronze=create_table(catalog,'bronze',raw_files);attach_files(bronze,raw_files)
    assert all(str(field.field_type)=='string' for field in bronze.schema().fields)
    save('bronze',{'rows':raw_count,'columns':len(names),'all_string':True,**table_info(bronze)})
    emit('bronze',rows=raw_count,columns=len(names),format='Iceberg/Parquet',all_string=True)
    # Resolve and read the committed Iceberg snapshot, not the original CSV.
    typed=typed_segment(read_spark(bronze)).cache();segment_count=typed.count();assert segment_count==3894
    cleaned,quality,modified=silver_clean(typed);cleaned=cleaned.cache();silver_count=cleaned.count()
    (RESULT/'silver_plan.txt').write_text(cleaned._jdf.queryExecution().toString())
    months=rows(cleaned.groupBy('publication_month').count().orderBy('publication_month'))
    sf=stage_df(cleaned,'silver',partition=True);silver=create_table(catalog,'silver',sf,month_partition=True);attach_files(silver,sf)
    silver_meta=table_info(silver)
    partitions=silver.inspect.partitions().to_pylist()
    save('silver',{'segment_rows':segment_count,'rows':silver_count,'months':months,'partitions':partitions,
        'skills_rows_normalized':modified,'known_net_salaries':cleaned.filter(F.col('salary_net').isNotNull()).count(),**silver_meta})
    emit('silver',rows=silver_count,months=len(months),skills_rows_normalized=modified,quality_checks=quality)
    # Gold input is the committed Silver Iceberg table.
    silver_df=read_spark(silver);agg=aggregate(silver_df,'salary_net').cache();stack_count=agg.count()
    initial=version(agg,30).cache();initial.count()
    (RESULT/'gold_plan.txt').write_text(initial._jdf.queryExecution().toString())
    gf=stage_df(initial,'gold30');gold=create_table(catalog,'gold',gf)
    gold.append(pq.read_table([str(p) for p in gf]));gold.refresh()
    old_id=gold.current_snapshot().snapshot_id
    hw3=compare_hw3(typed,initial)
    gold.manage_snapshots().create_tag(old_id,'hw3').commit();gold.refresh()
    top10(initial,'top10_hw3')
    initial_visible=initial.filter(F.col('median_salary_net').isNotNull()).groupBy('stack_size').count().orderBy('stack_size')
    emit('gold30',stacks=stack_count,visible_medians=rows(initial_visible),snapshot_id=old_id,tag='hw3',legacy_control_mismatches=hw3['legacy_control_mismatches'])
    current=version(agg,10);nf=stage_df(current,'gold10')
    gold.overwrite(pq.read_table([str(p) for p in nf]));gold.refresh();new_id=gold.current_snapshot().snapshot_id
    assert old_id!=new_id
    # Resolve the reference by NAME before reading its snapshot data.
    read_id=gold.refs()['hw3'].snapshot_id;assert read_id==old_id
    old_df=read_spark(gold,snapshot=read_id).cache();new_df=read_spark(gold).cache()
    old_df.count();new_df.count()
    joined=old_df.alias('old').join(new_df.alias('new'),['stack_size','skills'],'full')
    newly=joined.filter(F.col('old.median_salary_net').isNull() & F.col('new.median_salary_net').isNotNull())
    changed_counts=joined.filter(F.col('old.vacancy_count').isNull() | F.col('new.vacancy_count').isNull() |
        (F.col('old.vacancy_count')!=F.col('new.vacancy_count')) | (F.col('old.salary_count')!=F.col('new.salary_count'))).count()
    lost=joined.filter(F.col('old.median_salary_net').isNotNull() & F.col('new.median_salary_net').isNull()).count()
    stable_wrong=joined.filter(F.col('old.median_salary_net').isNotNull() &
        (F.abs(F.col('old.median_salary_net')-F.col('new.median_salary_net')) > 0.001)).count()
    assert changed_counts==lost==stable_wrong==0
    assert newly.filter((F.col('new.salary_count')<10) | (F.col('new.salary_count')>=30)).count()==0
    comparison={'hw3_snapshot':old_id,'current_snapshot':new_id,'read_hw3_by_name':True,
        'rows_old':old_df.count(),'rows_new':new_df.count(),'changed_counts':changed_counts,'lost_medians':lost,
        'changed_existing_medians':stable_wrong,'newly_visible_medians':newly.count(),
        'newly_visible_by_size':rows(newly.groupBy('stack_size').count().orderBy('stack_size')),
        'visible_old':rows(old_df.filter(F.col('median_salary_net').isNotNull()).groupBy('stack_size').count().orderBy('stack_size')),
        'visible_new':rows(new_df.filter(F.col('median_salary_net').isNotNull()).groupBy('stack_size').count().orderBy('stack_size'))}
    example_df=newly.select('stack_size','skills',F.col('new.salary_count').alias('salary_count'),F.col('old.median_salary_net').alias('median_30'),F.col('new.median_salary_net').alias('median_10')).orderBy('stack_size',F.desc('salary_count'),'skills')
    examples=rows(example_df,20);export_csv('version_difference_examples',examples);comparison['examples']=examples
    save('version_comparison',comparison)
    snapshots=gold.inspect.snapshots().to_pylist();history=gold.inspect.history().to_pylist();refs=gold.inspect.refs().to_pylist()
    save('snapshots',snapshots);save('snapshot_history',history);save('snapshot_refs',refs)
    save('gold',{**table_info(gold),'rows':stack_count,'snapshots':snapshots,'refs':refs})
    top10(new_df,'top10_current')
    emit('gold10',newly_visible=comparison['newly_visible_medians'],visible_medians=comparison['visible_new'],snapshots=[{'snapshot_id':x['snapshot_id'],'operation':x['operation']} for x in snapshots],hw3_read=True,changed_counts=changed_counts)
    # Independent queries to both versions constitute the S3 alternative to an archive.
    queries={}
    for label,frame in [('hw3',old_df),('current',new_df)]:
        frame.createOrReplaceTempView('query_'+label)
        queries[label]=rows(SPARK.sql(f'''SELECT stack_size, count(*) AS stacks, sum(vacancy_count) AS vacancy_occurrences,
          count(median_salary_net) AS visible_medians FROM query_{label} GROUP BY stack_size ORDER BY stack_size'''))
    save('queries_both_versions',queries)
    save('catalog_tables',[{'table':t,'metadata':catalog.load_table(t).metadata_location,'location':catalog.load_table(t).location()} for t in catalog.list_tables('lab')])
    if mode=='s3':
        objects=[]
        for batch in S3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET):
            objects.extend({'key':o['Key'],'size':o['Size'],'etag':o['ETag']} for o in batch.get('Contents',[]))
        assert objects and all(p.startswith('s3://') for p in table_info(bronze)['files']+table_info(silver)['files']+table_info(gold)['files'])
        save('s3_objects',{'bucket':BUCKET,'count':len(objects),'total_bytes':sum(o['size'] for o in objects),'objects':objects})
        emit('s3_objects',bucket=BUCKET,count=len(objects),bytes=sum(o['size'] for o in objects))
    save('run_summary',{'mode':mode,'finished_at':dt.datetime.now(dt.timezone.utc).isoformat(),'spark':SPARK.version,'master':SPARK.sparkContext.master,
        'input_rows':raw_count,'segment_rows':segment_count,'silver_rows':silver_count,'stack_count':stack_count,
        'minimum_before':30,'minimum_after':10,'quality_checks':len(quality),'legacy_control_mismatches':hw3['legacy_control_mismatches'],
        'newly_visible_medians':comparison['newly_visible_medians'],'elapsed_seconds':round(time.monotonic()-start,3),
        'salary_rule':'RUR: gross=true *0.87; gross=false unchanged; unknown gross/non-RUR => net NULL; net range [10000,2000000].'})
    emit('complete',elapsed_seconds=round(time.monotonic()-start,3),all_required_checks_passed=True)
    SPARK.stop()


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--mode',choices=['local','s3'],required=True)
    args=parser.parse_args();run(args.mode)
