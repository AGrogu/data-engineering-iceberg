"""Reproduce both local baseline and RustFS extension on the user's Docker Engine."""
import argparse
from pathlib import Path
import secrets
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]


def command(args,log):
    with (ROOT/'logs'/log).open('w') as stream:
        result=subprocess.run(args,cwd=ROOT,stdout=stream,stderr=subprocess.STDOUT)
    if result.returncode:
        raise SystemExit('Command failed; inspect logs/'+log)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--input',required=True,help='Instructor CSV file')
    parser.add_argument('--state',default=str(ROOT/'.state'))
    args=parser.parse_args()
    source=Path(args.input).expanduser().resolve();state=Path(args.state).expanduser().resolve()
    if not source.is_file():raise SystemExit('Input CSV not found')
    state.mkdir(parents=True,exist_ok=True)
    if any((state/(mode+'-catalog.sqlite')).exists() for mode in ['local','s3']):
        raise SystemExit('Fresh state required. Pass a new --state directory; existing results are not silently replaced.')
    for folder in ['logs','results']:(ROOT/folder).mkdir(exist_ok=True)
    env=state/'.env'
    env.write_text('RUSTFS_ACCESS_KEY=iceberg-student\nRUSTFS_SECRET_KEY='+secrets.token_urlsafe(30)+
        '\nLAB_INPUT_CSV='+str(source)+'\nLAB_STATE_DIR='+str(state)+'\n')
    env.chmod(0o600)
    compose=['docker','compose','--env-file',str(env),'-p','iceberg-homework','-f',str(ROOT/'compose.yaml')]
    print('Building runtime; details: logs/00-image-build.txt',flush=True)
    command(compose+['build','pipeline'],'00-image-build.txt')
    command(compose+['up','-d','rustfs'],'01-rustfs-start.txt')
    for mode in ['local','s3']:
        print('Running '+mode+'; details: logs/'+mode+'-run.log',flush=True)
        command(compose+['run','--rm','--no-deps','pipeline','--mode',mode],mode+'-run.log')
    command(compose+['run','--rm','--no-deps','--entrypoint','python','pipeline','/app/verify.py'],'verification.log')
    command(compose+['run','--rm','--no-deps','-v',str(ROOT)+':/export','--entrypoint','python','pipeline',
                    '/app/package_tables.py','export','--archive','/export/tables-silver-gold.zip'],'archive-export.log')
    print('Done. Catalogs/warehouse are in '+str(state)+'. Results/logs are in this repository.')


if __name__=='__main__':main()
