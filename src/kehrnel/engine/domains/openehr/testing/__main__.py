"""List, export or verify the openEHR examples distributed in the wheel."""
import argparse
import asyncio
import json
from pathlib import Path
import shutil
from . import data_root,query_cases


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--list',action='store_true');group.add_argument('--export',type=Path);group.add_argument('--mongo-uri')
    group.add_argument('--structured',action='store_true',help='Check the packaged STRUCTURED compatibility matrix without a database')
    parser.add_argument('--no-shortcuts',action='store_true');parser.add_argument('--output',type=Path)
    args=parser.parse_args()
    if args.structured:
        from .structured import run_structured
        result=run_structured()
        text=json.dumps(result,indent=2)
        if args.output:args.output.write_text(text+'\n')
        print(text)
        if result['passed']!=result['cases']:raise SystemExit(1)
        return
    if args.list:
        print(json.dumps([{'id':case['id'],'dataset':case['dataset'],'features':case.get('features',[]),'expectedError':bool(case.get('expectedError'))} for case in query_cases()],indent=2));return
    if args.export:
        if args.export.exists():parser.error('Choose a new directory for the exported example bundle')
        shutil.copytree(Path(str(data_root())),args.export);print(str(args.export));return
    from .runner import run_catalog
    result=asyncio.run(run_catalog(args.mongo_uri,shortcuts=not args.no_shortcuts))
    text=json.dumps(result,indent=2,default=str)
    if args.output:args.output.write_text(text+'\n')
    print(text)
    if result['passed']!=result['cases']:raise SystemExit(1)

if __name__=='__main__':main()
