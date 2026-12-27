"""Offline structural checks. Run with python tests/check.py from the repository."""
import json
from pathlib import Path
root = Path(__file__).resolve().parents[1] / 'fabric'
def read(p):
    return json.loads(p.read_text(encoding='utf-8-sig'))
for p in root.rglob('*'):
    if p.name == '.platform' or p.suffix in ('.json','.pbir','.pbism'):
        read(p)
    if p.suffix == '.py':
        compile(p.read_text(), str(p), 'exec')
books = {read(p)['config']['logicalId']:p.parent.name for p in root.glob('*.Notebook/.platform')}
assert len(books)==9
pipes=list(root.glob('*.DataPipeline/pipeline-content.json'))
assert len(pipes)==2
for p in pipes:
    cfg=read(p)['properties']
    assert cfg['concurrency']==1
    nodes={a['name']:a for a in cfg['activities']}
    for name,a in nodes.items():
        if a['type']=='TridentNotebook':
            assert a['typeProperties']['notebookId'] in books,name
        for dep in a.get('dependsOn',[]):
            assert dep['activity'] in nodes
    gold='Nb_Gold_Full_Load' if 'Full' in p.parent.name else 'Gold_Incremental_Load'
    for suffix,expected in [('', 'Completed'),('_Upstream_Failure','Skipped')]:
        name='Data_Quality_Monitoring'+suffix
        a=nodes[name]
        assert 'Monitoring_v2' in books[a['typeProperties']['notebookId']]
        dep=a['dependsOn'][0]
        assert dep['activity']==gold and dep['dependencyConditions']==[expected]
        policy=a['policy']
        assert (policy['retry'],policy['retryIntervalInSeconds'])==(3,120)
        expr=policy['retryConditions']['value']
        assert f"activity('{name}').Error.Message" in expr and 'TooManyRequestsForCapacity' in expr
    assert gold in nodes['Check_Gold_Status']['typeProperties']['expression']['value']
pages=list(root.rglob('page.json'))
assert len(pages)==5
n=0
for p in root.rglob('visual.json'):
    v=read(p)['visual']
    if v['visualType']=='slicer' and 'EXCHANGE' in str(v):
        col=v['query']['queryState']['Values']['projections'][0]['field']['Column']
        assert (col['Expression']['SourceRef']['Entity'],col['Property'])==('dim_exchange','exchange_name')
        n+=1
assert n==3
assert next(root.rglob('_Measures.tmdl')).read_text().count('\n\tmeasure ')==56
assert next(root.rglob('relationships.tmdl')).read_text().count('relationship ')==25
print('PASS: Python syntax, JSON, notebook links, retry rules, branches, pages, exchange filters and model counts')
