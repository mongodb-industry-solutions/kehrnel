import asyncio
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
import pytest
from kehrnel.engine.domains.openehr.analytics import generation
from kehrnel.engine.domains.openehr.analytics.authoring import compile_draft

ROOT=Path(__file__).resolve().parents[3]
XML=(ROOT/'src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/templates/sample_laboratory_v0_4.opt').read_text()

@pytest.fixture
def prepared(monkeypatch):
    rule=compile_draft({'opt_xml':XML,'effective_at':'2020-01-01T00:00:00Z','epoch':1})['rule']
    template=rule['catalog']['templates'][0]['template_name']
    async def resolve(*args,**kwargs):
        return [{'model_id':template,'template_id':template,'min':1,'max':1,'catalog':{'opt':XML}}]
    monkeypatch.setattr(generation,'resolve_model_specs',resolve)
    ctx=SimpleNamespace(config={'rules':[rule],'source_namespace':'synthetic-generation-test',
                               'source':{'format':'ibm','database':'do-not-read'}},
                        adapters={'storage':MagicMock()},meta={})
    return ctx,{'models':[{'model_id':template}],'patient_count':1,'dry_run':True}

def test_real_opt_generator_projects_through_approved_rules_without_source_or_target_access(prepared):
    ctx,payload=prepared
    store=MagicMock()
    result=asyncio.run(generation.generate(ctx,payload,store))
    assert result['ok'] and result['documents_created']==1 and result['facts_created']>0
    assert result['source_writes'] is False and result['database_writes'] is False
    store.assert_not_called()
    ctx.adapters['storage'].assert_not_called()

def test_missing_effective_rule_rejects_before_writes(prepared):
    ctx,payload=prepared
    ctx.config['rules'][0].pop('revision',None)
    ctx.config['rules'][0]['effective_at']='2100-01-01T00:00:00Z'
    store=MagicMock()
    with pytest.raises(ValueError,match='effective approved'):
        asyncio.run(generation.generate(ctx,payload,store))
    store.assert_not_called()

def test_plan_only_does_not_construct_store_and_counts_exact_model_multiplicity(prepared):
    ctx,payload=prepared
    store=MagicMock()
    result=asyncio.run(generation.generate(ctx,{**payload,'patient_count':3,'plan_only':True},store))
    assert result['estimated_documents']==3 and not result['database_writes']
    store.assert_not_called()
