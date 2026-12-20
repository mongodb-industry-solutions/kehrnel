"""Application-facing openEHR reads and non-executing write guidance.

Every read delegates to the existing HTTP API with a verified RPS Dual store.
Instructions contain contracts, never execute the described write operation.
"""
from urllib.parse import quote

from kehrnel.engine.core.store_setup import require_ready
from .execution import SLOT, STORE, _tool, _http, execute

STRATEGY = "openehr.rps_dual"
TEXT = {"type": "string", "minLength": 1, "maxLength": 500}
FORMAT = {"enum": ["adl1.4", "adl2"], "default": "adl1.4"}
AQL = {"type": "string", "minLength": 1, "maxLength": 20000}
LIMIT = {"type": "integer", "minimum": 1, "maximum": 100, "default": 25}
OFFSET = {"type": "integer", "minimum": 0, "maximum": 1000000, "default": 0}
WORKFLOWS = ("build_application", "upload_template", "generate_data", "apply_mapping", "ingest_composition")


def openehr_tools():
    scope = {"slot": SLOT, "dataStore": STORE}
    def tool(name, description, properties=None, required=()):
        return _tool(name, description, {**scope, **(properties or {})}, ("slot", "dataStore", *required))
    return [
        tool("openehr_compile_aql", "Compile AQL to the RPS Dual MongoDB query plan without executing it. Requires an active, verified RPS Dual slot/store. Returns the API's plan and evidence.",
             {"aql": AQL, "parameters": {"type": "object"}}, ("aql",)),
        tool("openehr_execute_aql", "Execute read-only AQL in the selected RPS Dual store. Use a LIMIT in the AQL and parameterize values. Returns the API result; oversized results require a narrower query.",
             {"aql": AQL, "parameters": {"type": "object"}}, ("aql",)),
        tool("openehr_list_ehrs", "List bounded EHR identifiers represented in RPS Dual compositions. This is not a patient-demographics directory and omits EHRs with no stored compositions. Use get_ehr to resolve subject identifiers when available.", {"limit": LIMIT}),
        tool("openehr_get_ehr", "Retrieve an EHR resource, including its subject reference when present. Does not invent patient names or demographics. Authorization is the same as the openEHR API.", {"ehrId": TEXT}, ("ehrId",)),
        tool("openehr_find_ehr", "Find an EHR by the patient's subject identifier and namespace using the openEHR API. Neither field is a free-text patient-name search.", {"subjectId": TEXT, "subjectNamespace": TEXT}, ("subjectId", "subjectNamespace")),
        tool("openehr_list_compositions", "List native composition summaries for one EHR in the selected RPS Dual store; use their UID with get_composition.", {"ehrId": TEXT, "limit": LIMIT}, ("ehrId",)),
        tool("openehr_get_composition", "Retrieve a composition by EHR and UID. Choose native RPS Dual storage (default) or a stored canonical COMPOSITION for rendering. Canonical returns the domain API result and may be unavailable if only native data was ingested.", {"ehrId": TEXT, "uid": TEXT, "representation": {"enum": ["native", "canonical"], "default": "native"}}, ("ehrId", "uid")),
        tool("openehr_list_templates", "List a page of template summaries from the selected store. Follow nextOffset; templates describe clinical forms, not clinical records.", {"format": FORMAT, "limit": LIMIT, "offset": OFFSET}),
        tool("openehr_get_template", "Read the stored OPT XML in bounded text pages. Follow nextOffset and verify that etag stays the same across pages; restart if it changes. Use the complete template to design fields and AQL paths.", {"templateId": TEXT, "format": FORMAT, "offset": OFFSET, "limit": {"type": "integer", "minimum": 1, "maximum": 8000, "default": 8000}}, ("templateId",)),
        _tool("openehr_explain_workflow", "Explain how to build a CDR application or perform a write (template upload, generation, mapping, composition ingestion). Returns exact API/operation contracts and prerequisites. Never performs writes, even when native writes are enabled; works without an activation.",
              {"workflow": {"enum": list(WORKFLOWS)}}, ("workflow",)),
    ]


def explain_workflow(workflow):
    headers = {"x-kehrnel-env": "<authorized environment>", "x-kehrnel-strategy": "<selected RPS Dual slot>", "x-kehrnel-data-store": "<selected store>"}
    common = {
        "workflow": workflow, "executed": False, "strategyId": STRATEGY,
        "scopeHeaders": headers,
        "prerequisites": [
            "Select an authorized environment, RPS Dual activation slot and data store; complete storage, dictionaries and verify setup.",
            "Keep API credentials in the application server, never in frontend source or generated examples.",
            "Read-only MCP connections cannot execute writes. Use an authorized API client; native MCP writes additionally require KEHRNEL_MCP_ALLOW_WRITES=true and a connection that permits writes.",
        ],
    }
    if workflow == "build_application":
        return {**common, "steps": [
            {"task": "Discover scope and pack contracts", "tools": ["kehrnel_list_activations", "kehrnel_describe_strategy", "kehrnel_strategy_contract"]},
            {"task": "Design forms from complete stored OPT templates", "tools": ["openehr_list_templates", "openehr_get_template"]},
            {"task": "Build an EHR browser; integrate a demographic service for patient names", "tools": ["openehr_list_ehrs", "openehr_find_ehr", "openehr_get_ehr"]},
            {"task": "Build a composition viewer; request canonical representation when stored, handle native representation explicitly otherwise", "tools": ["openehr_list_compositions", "openehr_get_composition"]},
            {"task": "Compile then execute bounded, parameterized AQL", "tools": ["openehr_compile_aql", "openehr_execute_aql"]},
            {"task": "Implement authorized writes through the API using workflow instructions", "tool": "openehr_explain_workflow"},
        ], "boundaries": [
            "The coding agent creates application files in its own development workspace; Kehrnel MCP supplies contracts and authorized data, not hosting or deployment.",
            "Environment authorization is not patient-level consent enforcement. Implement and verify the customer's end-user access policy in the application/backend before exposing records.",
            "Use synthetic test data for development and test each workflow; available tools do not certify clinical or production readiness.",
        ]}
    if workflow == "upload_template":
        return {**common, "request": {"method": "POST", "path": "/api/domains/openehr/definition/template/{template_format}", "pathParameters": {"template_format": "adl1.4"}, "contentType": "application/xml", "body": "<complete valid OPT XML>"},
                "verifyWith": ["openehr_list_templates", "openehr_get_template"], "requirements": ["Use the template's real identifier. An existing identifier returns a conflict; do not overwrite it implicitly."]}
    if workflow == "apply_mapping":
        return {**common, "request": {"method": "POST", "path": "/api/transform", "contentType": "multipart/form-data", "form": {"document": "<source XML or CSV file>", "mapping_yaml": "<mapping YAML or JSON>", "opt_content": "<complete OPT XML>"}},
                "requirements": ["This endpoint requires the runtime's admin permission and upload validation.", "The result is a transformed composition. Ingestion is a separate, authorized operation."],
                "documentationQuery": "mapping"}
    if workflow == "generate_data":
        from .documentation import documentation_call
        contract = documentation_call("kehrnel_strategy_contract", {"strategyId": STRATEGY, "section": "operation", "operation": "synthetic_generate_batch"})
        return {**common, "request": {"method": "POST", "path": "/environments/{env_id}/run", "body": {"domain": "<selected slot>", "operation": "synthetic_generate_batch", "payload": {"patient_count": 1, "generation_mode": "from_models", "models": "<choose configured model IDs from the schema>"}}},
                "operationContract": contract, "requirements": ["Use a test-purpose store; synthetic writes are refused for production stores.", "Select valid source instances or configured model IDs; the displayed request is a template, not runnable fabricated data.", "For longer batches use the API's synthetic job endpoints and poll; MCP calls have response/time budgets."]}
    return {**common, "request": {"method": "POST", "path": "/api/domains/openehr/ehr/{ehr_id}/composition", "contentType": "application/json", "body": "<valid canonical COMPOSITION matching the uploaded template>"},
            "requirements": ["Create or locate the EHR first and validate the composition against its template.", "Preserve returned UID/version and use the API's conditional headers for later updates."]}


def _segment(value):
    if any(c in value for c in ('/', '\\', '%')) or value in {'.', '..'}:
        raise ValueError("Resource identifiers must be single unescaped path segments")
    return quote(value, safe='')


def _context(request, env, args, scope):
    slot, store_id = args['slot'], args['dataStore']
    if scope.slot and scope.slot != slot: raise ValueError("The slot conflicts with the request header")
    if scope.data_store and scope.data_store != store_id: raise ValueError("The store conflicts with the request header")
    runtime = getattr(request.app.state, 'strategy_runtime', None)
    if runtime is None: raise ValueError("Strategy runtime is unavailable")
    activation = (runtime.registry.list_activations(env) or {}).get(slot)
    if activation is None or activation.strategy_id != STRATEGY:
        raise ValueError("Select an active openEHR RPS Dual slot")
    manifest = runtime.registry.get_manifest(STRATEGY)
    if manifest is None: raise ValueError("The active strategy manifest is unavailable")
    store = next((s for s in (activation.data_stores or []) if s.get('id') == store_id), None)
    if store is None: raise ValueError("The selected data store does not belong to this activation")
    # Domain REST reads do not dispatch through the strategy runtime. Gate them
    # here too so a stale receipt cannot make an uninitialized store readable.
    require_ready(env, store, activation, manifest)
    return {"strategyId": STRATEGY, "version": manifest.version, "manifestDigest": activation.manifest_digest, "slot": slot, "dataStore": store_id}


async def execute_openehr(request, env, name, args, scope):
    if name == 'openehr_explain_workflow': return explain_workflow(args['workflow'])
    citation = _context(request, env, args, scope)
    slot, store = args['slot'], args['dataStore']
    operations = {'openehr_compile_aql': 'compile_query', 'openehr_execute_aql': 'query',
                  'openehr_list_ehrs': 'list_native_ehrs', 'openehr_list_compositions': 'list_native_compositions',
                  'openehr_get_composition': 'fetch_native_composition'}
    if name in operations and not (name == 'openehr_get_composition' and args.get('representation') == 'canonical'):
        if name in {'openehr_compile_aql', 'openehr_execute_aql'}:
            payload = {'aql': args['aql'], 'parameters': args.get('parameters', {}), 'domain': 'openehr'}
        else:
            payload = {}
            if 'ehrId' in args: payload['ehr_id'] = args['ehrId']
            if 'uid' in args: payload['uid'] = args['uid']
            if name != 'openehr_get_composition': payload['limit'] = args.get('limit', 25)
        return await execute(request, env, 'kehrnel_read_operation', {'slot': slot, 'dataStore': store, 'operation': operations[name], 'payload': payload}, scope)
    prefix = '/api/domains/openehr'
    query = None
    if name == 'openehr_get_composition':
        path = f"{prefix}/ehr/{_segment(args['ehrId'])}/composition/{_segment(args['uid'])}"
    elif name == 'openehr_get_ehr': path = f"{prefix}/ehr/{_segment(args['ehrId'])}"
    elif name == 'openehr_find_ehr':
        path = f'{prefix}/ehr'; query = {'subject_id': args['subjectId'], 'subject_namespace': args['subjectNamespace']}
    else:
        path = f"{prefix}/definition/template/{args.get('format', 'adl1.4')}"
        if name == 'openehr_get_template': path += '/' + _segment(args['templateId'])
        else: query = {'offset': args.get('offset', 0), 'limit': args.get('limit', 25)}
    result = await _http(request, env, 'GET', path, slot=slot, store=store, query=query,
                         text_page=(args.get('offset', 0), args.get('limit', 8000)) if name == 'openehr_get_template' else None)
    if name == 'openehr_list_templates' and 'error' not in result:
        rows = result['result']; limit = args.get('limit', 25); offset = args.get('offset', 0)
        result['result'] = {'templates': rows, 'nextOffset': offset + limit if len(rows) == limit else None}
    result['citation'] = citation
    return result
