"""Verified, resumable setup of one strategy data store."""
from contextvars import ContextVar
from datetime import datetime

from .errors import KehrnelError
from .redaction import redact_sensitive
from kehrnel.persistence.mongodb.index_admin import index_satisfies

_SETUP = ContextVar('kehrnel_store_setup', default=None)
STEPS = ('storage', 'dictionaries', 'verify')
# MongoDB index options that role-keyed plans (openehr.analytics) place next to the keys.
# Plan metadata such as requirement/purpose must not be compared against the live index.
INDEX_OPTION_KEYS = ('unique', 'sparse', 'hidden', 'partialFilterExpression', 'expireAfterSeconds', 'collation')


def is_ready(store, activation, manifest):
    receipt = (store or {}).get('setup') or {}
    return receipt.get('status') == 'ready' and receipt.get('config_hash') == activation.config_hash and receipt.get('release') == store.get('release') and receipt.get('manifest_digest') == manifest_digest(manifest)


def manifest_digest(manifest):
    from .manifest_digest import compute_manifest_digest
    return compute_manifest_digest(manifest)


def require_ready(env_id, store, activation, manifest):
    if store and _SETUP.get() != (env_id, activation.domain, store['id']) and not is_ready(store, activation, manifest):
        raise KehrnelError(code='DATA_STORE_NOT_READY', status=409,
            message='This data store has not completed setup. Open its strategy to initialize and verify collections, indexes and dictionaries.')


def checked(result):
    plan_error = (result.get('artifacts') or {}).get('plan_error') if isinstance(result, dict) else None
    if plan_error or not isinstance(result, dict) or result.get('ok') is False or result.get('warnings') or result.get('warning') or result.get('skipped') or result.get('errors'):
        notes = (result.get('warnings') or result.get('skipped') or result.get('errors') or [result.get('warning')]) if isinstance(result, dict) else []
        note = plan_error or (notes[0] if isinstance(notes, list) and notes else notes)
        detail = str(redact_sensitive(note))[:500] if note else 'Review the strategy configuration and database permissions.'
        raise KehrnelError(code='DATA_STORE_SETUP_INCOMPLETE', status=409,
            message=f'Initialization is incomplete: {detail}')
    return result


async def verify_artifacts(rt, env_id, activation, manifest, store, plan):
    db = await rt._open_database(env_id, activation, manifest, store['database'], 'verify_data_store')
    try:
        artifacts = plan.get('artifacts') or {}
        present = set(await db.list_collection_names())
        collections = artifacts.get('collections', [])
        by_role = collections if isinstance(collections, dict) else {}
        if isinstance(collections, dict):
            # Some plans (openehr.analytics) name collections by role: {role: collection}
            # and list indexes per role: {role: [{keys, name}]}.
            collections = list(collections.values())
        for name in collections:
            name = name.get('name') if isinstance(name, dict) else name
            if name not in present:
                raise KehrnelError(code='DATA_STORE_COLLECTION_MISSING', status=409, message='A required collection is missing. Run storage setup again.')
        indexes = artifacts.get('indexes', [])
        if isinstance(indexes, dict):
            indexes = [{**item, 'collection': item.get('collection') or by_role.get(role, role)} for role, items in indexes.items() for item in (items or [])]
        for index in indexes:
            existing = await db[index['collection']].list_indexes().to_list(None)
            keys = list(dict(index.get('keys') or []).items())
            # Options live under 'options' or, in role-keyed plans, next to the keys (unique, expireAfterSeconds...).
            options = index.get('options') or {k: v for k, v in index.items() if k in INDEX_OPTION_KEYS}
            if not any(index_satisfies(item, keys, options) for item in existing):
                raise KehrnelError(code='DATA_STORE_INDEX_MISSING', status=409, message='A required index is missing or differs from the plan. Run storage setup again.')
        for index in [*artifacts.get('search_indexes', []), *artifacts.get('vector_indexes', [])]:
            existing = await db[index['collection']].aggregate([{'$listSearchIndexes': {'name': index['name']}}]).to_list(None)
            if not existing or not all(item.get('status') == 'READY' and item.get('queryable') is not False for item in existing):
                raise KehrnelError(code='DATA_STORE_INDEX_BUILDING', status=409, message='Atlas Search indexes are not ready yet. Wait for the build to finish, then retry verification.')
    finally:
        db.client.close()


async def setup_step(rt, env_id, slot, store_id, step):
    if step not in STEPS:
        raise KehrnelError(code='DATA_STORE_SETUP_STEP_INVALID', status=400, message='Choose storage, dictionaries or verify.')
    import asyncio
    key = (env_id, slot)
    lock = rt._activation_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        rt._activation_locks[key] = lock
    async with lock:
        rt.ensure_environment_enabled(env_id)
        activation, manifest = rt._require_activation(env_id, slot)
        stores = rt._activation_data_stores(env_id, activation, manifest)
        store = next((item for item in stores if item['id'] == store_id), None)
        if store is None:
            raise KehrnelError(code='DATA_STORE_NOT_FOUND', status=404, message='The selected data store no longer exists.')
        fingerprint = {'config_hash': activation.config_hash, 'manifest_digest': manifest_digest(manifest), 'release': store.get('release')}
        previous = store.get('setup') or {}
        same = all(previous.get(k) == v for k, v in fingerprint.items())
        completed = list(previous.get('completed') or []) if same else []
        if step == 'storage':
            completed = []
        if any(required not in completed for required in STEPS[:STEPS.index(step)]):
            raise KehrnelError(code='DATA_STORE_SETUP_ORDER', status=409, message='Complete storage and dictionary setup before verification.')
        def persist(status, message=None):
            fresh, _ = rt._require_activation(env_id, slot)
            if fresh.activation_id != activation.activation_id or fresh.config_hash != fingerprint['config_hash']:
                raise KehrnelError(code='DATA_STORE_SETUP_CHANGED', status=409, message='The strategy configuration changed. Restart data store setup.')
            fresh_store = next((item for item in rt._activation_data_stores(env_id, fresh, manifest) if item['id'] == store_id), None)
            if not fresh_store or fresh_store.get('release') != fingerprint['release']:
                raise KehrnelError(code='DATA_STORE_SETUP_CHANGED', status=409, message='The data store changed during setup. Restart setup.')
            updated = {**fresh_store, 'setup': {**fingerprint, 'status': status, 'step': step, 'completed': completed[:], 'message': message, 'updated_at': datetime.utcnow().isoformat()}}
            rt._save_data_stores(env_id, fresh, [updated if item['id'] == store_id else item for item in rt._activation_data_stores(env_id, fresh, manifest)])
            return updated
        persist('initializing')
        token = _SETUP.set((env_id, slot, store_id))
        payload = {'domain': slot, 'data_store': store_id}
        try:
            config, _ = await rt._store_config(env_id, activation, manifest, store)
            if step == 'storage':
                plan = checked(await rt.dispatch(env_id, 'plan', payload))
                checked(await rt.dispatch(env_id, 'apply', {**payload, 'plan': plan}))
            elif step == 'dictionaries':
                if any(op.name == 'ensure_dictionaries' for op in manifest.ops or []):
                    bootstrap = ((config.get('bootstrap') or {}).get('dictionariesOnActivate') or {})
                    requested = {'codes': bootstrap.get('codes') or 'ensure', 'shortcuts': bootstrap.get('shortcuts') or ('seed' if (config.get('transform') or {}).get('apply_shortcuts', True) else 'none')}
                    checked(await rt.dispatch(env_id, 'op', {**payload, 'op': 'ensure_dictionaries', 'payload': requested}))
            else:
                plan = checked(await rt.dispatch(env_id, 'plan', payload))
                await verify_artifacts(rt, env_id, activation, manifest, store, plan)
            if step not in completed:
                completed.append(step)
            return {'ok': True, 'data_store': persist('ready' if step == 'verify' else 'pending')}
        except Exception as exc:
            message = str(exc) if isinstance(exc, KehrnelError) and exc.code.startswith('DATA_STORE_') else 'Setup failed. Check the strategy configuration, database connection and permissions, then retry this step.'
            persist('blocked', message)
            if isinstance(exc, KehrnelError) and exc.code.startswith('DATA_STORE_'):
                raise
            raise KehrnelError(code='DATA_STORE_SETUP_FAILED', status=502, message=message) from exc
        finally:
            _SETUP.reset(token)
