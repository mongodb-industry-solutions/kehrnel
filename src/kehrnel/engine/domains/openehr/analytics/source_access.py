"""Read-only index admission for template-scoped keyset source scans."""
def source_index(collection, fields, *, all_templates=False):
    prefix = [(fields.composition_id, 1)] if all_templates else [(fields.template, 1), (fields.composition_id, 1)]
    cursor = collection.list_indexes()
    try:
        indexes = list(cursor)
    finally:
        if hasattr(cursor, 'close'):
            cursor.close()
    for index in indexes:
        if index.get('hidden') or index.get('partialFilterExpression') or index.get('sparse') or (index.get('collation') and index['collation'].get('locale') != 'simple'):
            continue
        keys = list(index.get('key', {}).items())
        if keys[:len(prefix)] == prefix:
            return index['name']
    rendered = ', '.join(f'{key}: {direction}' for key, direction in prefix)
    raise ValueError('The source owner must prepare a non-partial keyset index {' + rendered +
                     '} before this read. Kehrnel never creates indexes in the source database.')
