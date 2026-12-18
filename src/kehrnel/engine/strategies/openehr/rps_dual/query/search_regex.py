"""Translate the restricted generated path-regex grammar to Lucene terms."""

def lucene_path_regex(pattern):
    if not isinstance(pattern, str) or not pattern.startswith('^') or not pattern.endswith('$'):
        raise ValueError('Search paths require a generated anchored pattern')
    body = pattern[1:-1].replace('(?:', '(')
    if '(?' in body:
        raise ValueError('Unsupported PCRE construct in Search path')
    return body
