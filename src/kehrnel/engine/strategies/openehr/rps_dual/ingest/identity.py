"""Validated structural and occurrence identities for full-chain RPS nodes."""


def node_identity(node, *, separator=':', path_field='p', pi_field='pi'):
    path = node.get(path_field)
    if not isinstance(path, str) or not path or any(not part for part in path.split(separator)):
        raise ValueError('Stored node has an invalid encoded path')
    parts = tuple(path.split(separator))
    supplied = node.get(pi_field)
    if supplied is None:
        indices = (-1,) * len(parts)
    elif isinstance(supplied, (list, tuple)):
        indices = tuple(supplied)
    else:
        indices = None
    if indices is None or len(indices) != len(parts):
        raise ValueError('Stored path and instance ancestry have different lengths')
    if any(not isinstance(index, int) or isinstance(index, bool) or index < -1 for index in indices):
        raise ValueError('Stored occurrence indices must be integers greater than or equal to -1')
    return parts, indices


def index_nodes(nodes, **options):
    result = {}
    for node in nodes:
        if not isinstance(node, dict):
            raise ValueError('Stored node must be an object')
        key = node_identity(node, **options)
        if key in result:
            raise ValueError('Stored composition contains duplicate node instances; p/pi cannot distinguish their attribute routes')
        result[key] = node
    return result
