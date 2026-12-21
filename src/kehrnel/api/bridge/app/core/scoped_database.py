"""Carry immutable collection bindings with one request's database handle."""
from types import MappingProxyType


class ScopedOpenEhrDatabase:
    def __init__(self, database, collections):
        self._database = database
        self._openehr_collections = MappingProxyType(dict(collections))

    def __getitem__(self, name):
        return self._database[name]

    def __getattr__(self, name):
        return getattr(self._database, name)


def collection_name(database, role, fallback):
    if isinstance(database, ScopedOpenEhrDatabase):
        return database._openehr_collections.get(role) or fallback
    return fallback
