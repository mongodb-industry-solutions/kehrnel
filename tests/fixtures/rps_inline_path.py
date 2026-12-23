"""Experimental inline occurrence codec. Not used by production ingestion.

Keep kp: occurrence ordinals cannot recover canonical attribute names. The
separate test collection and version marker prevent interpreting this as the
existing RPS format. Mongo decoding is an experimental query cost baseline.
"""
from copy import deepcopy
import re
from kehrnel.engine.strategies.openehr.rps_dual.ingest.identity import node_identity

VERSION = 'inline-instance-v1'
TOKEN = r'^(-?(?:0|[1-9][0-9]*))(?:\[(0|[1-9][0-9]*)\])?$'


def pack_document(document, *, nodes='cn', separator=':'):
    result = deepcopy(document)
    if '_rps_path_encoding' in result:
        raise ValueError('Document already declares an encoding')
    for node in result[nodes]:
        parts, indices = node_identity(node, separator=separator)
        if any(not re.fullmatch(r'-?(?:0|[1-9][0-9]*)', part) for part in parts):
            raise ValueError('Prototype requires numeric coded paths')
        node['p'] = separator.join(part + (f'[{index}]' if index >= 0 else '') for part, index in zip(parts, indices))
        node.pop('pi', None)
    result['_rps_path_encoding'] = VERSION
    return result


def unpack_document(document, *, nodes='cn', separator=':'):
    result = deepcopy(document)
    if result.pop('_rps_path_encoding', None) != VERSION:
        raise ValueError('Explicit inline encoding version required')
    for node in result[nodes]:
        parts, indices = [], []
        if 'pi' in node:
            raise ValueError('Mixed inline and separate occurrence encodings')
        for token in node['p'].split(separator):
            match = re.fullmatch(TOKEN, token)
            if not match:
                raise ValueError('Invalid inline occurrence token')
            parts.append(match[1])
            indices.append(int(match[2]) if match[2] is not None else -1)
        node['p'] = separator.join(parts)
        if any(index != -1 for index in indices):
            node['pi'] = indices
    return result


def decode_stage(*, nodes='cn', separator=':'):
    # Decode in MongoDB, not a client-side rewrite of returned values. A production
    # codec would need index-aware compilation rather than this compatibility stage.
    invalid = {'$convert': {'input': {'$concat': ['invalid inline occurrence: ', {'$ifNull':['$_rps_path_encoding','missing']}]}, 'to':'int'}}
    capture = {'$map': {'input': {'$split':['$$node.p', separator]}, 'as':'token', 'in':
        {'$cond': [{'$regexMatch': {'input':'$$token','regex':TOKEN}},
                  {'$regexFind': {'input':'$$token','regex':TOKEN}}, invalid]}}}
    codes = {'$map': {'input':'$$tokens','as':'token','in':{'$arrayElemAt':['$$token.captures',0]}}}
    path = {'$reduce': {'input':codes, 'initialValue':'', 'in':{'$cond':[
        {'$eq':['$$value','']}, '$$this', {'$concat':['$$value',separator,'$$this']} ]}}}
    pi = {'$map': {'input':'$$tokens','as':'token','in':{'$convert':{
        'input':{'$arrayElemAt':['$$token.captures',1]},'to':'long','onNull':-1}}}}
    decoded = {'$map': {'input':f'${nodes}', 'as':'node', 'in': {'$let': {
        'vars':{'tokens':capture}, 'in':{'$cond':[{'$eq':[{'$type':'$$node.pi'},'missing']}, {'$mergeObjects':['$$node',{'p':path,'pi':pi}]}, invalid]}}}}}
    return {'$set': {nodes: {'$cond': [{'$eq':['$_rps_path_encoding',VERSION]}, decoded, invalid]}}}
