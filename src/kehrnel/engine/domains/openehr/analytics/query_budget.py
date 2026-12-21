"""Conservative interactive admission checks; never truncate an aggregate input.

Candidates are not a documentsExamined estimate or a resource quota. Search
counts describe the asynchronous index, not a transactionally frozen dataset.
"""
from copy import deepcopy
from dataclasses import dataclass
from time import perf_counter


class QueryAdmissionError(ValueError):
    def __init__(self, message, admission):
        super().__init__(message)
        self.admission = admission


@dataclass(frozen=True)
class QueryBudget:
    max_candidates: int = 1_000_000
    preflight_ms: int = 3_000
    execution_ms: int = 20_000
    temporal_candidates: int = 10_000

    @classmethod
    def from_config(cls, cfg):
        def number(key, default, maximum):
            try: value = int(cfg.get(key, default))
            except (ValueError, TypeError): raise ValueError(key + ' must be a positive integer') from None
            if not 1 <= value <= maximum: raise ValueError(key + ' is outside the supported configuration range')
            return value
        return cls(number('QUERY_MAX_CANDIDATES',100_000,1_000_000),
                   number('QUERY_PREFLIGHT_MS',3_000,10_000),
                   number('QUERY_MAX_TIME_MS',20_000,60_000),
                   number('QUERY_TEMPORAL_MAX_CANDIDATES',10_000,10_000))

    def public(self):
        return {'max_candidates':self.max_candidates,'preflight_ms':self.preflight_ms,
                'execution_ms':self.execution_ms,'temporal_max_candidates':self.temporal_candidates,
                'scope':'Interactive admission policy; production capacity needs workload benchmarks. Candidate counts do not bound scan, join or sort cost.'}

    def admit(self, coll, stages, *, temporal=False, hint=None):
        cap = min(self.max_candidates, self.temporal_candidates) if temporal else self.max_candidates
        threshold = cap + 1
        search = bool(stages and '$search' in stages[0])
        if search:
            # Copy the very same index/operator options as the execution, not a
            # separately assembled approximation. Payload-return options do not
            # change eligibility and are invalid in a metadata-only request.
            options = deepcopy(stages[0]['$search'])
            for name in ('count','highlight','returnStoredSource','scoreDetails','sort'):
                options.pop(name,None)
            options['count'] = {'type':'lowerBound','threshold':threshold}
            probe = [{'$searchMeta':options}]
        else:
            # Match only the original leading predicate. Later joins and filters
            # cannot reduce admission cost retroactively. Limit the PROBE, never
            # the real aggregation whose counts must remain complete.
            probe = ([deepcopy(stages[0])] if stages and '$match' in stages[0] else []) + [
                {'$limit':threshold},{'$count':'candidates'}]
        info = {'state':'checking','method':'Atlas Search metadata count' if search else 'Bounded native candidate probe',
                'candidate_budget':cap,'threshold':threshold,'preflight_ms_limit':self.preflight_ms,
                'execution_ms_limit':self.execution_ms,'pipeline':probe,
                'candidate_scope':'Search index matches before downstream stages' if search else 'Leading collection predicate before downstream stages',
                'limitations':'Does not estimate documents examined, distinct groups, join fan-out, sort memory or a stable snapshot.'}
        started=perf_counter()
        try:
            rows=list(coll.aggregate(probe,maxTimeMS=self.preflight_ms,allowDiskUse=False, **({"hint": hint} if hint and not search else {})))
            if search:
                if len(rows)!=1 or not isinstance(rows[0].get('count'),dict):raise ValueError('Missing Search count')
                count=rows[0]['count'];values=[count[k] for k in ('lowerBound','total') if k in count]
                if len(values)!=1:raise ValueError('Invalid Search count')
                candidates=values[0]
            else:
                if len(rows)>1:raise ValueError('Invalid native count')
                candidates=rows[0]['candidates'] if rows else 0
            if isinstance(candidates,bool) or not isinstance(candidates,int) or candidates<0:raise ValueError('Invalid candidate count')
            candidates=int(candidates)
        except Exception:
            info.update(state='unknown',elapsed_ms=round((perf_counter()-started)*1000,2))
            raise QueryAdmissionError('Candidate count could not be established within the preflight budget. Narrow indexed filters or use daily activity summaries; the aggregation was not started.',info) from None
        info.update(candidates=candidates,elapsed_ms=round((perf_counter()-started)*1000,2),
                    count_semantics='lower bound' if candidates>=threshold else 'exact within probe threshold')
        if candidates>cap:
            info['state']='rejected'
            raise QueryAdmissionError(f'At least {candidates:,} input candidates exceed the {cap:,} interactive budget. Narrow indexed filters, use daily activity summaries, or prepare a separately governed analytical job. The aggregation was not started.',info)
        info['state']='admitted'
        return info
