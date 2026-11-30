"""Recorded display labels never replace system/code/scope/version identity."""
from .terminology import IDENTITY_FIELDS


def labels_for_values(values, identity):
    codings=[v for v in values if isinstance(v,dict)]
    labels=sorted({v['label'].strip() for v in codings if isinstance(v.get('label'),str) and v['label'].strip()})
    coding={k:codings[0].get(k) for k in IDENTITY_FIELDS} if codings else None
    return {'group_label':labels[0] if labels else identity,'group_coding':coding,
            'group_label_source':'recorded' if labels else 'identity','group_label_variants':len(labels)>1}


def add_pipeline_labels(stages,path):
    value='$'+path
    label={'$cond':[{'$eq':[{'$type':value+'.label'},'string']},{'$trim':{'input':value+'.label'}},None]}
    label={'$cond':[{'$ne':[label,'']},label,None]}
    coding={'$cond':[{'$eq':[{'$type':value},'object']},{k:{'$ifNull':[value+'.'+k,None]} for k in IDENTITY_FIELDS},None]}
    first=True
    for stage in stages:
        if '$group' not in stage:continue
        stage['$group'].update({'__label_min':{'$min':label if first else '$__label_min'},
                               '__label_max':{'$max':label if first else '$__label_max'},
                               '__coding':{'$first':coding if first else '$__coding'}})
        first=False
    projection=stages[-1]['$project']
    projection.update({'group_label':{'$ifNull':['$__label_min',projection['group']]},'group_coding':'$__coding',
                       'group_label_source':{'$cond':[{'$ifNull':['$__label_min',False]},'recorded','identity']},
                       'group_label_variants':{'$ne':['$__label_min','$__label_max']}})
