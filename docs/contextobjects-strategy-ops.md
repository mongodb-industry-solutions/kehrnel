# ContextObject strategy ops

The following shared ops are now available on context-capable strategies:

- `resolve_context_contract`
- `compile_con2l`
- `summarize_object_map`
- `negotiate_con2l`

They are currently wired into:


This lets HDL talk to the kernel through stable runtime verbs while each strategy keeps its own storage/query specifics.
