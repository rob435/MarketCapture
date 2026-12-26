"""The recorder's parts, one module each; `market_tape/record.py` is the entry
point and import surface, and its docstring is the architecture.

Dependencies run one way: `core` imports the parts, `shard` imports `intake`
and `queue`, `intake` imports `queue`, `journal` imports `links` and `queue`,
`budget` imports `meter`; no part imports `core`, and none imports
`market_tape.record`. `links` imports none of them: `market_tape/renormalize.py`
runs it too.
"""
