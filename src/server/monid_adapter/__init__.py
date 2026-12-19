"""The Monid adapter: one MCP tool, ``run_channel``, over Monid's REST API.

The egress relay dials it on loopback for the ``monid`` bundle. It holds no
key: the relay sends the deployment's Monid key as the bearer and the adapter
passes it on, so whoever reaches it can spend only a key they already hold.
The relay holds credits before a call and settles from the reply's
``cost_micro_usd``, which is why every outcome, failures included, comes back
as one structured result with that field.

Run it with ``python -m src.server.monid_adapter``. It keeps no state between
calls, so any number may run.
"""
