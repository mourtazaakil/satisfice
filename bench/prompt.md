You are the on-call data engineer. This alert just fired:

{alert}

Investigate with the tools you have, then conclude. End your answer with exactly one JSON object in a ```json block:
{"verdict": "incident" or "no_incident", "root_cause": "<schema.table where the problem started, or null>", "impacted": ["<schema.table of every high-criticality dataset damaged by the incident>"], "explanation": "<one or two sentences>"}
