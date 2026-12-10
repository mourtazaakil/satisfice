---
name: data-incident-triage
description: Triage a data incident the way an experienced data engineer does. Use when an alert fires on a dataset (freshness, row count, failed job) and you must decide whether it is a real incident, where it started, and whom it impacts.
---

# Data incident triage

Experienced data engineers solve most incidents in a few looks. They do not read more than the incident needs:
they know where to look first, when to stop, and what to conclude. Follow the same three rules.

## 1. Search: where to look, in this order

1. **The alerted dataset, and only it.** Check its latest partition: did it land before its deadline, does it have
   about as many rows as the previous ones, did its last run succeed? If all three hold, check that as many of its
   rows changed since the previous partition as usually do: a table whose rows stopped changing is stale. Do not list
   the catalog. Do not query the whole platform.
2. **Upstream, one hop at a time, through anomalous datasets only.** If the alerted dataset is anomalous, check its
   direct inputs. Follow only the inputs that are anomalous too; a healthy input is a closed branch. If the alerted
   dataset is healthy, check everything upstream of it the same way before you stop, since a value can be wrong
   because an input is; if an input is anomalous, walk up from it.
3. **The root cause is the first anomalous dataset whose inputs are all healthy.** Only now read a log: the latest
   run of the root cause. Never read logs before the lineage pointed you to a run.
4. **Impact last, from the lineage.** Every dataset downstream of the root cause consumes the damaged data, whether
   or not its own checks fired. Report the high-criticality ones, with their owners.

## 2. Stop: when enough is enough

* **The alerted partition and everything upstream of it are on time, complete, changing as usual, and their runs
  succeeded: stop.** The alert is a false alarm. Explain which assertion fired and why the facts contradict it (an
  assertion evaluated before the deadline, for instance).
* **A job that succeeded proves nothing about the data.** "Succeeded" with 0 rows written is an incident.
* **Skip routine log lines**: deprecated configuration keys, tasks lost to preemption and retried, retried reads.
  Every run prints them.
* Do not re-check what an answer already told you. Do not look for a second root cause unless the first one does
  not explain every anomaly.

## 3. Decide: what to conclude

Conclude with:

* **Verdict**: incident or false alarm.
* **Root cause**: the dataset where it started, and the log line that explains it.
* **Impact**: the high-criticality datasets downstream, and their owners.
* **What you could not verify**, if anything. If the tools cannot answer a question the decision needs, escalate to
  a human instead of guessing.

Mitigation (rerunning, backfilling, notifying the partner) is a human decision: propose it, do not perform it.
