---
name: incident-decision
description: Turn the answers of the observability_* tools into the final incident verdict (incident or no_incident, root cause, impacted high-criticality datasets). Use on every data alert investigated with get_overview, get_root_cause, get_blast_radius, get_dataset_health, get_execution_log_analysis.
---

# From tool answers to a verdict

The tools find the anomalies. This skill says how to map their answers to the verdict, and when to stop.
Typical budget: 3 to 7 calls. Never call the same tool twice with the same arguments.

## What the tools see
- Health has dimensions: **completeness** (row count vs the median of earlier partitions, deviation > 20% is
  anomalous, otherwise normal), **content** (share of rows changed since the previous partition, halved or
  worse against its usual share: the table stopped changing, it is stale), **execution** (latest attempt failed,
  or *not run* because something upstream failed) and timeliness. Judge the data as it is now.
- A failed first attempt with a successful retry is **healthy**.
- Row counts do not show every kind of damage: a dataset can look normal in shape and still be wrong in values.
- dbt tests (`dbt_tests`) run right after each model is built. When a test fails, the models fed by that dataset
  are held back and show *not run*.

## Procedure
1. `get_overview` on the alerted dataset(s).
   - `problematic` is not empty -> step 2 on the alerted dataset.
   - `upstream_anomalies` -> step 2 on the nearest of them.
   - Only failed tests listed and no anomaly anywhere -> go to "Normal shape, suspect values".
   - STOP -> step 4.
2. `get_root_cause`. A root is an anomalous dataset with no anomalous input. Check its anomaly:
   - a failed run, a row count off the median, or a content anomaly -> this is the root cause.
   - only "not run" -> not a cause by itself: look at the direct inputs of that dataset with `get_overview`
     (layering: raw.<source> -> staging.<model> -> core.<fact|dim> -> mart.<model>).
   - several roots -> keep the ones on the alerted dataset's path whose anomaly explains the alert; mention the
     others in the explanation.
3. `get_execution_log_analysis` on the root's failed run (optional, once), to give the reason. Ignore
   `noise_ignored`. Then `get_blast_radius` on the root (critical_only = true).
4. **no_incident** when get_overview says STOP (or only `noise_ignored` log lines, or a retry that succeeded) and
   nothing else points to damage. A change in volumes or values that is consistent with its upstream source, with
   complete and valid data, is not an incident. Then root_cause null and impacted [].

## Normal shape, suspect values (the funnel finds no anomaly)
- Find the alerted dataset's direct inputs (layering above; check names in the alert and earlier answers). Call
  `get_overview` on them or `get_dataset_health(..., problematic_only=false)` (exact row_count vs median_row_count
  and run attempts). A wrong name comes back as `unresolved`. To check that X feeds Y, call
  `get_blast_radius(X, critical_only=false)`.
- Staging models are thin copies of their raw source: if the problem is visible at staging, the root is the raw
  source (`raw.<source>`).
- The root is the first dataset whose output is wrong while its inputs are right.
- When the inputs are exhausted and you still cannot tell, call `request_deeper_access` once, with what you
  checked and what you need to see. Then conclude from what you have.

## The JSON
- `root_cause`: the dataset found in step 2 or in the section above, in schema.table form. Never a not-run
  intermediate, and never the alerted dataset just because it alerted.
- `impacted`: the high-criticality datasets in `get_blast_radius(root)` (critical_only = true), all of them,
  EXCLUDING the root itself. Do not add datasets that are not in that list.
- `verdict`: "incident" as soon as a root cause is established. Otherwise "no_incident", with null and [].
- Stop once root, blast radius and verdict are settled. Do not look for more confirmation.
