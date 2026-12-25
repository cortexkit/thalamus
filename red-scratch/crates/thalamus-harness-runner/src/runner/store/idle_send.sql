-- Skip only receipts whose settled state is conclusive. The Delivered decoder checks
-- duplicate fields and validates an imported call's source module ID (call_carrier).
-- Check the object type before applying json_remove to avoid reparsing strings.
CASE
 WHEN json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL THEN 1
 WHEN json_extract(record,'$.state') IN ('retracted','superseded','expired') THEN 0
 WHEN json_extract(record,'$.state') IS NOT 'accepted' THEN 1
 WHEN json_type(record,'$.delivered') IS NOT 'object' THEN 1
 WHEN json_extract(record,'$.delivered.as') IN ('step','turn','unknown','not_sent')
  AND COALESCE(json_type(record,'$.delivered.ref'),'text')='text'
  AND COALESCE(json_type(record,'$.delivered.call_key'),'text')='text'
  AND json_remove(json_extract(record,'$.delivered'),'$.as','$.ref','$.call_key')='{}'
 THEN 0 ELSE 1 END = 1
