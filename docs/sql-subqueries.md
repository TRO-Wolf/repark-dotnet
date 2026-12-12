# Correlated WHERE subqueries

SQL can filter a relation with correlated `EXISTS`, `NOT EXISTS`, `IN`, `NOT IN`, and scalar aggregate comparisons. The planner lowers these forms to bounded joins and grouped reductions. It does not execute the inner query separately for every outer row.

```sql
SELECT o.order_id
FROM orders AS o
WHERE EXISTS (
    SELECT 1 FROM lines AS l
    WHERE l.order_id = o.order_id AND l.quantity > 0
)
AND o.total > (
    SELECT SUM(l.amount) FROM lines AS l
    WHERE l.order_id = o.order_id
)
ORDER BY o.order_id
```

Give each source a distinct alias and qualify outer references in the subquery. Equality keys may have different names and may contain several columns. Additional inner predicates can use the supported scalar expressions, including conjunctions and disjunctions, provided they reference only the inner input.

`EXISTS` and `NOT EXISTS` preserve outer duplicates and do not multiply them when several inner rows match. Null correlation keys never match. Positive `IN` is a semi join and keeps only definite matches. `NOT IN` also accounts for null members: a null member prevents a nonmatching value from passing, and a null outer value passes only when its correlated group is empty.

Scalar comparisons accept one expression built from aggregates and constants, such as `SUM(l.amount)`, `COUNT(*)`, or `2 * AVG(l.amount)`. Grouping uses the correlation keys. A missing group returns null for `SUM`, `AVG`, `MIN` and `MAX`, and zero for `COUNT`, including when count participates in arithmetic. Nullable aggregate arguments retain their normal null semantics. Ordinary join key type requirements apply; correlation does not introduce implicit casts.

Each query block supports one source. A derived table can wrap an existing join or grouped query before correlation. Table aliases and qualified references are supported for single-source blocks, including quoted identifiers. Qualified references across joined sources are rejected because this dialect does not retain per-source column ownership after `USING`.

Subqueries must be direct top-level `WHERE` conjuncts, optionally joined with `AND`. A scalar subquery must appear directly on one side of `=`, `<>`, `<`, `<=`, `>` or `>=`. Each inner subquery needs at least one qualified outer-to-inner equality key. Unqualified inner names resolve only against the inner schema; implicit lookup of an outer column is unsupported.

The planner rejects subqueries under `OR`, non-equality correlation, outer references in other inner predicates or selected expressions, nested correlated subqueries, scalar subqueries without an aggregate, and multiple inner keys mapped to the same outer key. Inner joins, `GROUP BY`, `HAVING`, ordering, limits and set operations must be placed in a separate uncorrelated derived table. `EXISTS` with aggregate selection and scalar `SELECT DISTINCT` are unsupported. Aliases may not shadow an outer alias.

The normal state-row, memory, spill and cancellation limits apply to the resulting joins and aggregates. `NOT IN` can read its inner relation more than once to distinguish matches, null members and empty groups. Source pinning and session view snapshots follow the ordinary query rules.
