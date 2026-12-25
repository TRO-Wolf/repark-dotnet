# RePark .NET Documentation

## Architecture & Engine
- [Architecture & source map](architecture.md)
- [December 21 audit](audit-2026-12-21.md) and [performance baseline](../tools/benchmarks/baseline-2026-12-21.md)
- [Delivery roadmap](roadmap.md) and [version numbers](roadmap.md#version-numbers)
- [Supported types](types.md)
- [Adaptive aggregation](adaptive-aggregation.md)
- [Join planning](join-planning.md) & [partitioned joins](partitioned-join.md)
- [Window functions](windows.md) & [SQL subqueries](sql-subqueries.md)
- [Native performance](native-performance.md) & [operations](operations.md)

## Apache Iceberg (v2 & v3, AWS Glue & S3 Tables)
- [Native .NET Iceberg guide](iceberg-dotnet.md)
- [Native Iceberg scan internals](iceberg-native.md)
- [Iceberg integration plan](iceberg-integration-plan.md)
- [Iceberg recovery](iceberg-recovery.md), [retained files](iceberg-retained-files.md) & [maintenance](iceberg-maintenance.md)
- [Iceberg production qualification](iceberg-production-qualification.md)
- [Live non-prod AWS Glue & S3 Tables qualification](aws-glue-s3tables-qualification.md)
- [Zero-PyIceberg dependency audit](iceberg-audit.md)

## Spark & Python Interfaces
- [Spark batch façade](spark-batch.md) & [Spark Iceberg guide](spark-iceberg.md)
- [Spark Connect](spark-connect.md) & [Spark integration plan](spark-integration-plan.md)
- [Query API audit](query-api-audit.md)
- [Snapshots](snapshots.md)

## Distributed Execution & CI
- [Distributed plans](distributed-plans.md), [jobs](jobs.md), [grouped shuffle](grouped-shuffle.md), [shuffle hash](shuffle-hash.md), [remote reducers](remote-reducers.md)
- [Cluster drill](cluster-drill.md) & [CI guide](ci.md)

## Historical Milestones
- [Waves 0.25–0.34](history/waves-025-034.md)
- [Waves 0.35–0.44](history/waves-035-044.md)
- [0.12 performance plan](history/performance-0.12.md)
- [Iceberg selective merge experiment](history/iceberg-selective-merge.md)
