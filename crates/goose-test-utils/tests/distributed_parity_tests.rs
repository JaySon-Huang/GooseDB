// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::*;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_test_utils::write_tpch_parquet_and_iceberg;
use goose_vector::RowVector;
use goose_vector::Vector;

fn tcp_with_catalog(
    base: &SessionContext,
    workers: &TestWorkerCluster,
    count: usize,
) -> SessionContext {
    let config = base
        .config()
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses()[..count].to_vec(),
        });
    let mut ctx = SessionContext::with_config(config);
    for (name, source) in base.catalog() {
        ctx.register_table(name, source.clone());
    }
    ctx
}

#[test]
fn nullable_not_in_observes_empty_and_null_members_across_workers() {
    let dir = TestDir::new("nullable_membership");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
    ]));
    let keys = [
        ScalarValue::Int64(7),
        ScalarValue::Int64(7),
        ScalarValue::Int64(11),
        ScalarValue::Null(DataType::Int64),
    ];
    let ids = [0, 1, 2, 3].map(ScalarValue::Int64);
    let columns = [ids, keys]
        .map(|values| Arc::new(Vector::from_scalars(&DataType::Int64, &values).unwrap()));
    let batch = RowVector::new(schema.clone(), columns.into()).unwrap();
    // Place the only NULL in a separate file for both formats.
    let paths = (0..batch.num_rows)
        .map(|id| {
            let path = dir.join(format!("{id}.parquet"));
            write_parquet_file(&path, &schema, &[batch.slice(id, 1)], 1).unwrap();
            path
        })
        .collect::<Vec<_>>();
    let iceberg = dir.join("iceberg");
    goose_io::IcebergTableWriter::write_table(
        &iceberg,
        &schema,
        &[batch],
        Some(goose_io::PartitionConfig {
            source_col: "id".into(),
            partition_field_name: "split_id".into(),
            transform: goose_io::PartitionTransform::Identity,
        }),
        1,
        &[],
    )
    .unwrap();

    let config = ExecutionConfig {
        // Membership must see the entire build side even when cost-based
        // distribution would repartition the two sides by key.
        broadcast_threshold_bytes: 0,
        ..ExecutionConfig::default().with_num_drivers(1)
    };
    let workers = TestWorkerCluster::with_storage(4, &config, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(config);
    local.register_parquet("pq", paths).unwrap();
    local.register_iceberg("ice", &iceberg, None).unwrap();
    let two = tcp_with_catalog(&local, &workers, 2);
    let four = tcp_with_catalog(&local, &workers, 4);
    for (worker_count, ctx) in [(1, &local), (2, &two), (4, &four)] {
        for table in ["pq", "ice"] {
            for (condition, expected) in [
                ("id < 0", ["true", "true", "true", "true"]),
                ("id < 2", ["false", "false", "true", "NULL"]),
                ("id <> 2", ["false", "false", "NULL", "NULL"]),
                ("id = 3", ["NULL", "NULL", "NULL", "NULL"]),
            ] {
                let membership = format!("k NOT IN (SELECT k FROM {table} WHERE {condition})");
                let projected = format!("SELECT {membership} FROM {table} ORDER BY id");
                let filtered = format!("SELECT id FROM {table} WHERE {membership} ORDER BY id");
                let survivors = expected
                    .iter()
                    .enumerate()
                    .filter(|(_, mark)| **mark == "true")
                    .map(|(id, _)| vec![id.to_string()])
                    .collect::<Vec<_>>();
                assert_eq!(
                    collect_formatted(ctx, &projected),
                    expected.map(|mark| [mark]),
                    "{worker_count} workers: {projected}"
                );
                assert_eq!(
                    collect_formatted(ctx, &filtered),
                    survivors,
                    "{worker_count} workers: {filtered}"
                );
            }
        }
    }
}

#[test]
fn correlated_membership_partitions_by_domain_and_keeps_null_members() {
    use ScalarValue::Boolean;
    use ScalarValue::Null;
    use goose_exec::PhysicalPlan;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;

    let dir = TestDir::new("mark_domains");
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let files = |name: &str, rows: &[(Option<i64>, Option<i64>)]| {
        rows.iter()
            .enumerate()
            .map(|(i, &(g, v))| {
                let columns = [g, v].map(|value| {
                    let scalar = value.map_or(Null(DataType::Int64), ScalarValue::Int64);
                    Arc::new(Vector::from_scalars(&DataType::Int64, &[scalar]).unwrap())
                });
                let batch = RowVector::new(schema.clone(), columns.into()).unwrap();
                let path = dir.join(format!("{name}-{i}.parquet"));
                write_parquet_file(&path, &schema, &[batch], 1).unwrap();
                path
            })
            .collect::<Vec<_>>()
    };
    let probes = files(
        "probe",
        &[
            (Some(1), Some(7)),
            (Some(1), Some(7)),
            (Some(1), Some(8)),
            (Some(1), None),
            (Some(2), Some(8)),
            (Some(3), None),
            (None, Some(7)),
        ],
    );
    // The match and the NULL witness for g=1 are in separate scan splits.
    let members = files(
        "member",
        &[
            (Some(1), Some(7)),
            (Some(1), None),
            (Some(2), Some(9)),
            (None, Some(7)),
        ],
    );
    for threshold in [0, u64::MAX] {
        let config = ExecutionConfig {
            broadcast_threshold_bytes: threshold,
            aqe_broadcast_join_threshold_bytes: 0,
            ..ExecutionConfig::default().with_num_drivers(1)
        };
        let workers = TestWorkerCluster::with_storage(2, &config, &goose_io::io_storage_provider());
        let mut local = SessionContext::with_config(config);
        local.register_parquet("probes", probes.clone()).unwrap();
        local.register_parquet("members", members.clone()).unwrap();
        let tcp = tcp_with_catalog(&local, &workers, 2);
        let t = Some(true);
        let f = Some(false);
        for (correlation, hashable, expected_marks) in [
            ("i.g = o.g", true, [t, t, None, None, f, f, f]),
            ("i.g > o.g", false, [f, f, f, None, f, f, f]),
        ] {
            let sql = format!(
                "SELECT o.g, o.v, o.v IN (SELECT i.v FROM members i WHERE {correlation}) AS m
                           FROM probes o ORDER BY o.g NULLS LAST, o.v NULLS LAST"
            );
            let logical = local.query_logical_plan(&sql).unwrap();
            let expected = eval_oracle(&local.optimize_logical(&logical).unwrap(), &local).unwrap();
            let mut marks = 0;
            tcp.physical_query_plan(&logical)
                .unwrap()
                .visit(&mut |node| {
                    if let PhysicalPlan::HashJoin {
                        join_type: JoinType::LeftMarkIn,
                        left,
                        right,
                        on,
                        ..
                    } = node
                    {
                        marks += 1;
                        assert_eq!(on.len(), if hashable { 2 } else { 1 });
                        if hashable && threshold == 0 {
                            for (input, domain) in [(left, &on[0].0), (right, &on[0].1)] {
                                let PhysicalPlan::Exchange {
                                    partitioning: Partitioning::Hash(keys, 2),
                                    ..
                                } = input.as_ref()
                                else {
                                    panic!("expected a two-worker domain exchange, got {input:?}");
                                };
                                assert_eq!(keys.as_slice(), std::slice::from_ref(domain));
                            }
                        } else {
                            assert!(matches!(
                                right.as_ref(),
                                PhysicalPlan::Exchange {
                                    partitioning: Partitioning::Broadcast,
                                    ..
                                }
                            ));
                        }
                    }
                });
            assert_eq!(marks, 1);
            let result = tcp.fixture_query(&sql).unwrap();
            let actual =
                concat_batches_to_rows(Arc::new(result.schema()), &result.collect().unwrap())
                    .unwrap();
            assert_eq!(actual, expected);
            assert_eq!(
                actual.iter().map(|r| r[2].clone()).collect::<Vec<_>>(),
                expected_marks.map(|v| v.map_or(Null(DataType::Boolean), Boolean))
            );
        }
    }
}

#[test]
fn having_reads_both_contributions_after_spill_replay() {
    let dir = TestDir::new("having_spill");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(256)
        .with_memory_limit_bytes(Some(2 * 1024 * 1024));
    let ctx = SessionContext::with_config(config).with_spill_dir(dir.path());
    let sql = "SELECT range % 65537 AS k, SUM(range) AS s FROM range(131074)
               GROUP BY k HAVING SUM(range) >= 196609";
    let query = ctx.fixture_query(sql).unwrap();
    let (batches, profile) = query.collect_with_profile().unwrap();
    let rows = concat_batches_to_rows(Arc::new(query.schema()), &batches).unwrap();
    assert_eq!(format_rows(rows), [["65536", "196609"]]);
    let tree = profile.format_tree();
    assert!(tree.contains("[final groups]"), "{tree}");
    assert!(profile.aggregate_spilled_bytes() > 0, "{tree}");
}

#[test]
fn unpartitioned_window_keeps_peer_frames_across_parallel_merge_stripes() {
    let sql = "WITH events AS (SELECT range AS v, NULLIF(range % 17, 5) AS k FROM range(50003))
               SELECT COUNT(*), SUM(v * r), SUM(v * s) FROM
                 (SELECT v, DENSE_RANK() OVER (ORDER BY k DESC NULLS FIRST) AS r,
                         SUM(v) OVER (ORDER BY k DESC NULLS FIRST
                           RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s
                  FROM events) t";
    let run = |drivers| {
        let ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(257),
        );
        collect_formatted(&ctx, sql)
    };
    assert_eq!(run(1), run(6));
}

#[test]
fn unordered_numbering_preserves_both_dense_ordinals_and_observable_source_identity() {
    let one = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    let many = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_morsel_size(128)
            .with_batch_size(31),
    );
    for sql in [
        "SELECT SUM(rn), COUNT(*), MIN(rn), MAX(rn) FROM (SELECT ROW_NUMBER() OVER () AS rn FROM range(20000) WHERE range % 3 <> 0) t",
        "SELECT SUM(rn * value) FROM (SELECT ROW_NUMBER() OVER () AS rn, range AS value FROM range(20000) WHERE range % 3 <> 0) t",
        "SELECT COUNT(*), SUM(value) FROM (SELECT ROW_NUMBER() OVER () AS rn, range AS value FROM range(20000)) t WHERE rn % 5 = 0",
    ] {
        assert_eq!(
            collect_formatted(&one, sql),
            collect_formatted(&many, sql),
            "{sql}"
        );
    }
}

#[test]
fn scalar_oracle_checks_signed_arithmetic_and_null_logic() {
    let ctx = SessionContext::new();
    let sql = "SELECT CAST(-2 AS INT8) << CAST(1 AS INT8), CAST(7 AS UINT16) & CAST(3 AS UINT16),
                      TRY_CAST('bad' AS INTEGER), FALSE AND CAST(NULL AS BOOLEAN),
                      CAST(5 AS INTEGER) NOT BETWEEN CAST(NULL AS INTEGER) AND CAST(4 AS INTEGER)";
    let frame = ctx.fixture_query(sql).unwrap();
    let rows = eval_oracle(frame.logical_plan(), &ctx).unwrap();
    let actual =
        concat_batches_to_rows(Arc::new(frame.schema()), &frame.collect().unwrap()).unwrap();
    assert_eq!(rows, actual);
    assert_eq!(
        rows,
        vec![vec![
            ScalarValue::Int64(-4),
            ScalarValue::UInt16(3),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(true),
        ]]
    );
    let frame = ctx
        .fixture_query(
            "SELECT v + CAST(1 AS BIGINT) FROM (VALUES (CAST(9223372036854775807 AS BIGINT))) t(v)",
        )
        .unwrap();
    let err = eval_oracle(frame.logical_plan(), &ctx).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn test_differential_oracle_local_distributed_parquet_iceberg_equivalence() {
    let dir = TestDir::new("diff_oracle");
    let paths = write_tpch_parquet_and_iceberg(&dir, 5_000, 1_000).unwrap();

    let reg_parquet = |ctx: &mut SessionContext| {
        ctx.register_parquet("lineitem", vec![paths.lineitem_parquet.clone()])
            .unwrap();
        ctx.register_parquet("orders", vec![paths.orders_parquet.clone()])
            .unwrap();
        ctx.register_parquet("customer", vec![paths.customer_parquet.clone()])
            .unwrap();
    };
    let reg_iceberg = |ctx: &mut SessionContext| {
        ctx.register_iceberg("lineitem", &paths.lineitem_iceberg, None)
            .unwrap();
        ctx.register_iceberg("orders", &paths.orders_iceberg, None)
            .unwrap();
        ctx.register_iceberg("customer", &paths.customer_iceberg, None)
            .unwrap();
    };

    let mut ctx_1t = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    reg_parquet(&mut ctx_1t);

    let mut ctx_8t = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(8)
            .with_batch_size(31)
            .with_morsel_size(512),
    );
    reg_parquet(&mut ctx_8t);

    let mut ctx_ice = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(4));
    reg_iceberg(&mut ctx_ice);

    let mut ctx_inproc = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
    );
    reg_iceberg(&mut ctx_inproc);

    let worker_cfg = ExecutionConfig::default().with_num_drivers(2);
    let workers = TestWorkerCluster::with_storage(2, &worker_cfg, &goose_io::io_storage_provider());
    let mut ctx_tcp = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: workers.addresses(),
            }),
    );
    reg_iceberg(&mut ctx_tcp);

    let queries = [
        // Q6: High-selectivity filter + pruning + global agg
        "SELECT SUM(l_extendedprice * l_discount) AS revenue, COUNT(*) AS cnt
         FROM lineitem
         WHERE l_shipdate >= DATE '1994-01-01'
           AND l_shipdate < DATE '1995-01-01'
           AND l_discount BETWEEN 0.05 AND 0.07
           AND l_quantity < 24",
        // Q1: Multi-key grouped agg with AVG/MIN/MAX/SUM/COUNT
        "SELECT l_returnflag, l_linestatus,
                SUM(l_quantity) AS sum_qty,
                SUM(l_extendedprice * (1.0 - l_discount)) AS sum_disc_price,
                AVG(l_quantity) AS avg_qty,
                MIN(l_discount) AS min_disc,
                MAX(l_discount) AS max_disc,
                COUNT(*) AS cnt
         FROM lineitem
         WHERE l_shipdate <= DATE '1998-09-02'
         GROUP BY l_returnflag, l_linestatus
         ORDER BY l_returnflag, l_linestatus",
        // Q3: 3-way join + filter + group by + TopN
        "SELECT l.l_orderkey,
                SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS revenue,
                o.o_orderdate,
                o.o_shippriority
         FROM customer c
         JOIN orders o ON c.c_custkey = o.o_custkey
         JOIN lineitem l ON l.l_orderkey = o.o_orderkey
         WHERE c.c_mktsegment = 'BUILDING'
           AND o.o_orderdate < DATE '1995-03-15'
           AND l.l_shipdate > DATE '1995-03-15'
         GROUP BY l.l_orderkey, o.o_orderdate, o.o_shippriority
         ORDER BY revenue DESC, o.o_orderdate ASC
         LIMIT 10",
        // Decimal wire values, distinct sums and multi-column variance partial states.
        "SELECT o_orderstatus, SUM(DISTINCT CAST(o_shippriority AS DECIMAL(12,2))), AVG(DISTINCT o_custkey), STDDEV_SAMP(o_custkey) FROM orders GROUP BY o_orderstatus",
        "SELECT STDDEV_SAMP(o_custkey), AVG(CAST(o_shippriority AS DECIMAL(10,3))), SUM(CAST(o_custkey AS DECIMAL(18,4))) FROM orders",
        "SELECT o_orderstatus, COUNT(*) FROM orders GROUP BY o_orderstatus ORDER BY SUM(o_custkey) DESC",
        "SELECT l.l_orderkey, o.o_orderkey FROM lineitem l FULL OUTER JOIN orders o ON CAST(l.l_orderkey AS DECIMAL(14,2))=CAST(o.o_orderkey AS DECIMAL(15,3)) AND o.o_shippriority=1",
        "SELECT CAST(o_shippriority AS DECIMAL(10,2)) FROM orders INTERSECT ALL SELECT CAST(l_quantity AS DECIMAL(10,2)) FROM lineitem",
        "SELECT o_shippriority FROM orders UNION SELECT o_shippriority FROM orders",
        "SELECT l.l_orderkey, o.o_orderkey FROM lineitem l JOIN orders o ON CAST(l.l_orderkey AS DECIMAL(14,2))=o.o_orderkey",
        "SELECT o_custkey FROM orders EXCEPT ALL SELECT c_custkey FROM customer",
        "WITH c(k, name) AS (SELECT c_custkey,c_mktsegment FROM customer) SELECT SUBSTR(name,1,2), CONCAT('x',NULL,name), ROUND(CAST(k AS DECIMAL(10,1)),0), NULLIF(k,1) FROM c WHERE name LIKE '%U%' AND (k,1) IN ((1,1),(2,1),(3,1))",
        "SELECT o_orderkey, DATEADD(month,1,o_orderdate), o_orderdate - INTERVAL 1 DAY, EXTRACT(MONTH FROM o_orderdate), EXTRACT(DAY FROM o_orderdate), o_orderstatus || o_orderstatus FROM orders ORDER BY o_orderkey LIMIT 10",
        "WITH l AS (SELECT o_orderkey AS k, o_shippriority AS v FROM orders WHERE o_orderkey<8), r(x,y) AS (VALUES (1,2),(2,NULL),(4,4)) SELECT k, v IN (SELECT y FROM r WHERE x=k), v NOT IN (SELECT y FROM r), EXISTS(SELECT 1 FROM r WHERE x=k AND y<>v), (SELECT MAX(y) FROM r WHERE x=k), (SELECT COUNT(*)+2 FROM r WHERE x=k) FROM l ORDER BY k",
        "WITH r(x) AS (VALUES (2),(4),(NULL)) SELECT CASE WHEN EXISTS(SELECT 1 FROM r WHERE x IN (SELECT 4)) THEN (SELECT COUNT(*) FROM r) ELSE 0 END",
        "SELECT COUNT(*),COUNT(DISTINCT o_custkey) FROM orders WHERE o_orderkey<0 GROUP BY GROUPING SETS ((),(),(),(),(),(),(),())",
        // Default totals must appear once across the two hash-exchange owners,
        // even when the partial workers see no rows or all real keys are NULL.
        "SELECT o_orderstatus,o_shippriority,GROUPING(o_orderstatus,o_shippriority),GROUPING(o_shippriority,o_orderstatus),COUNT(*),SUM(o_custkey) FROM orders GROUP BY CUBE(o_orderstatus,o_shippriority)",
        "SELECT COUNT(*),COUNT(DISTINCT o_custkey),SUM(o_custkey),AVG(o_custkey),MIN(o_orderkey),MAX(o_orderkey) FROM orders WHERE o_orderkey<0 GROUP BY ROLLUP(o_shippriority)",
        "SELECT GROUPING(o_orderstatus,o_shippriority),COUNT(*),SUM(o_custkey) FROM orders WHERE o_orderkey<0 GROUP BY CUBE(o_orderstatus,o_shippriority)",
        "SELECT COUNT(*),SUM(o_custkey) FROM orders WHERE o_orderkey<0 GROUP BY GROUPING SETS ((),())",
        "SELECT COUNT(*) FROM orders WHERE o_orderkey<0 GROUP BY GROUPING SETS ((o_orderstatus))",
        "SELECT COUNT(*) FROM orders WHERE o_orderkey<0 GROUP BY () HAVING COUNT(*)=0",
        "SELECT COUNT(*) FROM orders WHERE o_orderkey<0 GROUP BY ROLLUP(o_orderstatus) HAVING COUNT(*)>0",
        "SELECT o_orderstatus,o_shippriority,GROUPING(o_orderstatus,o_shippriority),COUNT(*) FROM orders GROUP BY o_orderstatus,ROLLUP(o_shippriority)",
        "SELECT o_orderstatus,COUNT(*) FROM orders GROUP BY GROUPING SETS ((o_orderstatus),(o_orderstatus),(),())",
        "SELECT a,GROUPING(a),COUNT(*) FROM (SELECT NULLIF(o_shippriority,0) AS a FROM orders) t GROUP BY ROLLUP(a)",
        "SELECT o_orderstatus AS status, COUNT(*) AS n, RANK() OVER (PARTITION BY GROUPING(o_orderstatus) ORDER BY COUNT(*) DESC) AS r FROM orders GROUP BY ROLLUP(o_orderstatus) HAVING GROUPING(o_orderstatus)=1 OR COUNT(*)>1 ORDER BY GROUPING(o_orderstatus)+n,r,status",
        // Multiple physical window stages over hash-partitioned and gathered rows.
        "SELECT o_orderkey, COUNT(*) OVER (), SUM(CAST(o_custkey AS DECIMAL(16,2))) OVER (PARTITION BY o_orderstatus ORDER BY o_orderkey ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING), DENSE_RANK() OVER (PARTITION BY o_orderstatus ORDER BY o_shippriority DESC) FROM orders WHERE o_orderkey<100",
        "SELECT * FROM (SELECT o_orderkey, RANK() OVER (PARTITION BY o_orderstatus ORDER BY o_shippriority) AS r FROM orders) x WHERE r<=3",
        "SELECT o_orderstatus, AVG(SUM(o_custkey)) OVER (), ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC,o_orderstatus) FROM orders GROUP BY o_orderstatus HAVING COUNT(*)>1",
        "SELECT o_orderkey, SUM(o_custkey) OVER (PARTITION BY o_orderstatus ORDER BY o_shippriority RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM orders WHERE o_orderkey<80",
        // Left outer join with left-side filter and post-join right-side filter
        "SELECT o.o_orderstatus, COUNT(*) AS cnt
         FROM orders o
         LEFT JOIN customer c ON o.o_custkey = c.c_custkey
         WHERE o.o_shippriority >= 1
         GROUP BY o.o_orderstatus
         ORDER BY o.o_orderstatus",
    ];

    for sql in queries {
        compare_with_oracle(
            &ctx_1t,
            &[&ctx_1t, &ctx_8t, &ctx_ice, &ctx_inproc, &ctx_tcp],
            sql,
        )
        .unwrap();
    }

    // Direct IR can give the two operands and their output three distinct sets of names.
    // SQL binding normally aligns the labels before either pruning or exchange planning.
    for ctx in [&ctx_1t, &ctx_inproc, &ctx_tcp] {
        let left = ctx
            .fixture_query("SELECT o_custkey AS left_key FROM orders")
            .unwrap();
        let right = ctx
            .fixture_query("SELECT c_custkey AS right_key FROM customer")
            .unwrap();
        let field = left.schema().fields[0].clone().with_name("set_key");
        let plan = goose_ir::LogicalPlan::SetOperation {
            inputs: vec![left.logical_plan().clone(), right.logical_plan().clone()],
            op: goose_ir::SetOp::Intersect,
            all: true,
            schema: Schema::new(vec![field]),
        };
        let actual = ctx
            .execute_logical_plan(goose_dataframe::context::StatementPlan::standalone(plan))
            .map(|(batches, _)| batches)
            .unwrap();
        let rows = actual
            .iter()
            .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
            .collect();
        let expected = collect_formatted(
            &ctx_1t,
            "SELECT o_custkey FROM orders INTERSECT ALL SELECT c_custkey FROM customer",
        );
        assert!(!expected.is_empty());
        assert_eq!(normalize_rows(rows), expected);
    }

    // Verify Q6 actually pruned row groups on Parquet and files on Iceberg!
    let (_, prof_pq) = ctx_8t
        .fixture_query(queries[0])
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let (_, prof_ice) = ctx_ice
        .fixture_query(queries[0])
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert!(
        prof_pq.aggregate_pruned_row_groups() > 0,
        "Expected Parquet row-group pruning on Q6"
    );
    assert!(
        prof_ice.aggregate_pruned_files() > 0,
        "Expected Iceberg partition/bounds file pruning on Q6"
    );
}

#[test]
fn shared_cte_reads_once_per_query_locally_and_on_two_workers() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::IoMorsel;
    use goose_io::MemoryTableSource;
    use goose_io::ScanPlanStats;
    use goose_io::TableSource;
    use goose_ir::Expr;
    struct CountReads {
        inner: MemoryTableSource,
        reads: AtomicUsize,
    }
    impl TableSource for CountReads {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn encode_stage_source(
            &self,
            _filters: &[Expr],
        ) -> exn::Result<Option<Vec<u8>>, goose_io::IoError> {
            Ok(Some(Vec::new()))
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            p: Option<&[usize]>,
            f: &[Expr],
            n: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
            self.inner.plan_morsels(p, f, n)
        }
        fn read_morsel(
            &self,
            m: &IoMorsel,
            n: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.read_morsel(m, n)
        }
    }
    struct CountReadsStorage(Arc<CountReads>);
    impl goose_vector::SinkRuntime for CountReadsStorage {
        fn new_run_id(&self) -> String {
            String::new()
        }
        fn staging_dir_for(&self, _target_path: &str, _run_id: &str) -> std::path::PathBuf {
            std::path::PathBuf::new()
        }
        fn validate_run_id(&self, _run_id: &str) -> exn::Result<(), goose_io::IoError> {
            Ok(())
        }
        fn cleanup_staging_dir(&self, _staging_dir: &std::path::Path) {}
        fn open_driver_writer(
            &self,
            _spec: &goose_ir::SinkSpec,
            _input_schema: &Schema,
            _staging_dir: &std::path::Path,
            _worker_id: usize,
            _driver_id: usize,
        ) -> exn::Result<Box<dyn goose_vector::SinkDriverWriter>, goose_io::IoError> {
            exn::bail!(goose_io::IoError::internal("unsupported"))
        }
        fn commit_sink_local(
            &self,
            _spec: &goose_ir::SinkSpec,
            _input_schema: &Schema,
            _staged_outcomes: &[Vec<u8>],
        ) -> exn::Result<goose_vector::SinkCommitInfo, goose_io::IoError> {
            exn::bail!(goose_io::IoError::internal("unsupported"))
        }
        fn commit_sink_distributed(
            &self,
            _spec: &goose_ir::SinkSpec,
            _input_schema: &Schema,
            _staging_dir: &std::path::Path,
            _worker_outcomes: &[(usize, Vec<u8>)],
        ) -> exn::Result<goose_vector::SinkCommitInfo, goose_io::IoError> {
            exn::bail!(goose_io::IoError::internal("unsupported"))
        }
        fn encode_worker_outcomes(
            &self,
            _staged_outcomes: &[Vec<u8>],
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            exn::bail!(goose_io::IoError::internal("unsupported"))
        }
    }
    impl goose_vector::WorkerStorageProvider for CountReadsStorage {
        fn decode_stage_source(
            &self,
            _name: &str,
            _schema: &Schema,
            _payload: &[u8],
            _credentials: Vec<goose_vector::WireGrantEntry>,
        ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
            Ok(Arc::clone(&self.0) as Arc<dyn TableSource>)
        }
        fn execute_compaction_task_json(
            &self,
            _task_json: &[u8],
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            exn::bail!(goose_io::IoError::internal("unsupported"))
        }
    }
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &[1i64, 1, 2, 3].map(ScalarValue::Int64))
                .unwrap(),
        )],
    )
    .unwrap();
    let table = Arc::new(CountReads {
        inner: MemoryTableSource::new("numbers", schema, vec![batch]),
        reads: AtomicUsize::new(0),
    });
    let config = ExecutionConfig::default().with_num_drivers(2);
    let mut local = SessionContext::with_config(config.clone());
    local.register_table("numbers", table.clone());
    let correlated = "WITH outer_rows AS (SELECT k FROM numbers)
        SELECT o.k,(SELECT COUNT(*) FROM (VALUES (1),(2)) inner_rows(v) WHERE v<o.k)
        FROM outer_rows o ORDER BY o.k";
    let storage: Arc<dyn goose_vector::WorkerStorageProvider> =
        Arc::new(CountReadsStorage(Arc::clone(&table)));
    let workers = TestWorkerCluster::with_storage(2, &config, &storage);
    let mut tcp =
        SessionContext::with_config(config.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses()[..2].to_vec(),
        }));
    tcp.register_table("numbers", table.clone());
    let expected = [["1", "0"], ["1", "0"], ["2", "1"], ["3", "2"]];
    for (ctx, distributed) in [(&local, false), (&tcp, true)] {
        let previous = table.reads.load(Ordering::Relaxed);
        let query = ctx.fixture_query(correlated).unwrap();
        let (batches, profile) = query.collect_with_profile().unwrap();
        let rows = concat_batches_to_rows(Arc::new(query.schema()), &batches).unwrap();
        assert_eq!(format_rows(rows), expected);
        assert_eq!(
            table.reads.load(Ordering::Relaxed) - previous,
            1,
            "domain and original rows must observe the same scan"
        );
        if distributed {
            for addr in workers.addresses() {
                assert!(
                    profile
                        .stage_telemetry
                        .iter()
                        .flat_map(|s| &s.worker_samples)
                        .any(|sample| sample.worker_addr == addr),
                    "missing execution sample for {addr}"
                );
            }
            let plan = query.physical_plan().unwrap();
            let mut producers = std::collections::BTreeSet::new();
            let mut readers = std::collections::BTreeMap::new();
            plan.visit(&mut |node| match node {
                goose_exec::PhysicalPlan::WithCtes { ctes, .. } => {
                    producers.extend(ctes.iter().map(|cte| cte.id));
                }
                goose_exec::PhysicalPlan::CteRef { id, .. } => {
                    *readers.entry(*id).or_insert(0usize) += 1;
                }
                _ => {}
            });
            assert!(
                producers
                    .iter()
                    .any(|id| readers.get(id).copied().unwrap_or(0) >= 2),
                "expected the outer rows and binding domain to read the same producer: {plan:?}"
            );
        }
    }
    let single = tcp_with_catalog(&local, &workers, 1);
    let sql = "WITH c AS (SELECT k,COUNT(*) n FROM numbers GROUP BY k) SELECT k FROM c WHERE n=2 UNION ALL SELECT k FROM c WHERE n=1";
    let before = table.reads.load(Ordering::Relaxed);
    let (batches, profile) = single
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 3);
    assert_eq!(table.reads.load(Ordering::Relaxed) - before, 1);
    assert!(profile.exchange_profiles.is_empty());
    assert_eq!(profile.stage_telemetry.len(), 1);
    for ctx in [&local, &tcp] {
        let sql = "WITH c AS (SELECT k,COUNT(*) n FROM numbers GROUP BY k) SELECT k FROM c WHERE n=2 UNION ALL SELECT k FROM c WHERE n=1";
        for _ in 0..2 {
            let previous = table.reads.load(Ordering::Relaxed);
            assert_eq!(
                collect_formatted(ctx, sql),
                vec![vec!["1"], vec!["2"], vec!["3"]]
            );
            assert_eq!(table.reads.load(Ordering::Relaxed) - previous, 1);
        }
        let implicit = "SELECT k FROM (SELECT k,COUNT(*) n FROM numbers GROUP BY k) x WHERE n=2 UNION ALL SELECT k FROM (SELECT k,COUNT(*) n FROM numbers GROUP BY k) y WHERE n=1";
        assert!(
            ctx.fixture_query(implicit)
                .unwrap()
                .optimized_plan()
                .unwrap()
                .display_tree()
                .contains("CTE ")
        );
        let previous = table.reads.load(Ordering::Relaxed);
        assert_eq!(
            collect_formatted(ctx, implicit),
            vec![vec!["1"], vec!["2"], vec!["3"]]
        );
        assert_eq!(table.reads.load(Ordering::Relaxed) - previous, 1);
        let text = ctx
            .fixture_query("WITH c AS (SELECT k FROM numbers) SELECT k FROM c WHERE k>1")
            .unwrap()
            .optimized_plan()
            .unwrap()
            .display_tree();
        assert!(!text.contains("CTE "));
        assert!(text.contains("filters="));
        let err = ctx
            .fixture_query("SELECT (SELECT k FROM numbers)")
            .unwrap()
            .collect()
            .unwrap_err();
        assert!(
            err.message
                .contains("Scalar subquery returned more than one row"),
            "{err}"
        );
    }
}

#[test]
fn optimizer_reductions_keep_bags_nulls_and_scalar_errors_on_two_workers() {
    let config = ExecutionConfig::default().with_num_drivers(2);
    let mut local = SessionContext::with_config(config.clone());
    let types = [DataType::Int64, DataType::Decimal(12, 2)];
    for (table, n) in [("f", 5120), ("d", 10)] {
        let schema = Schema::new(vec![
            Field::new(format!("{table}k"), types[0].clone(), true),
            Field::new(format!("{table}v"), types[1].clone(), true),
            Field::new(format!("{table}_date"), DataType::Date32, true),
            Field::new(format!("{table}_wide"), DataType::Decimal(38, 0), false),
        ]);
        let vals = (0..n)
            .map(|i| {
                if i % 5 == 0 {
                    ScalarValue::Null(types[0].clone())
                } else {
                    ScalarValue::Int64((i % 7) as i64)
                }
            })
            .collect::<Vec<_>>();
        let amounts = (0..n)
            .map(|i| {
                if i % 3 == 0 {
                    ScalarValue::Null(types[1].clone())
                } else {
                    ScalarValue::Decimal128((i % 5) as i128, 12, 2)
                }
            })
            .collect::<Vec<_>>();
        let days = (0..n)
            .map(|i| {
                if i % 4 == 0 {
                    ScalarValue::Null(DataType::Date32)
                } else {
                    ScalarValue::Date32((i % 7 - 3) * 1_000_000)
                }
            })
            .collect::<Vec<_>>();
        // Key 5 occurs only on the fact side. Its partial sum exceeds 38 digits.
        let wide: Vec<_> = vals
            .iter()
            .map(|k| {
                let v = if *k == ScalarValue::Int64(5) {
                    10i128.pow(38) - 1
                } else {
                    1
                };
                ScalarValue::Decimal128(v, 38, 0)
            })
            .collect();
        let batch = row_batch(&schema, &[vals, amounts, days, wide]);
        local.register_memory(table, schema, vec![batch]);
    }
    let workers = TestWorkerCluster::start(2, &config);
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let queries = [
        "WITH c AS (SELECT fk,fv FROM f) SELECT fk FROM c WHERE fk=1 UNION ALL SELECT fk FROM c WHERE fk=2",
        "WITH c AS (SELECT fk,fv FROM f) SELECT COUNT(*) FROM c UNION ALL SELECT COUNT(*) FROM c WHERE fk=1",
        "SELECT dk,fv FROM d LEFT JOIN f ON dk=fk WHERE fk IS NULL",
        "SELECT fk,dk FROM f LEFT JOIN d ON fk=dk WHERE fk IN (4,5)",
        "SELECT DISTINCT a.dk FROM d a JOIN d b ON a.dk=b.dk AND a.dv<>b.dv",
        "SELECT COUNT(*) FROM d WHERE dk IN (SELECT fk FROM f)",
        "SELECT COUNT(*) FROM d WHERE NOT EXISTS (SELECT 1 FROM f WHERE fk=dk AND fv<>dv)",
        "SELECT dk FROM d WHERE dk=(SELECT DISTINCT fk FROM f WHERE fk=2)",
        "SELECT dv,SUM(fv),COUNT(*),COUNT(fv),AVG(fv),MIN(fv),MAX(fv) FROM f JOIN d ON fk=dk GROUP BY dv",
        "SELECT fk,fv,COUNT(*),AVG(fv) FROM f GROUP BY ROLLUP(fk,fv)",
        "SELECT fk,fv,COUNT(*),AVG(fv) FROM f WHERE fk<0 GROUP BY ROLLUP(fk,fv)",
        "SELECT dk FROM d WHERE dk=(SELECT DISTINCT fk FROM f WHERE fk=-1)",
        "SELECT dk FROM d WHERE dk=(SELECT DISTINCT fk FROM f WHERE fk IS NULL)",
        "SELECT dk,fv FROM d LEFT JOIN f ON dk=fk WHERE fv IS NULL AND dk=2",
        "SELECT COUNT(*) FROM d a JOIN d b ON a.dk=b.dk AND a.dv<>b.dv",
        "SELECT COUNT(*) FROM d WHERE NOT EXISTS (SELECT 1 FROM f WHERE f_date=d_date AND fv<>dv)",
        "SELECT dv,SUM(CASE WHEN fv IS NULL THEN CAST(0 AS DECIMAL(38,2)) ELSE CAST(fv AS DECIMAL(38,2)) END),COUNT(*),AVG(fv) FROM f JOIN d ON fk=dk GROUP BY dv",
        "WITH c AS (SELECT fk k,fv v,1 t FROM f UNION ALL SELECT dk,dv,2 FROM d) SELECT k FROM c WHERE (t=1 AND k=2) OR (t=2 AND v IS NULL) UNION ALL SELECT k FROM c WHERE t=2 AND k=1",
    ];
    for sql in queries {
        compare_with_oracle(&local, &[&local, &tcp], sql).unwrap();
    }
    // Exercise the planner through SQL and both execution modes. Compare bags
    // with the row interpreter on the bound input, before applying the rewrites.
    for sql in [
        "SELECT DISTINCT a.dk,a.d_date FROM d a JOIN d b ON a.dk=b.dk AND a.d_date=b.d_date AND a.dv<b.dv",
        "SELECT DISTINCT a.dk,b.dv,a.dv FROM d a JOIN d b ON a.dk=b.dk AND a.dv>b.dv",
        "SELECT x,y,z FROM (SELECT COUNT(*) AS x FROM f JOIN d ON fk=dk WHERE NOT (dv+0.01>0.04)) p CROSS JOIN (SELECT dk AS y FROM d) q CROSS JOIN (SELECT SUM(fv) AS z FROM f JOIN d ON fk=dk WHERE dv IS NULL) r",
        "WITH c AS (SELECT dk AS k,dv FROM d) SELECT x FROM (SELECT k AS x FROM c WHERE k>0) q WHERE NOT(x=3) UNION ALL SELECT k FROM c WHERE k IS NULL",
        "SELECT fk,dk FROM f RIGHT JOIN (SELECT dk FROM d WHERE dk IS NOT NULL) b ON fk=dk WHERE dk=1",
        "SELECT v,r,s FROM (SELECT dv AS v,DENSE_RANK() OVER(ORDER BY dv NULLS FIRST) AS r,SUM(dk) OVER(ORDER BY dv NULLS FIRST) AS s FROM d) a WHERE r BETWEEN 1 AND 3",
        "SELECT v,r,s FROM (SELECT dv AS v,RANK() OVER(ORDER BY dv NULLS FIRST) AS r,SUM(dk) OVER(ORDER BY dv NULLS FIRST ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS s FROM d) a WHERE r IN (1,3)",
        "SELECT k FROM (SELECT a.dk AS k,b.dv+0.01 AS payload FROM d a JOIN d b ON a.dk=b.dk) q WHERE NOT EXISTS (SELECT 1 FROM f WHERE f.fk=q.k)",
    ] {
        compare_with_oracle(&local, &[&local, &tcp], sql).unwrap();
    }
    let cte = local
        .fixture_query(queries.last().unwrap())
        .unwrap()
        .optimized_plan()
        .unwrap();
    assert_eq!(
        *cte.clone()
            .try_map_plan(|logical| local.optimizer().optimize_with_stats(logical, Some(&local)))
            .unwrap(),
        *cte
    );
    let explain = |i: usize| local.fixture_query(queries[i]).unwrap().explain().unwrap();
    assert!(explain(2).contains("Join (LeftAnti)"));
    assert!(!explain(13).contains("Join (LeftAnti)"));
    assert!(explain(4).contains("MIN("));
    assert!(!explain(14).contains("MIN("));
    assert!(explain(8).contains("HashAggExec (Partial): keys=[fk]"));
    assert!(explain(16).contains("HashAggExec (Partial): keys=[fk]"));
    let grouping = explain(9);
    assert!(grouping.find("ExpandExec").unwrap() < grouping.find("HashAggExec (Partial)").unwrap());
    assert!(
        local
            .fixture_query(queries[15])
            .unwrap()
            .explain_analyze()
            .unwrap()
            .contains("build scan filtered=true")
    );
    let plan = local
        .fixture_query(queries[0])
        .unwrap()
        .optimized_plan()
        .unwrap();
    assert_eq!(
        *plan
            .clone()
            .try_map_plan(|logical| local.optimizer().optimize_with_stats(logical, Some(&local)))
            .unwrap(),
        *plan
    );
    assert!(plan.display_tree().contains("projection=[fk]"));
    let dims = "SELECT group_a,group_b,SUM(fv) FROM (SELECT x.dv+0.01 AS group_a,y.d_date AS group_b,f.fv FROM f JOIN d x ON f.fk=x.dk JOIN d y ON f.fk=y.dk) q GROUP BY group_a,group_b";
    let explanation = local.fixture_query(dims).unwrap().explain().unwrap();
    assert!(
        explanation.contains("HashAggExec (Partial)"),
        "{explanation}"
    );
    compare_with_oracle(&local, &[&local, &tcp], dims).unwrap();
    // Both dimensions are selective here. Keep the partial above their filters,
    // even if reordering collects them into a single dimension-side join.
    let filtered_dims = "SELECT x.dv,y.d_date,SUM(f.fv) FROM f
        JOIN d x ON f.fk=x.dk JOIN d y ON f.fk=y.dk
        WHERE x.dv IS NOT NULL AND y.d_date IS NOT NULL GROUP BY x.dv,y.d_date";
    let frame = local.fixture_query(filtered_dims).unwrap();
    let explanation = frame.explain().unwrap();
    assert!(
        !explanation.contains("HashAggExec (Partial): keys=[fk]"),
        "{explanation}"
    );
    compare_with_oracle(&local, &[&local, &tcp], filtered_dims).unwrap();
    let union = "SELECT COUNT(*) FROM (SELECT fk AS k FROM f UNION ALL SELECT dk AS other FROM d) u JOIN (SELECT dk AS selected FROM d WHERE dv IS NULL) pick ON u.k=pick.selected";
    let profile = local
        .fixture_query(union)
        .unwrap()
        .explain_analyze()
        .unwrap();
    for name in [
        "MorselScanExec (f) [runtime filters: fk exact",
        "MorselScanExec (d) [runtime filters: dk exact",
    ] {
        assert!(profile.contains(name), "{profile}");
    }
    compare_with_oracle(&local, &[&local, &tcp], union).unwrap();
    // DISTINCT suppresses duplicate branches (including NULL), but an enclosing
    // UNION ALL must retain duplicates from each operand.
    for sql in [
        "SELECT fk k FROM f UNION SELECT dk FROM d UNION SELECT fk FROM f",
        "SELECT fk k FROM f UNION SELECT dk FROM d UNION ALL SELECT fk FROM f",
        "SELECT DISTINCT k FROM (SELECT DISTINCT fk k FROM f UNION ALL SELECT dk FROM d) x",
        "SELECT k FROM (SELECT fk k FROM f GROUP BY fk UNION ALL SELECT dk FROM d) x GROUP BY k",
    ] {
        compare_with_oracle(&local, &[&local, &tcp], sql).unwrap();
    }
    let cancellation = "SELECT SUM(x),AVG(x) FROM (SELECT f_wide x FROM f WHERE fk=5 UNION ALL SELECT -f_wide x FROM f WHERE fk=5) s";
    for ctx in [&local, &tcp] {
        assert_eq!(
            collect_formatted(ctx, cancellation),
            normalize_rows(vec![vec![
                ScalarValue::Decimal128(0, 38, 0),
                ScalarValue::Float64(0.)
            ]])
        );
    }
    let wide_join = "SELECT dv,SUM(f_wide),COUNT(*) FROM f JOIN d ON fk=dk GROUP BY dv";
    assert!(
        local
            .fixture_query(wide_join)
            .unwrap()
            .explain()
            .unwrap()
            .contains("HashAggExec (Partial): keys=[fk]")
    );
    for ctx in [&local, &tcp] {
        let rows = collect_formatted(ctx, wide_join);
        assert!(!rows.is_empty());
        assert!(rows.iter().all(|r| r[1] == r[2]));
        assert!(
            ctx.fixture_query("SELECT SUM(f_wide) FROM f")
                .unwrap()
                .collect()
                .unwrap_err()
                .message
                .contains("overflow")
        );
        assert!(
            ctx.fixture_query("SELECT fk,fv,SUM(f_wide) FROM f GROUP BY ROLLUP(fk,fv)")
                .unwrap()
                .collect()
                .unwrap_err()
                .message
                .contains("overflow")
        );
        let err = ctx
            .fixture_query("SELECT dk FROM d WHERE dk=(SELECT fk FROM f WHERE fk=2)")
            .unwrap()
            .collect()
            .unwrap_err();
        assert!(err.message.contains("more than one row"), "{err}");
    }
}

#[test]
fn decimal_scans_windows_rollups_and_join_reductions_match_on_two_workers() {
    let config = ExecutionConfig::default().with_num_drivers(2);
    let mut oracle = SessionContext::with_config(config.clone());
    let mut local = SessionContext::with_config(config.clone());
    let dir = TestDir::new("decimal_rollup");
    let types = [
        DataType::Int32,
        DataType::Int64,
        DataType::Decimal(6, 2),
        DataType::Decimal(14, 2),
        DataType::Decimal(38, 2),
    ];
    let names = ["id", "k", "small_amt", "medium_amt", "large_amt"];
    let schema = Schema::new(
        names
            .iter()
            .zip(&types)
            .map(|(&name, ty)| Field::new(name, ty.clone(), true))
            .collect(),
    );
    let cols = types
        .iter()
        .enumerate()
        .map(|(pos, ty)| {
            let values = (0..97)
                .map(|i| {
                    if pos > 0 && i % (pos + 3) == 0 {
                        return ScalarValue::Null(ty.clone());
                    }
                    match ty {
                        DataType::Int32 => ScalarValue::Int32(i as i32),
                        DataType::Int64 => ScalarValue::Int64((i % 11) as i64),
                        DataType::Decimal(p, s) => {
                            ScalarValue::Decimal128(((i % 13) as i128 - 6) * 25, *p, *s)
                        }
                        _ => unreachable!(),
                    }
                })
                .collect::<Vec<_>>();
            Arc::new(Vector::from_scalars(ty, &values).unwrap())
        })
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), cols).unwrap();
    let paths = (0..2)
        .map(|i| {
            let path = dir.join(format!("part-{i}.parquet"));
            let rows = (i..batch.num_rows)
                .step_by(2)
                .map(|r| r as u32)
                .collect::<Vec<_>>();
            write_parquet_file(&path, &schema, &[batch.take(&rows)], 17).unwrap();
            path
        })
        .collect();
    oracle.register_memory("t", schema, vec![batch]);
    local.register_parquet("t", paths).unwrap();
    let workers = TestWorkerCluster::with_storage(4, &config, &goose_io::io_storage_provider());
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let four = tcp_with_catalog(&local, &workers, 4);
    let rollup = "SELECT k,small_amt,GROUPING(k,small_amt) AS gid,SUM(large_amt) AS total,COUNT(*) AS n,AVG(medium_amt) AS av,MIN(small_amt) AS lo,MAX(large_amt) AS hi FROM t";
    let mut queries=vec![
        "SELECT id,large_amt FROM t WHERE small_amt BETWEEN -0.75 AND 1.00 AND medium_amt IN (0.25,-0.50)".to_owned(),
        "SELECT k,COUNT(DISTINCT CAST(k AS INT)),COUNT(DISTINCT k),COUNT(DISTINCT medium_amt) FROM t GROUP BY k".to_owned(),
        "SELECT id, RANK() OVER(PARTITION BY k ORDER BY medium_amt DESC NULLS FIRST), DENSE_RANK() OVER(PARTITION BY k ORDER BY medium_amt DESC NULLS FIRST), SUM(large_amt) OVER(PARTITION BY k ORDER BY medium_amt DESC NULLS FIRST) FROM t".to_owned(),
        "SELECT id, ROW_NUMBER() OVER(PARTITION BY k ORDER BY id), AVG(medium_amt) OVER(PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING), MIN(small_amt) OVER(PARTITION BY k ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING), COUNT(k) OVER(PARTITION BY k ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t".to_owned(),
        "SELECT a.id,b.id FROM t a LEFT JOIN t b ON a.id=b.k WHERE b.medium_amt>0.01".to_owned(),
        "SELECT a.id,b.id FROM t a FULL JOIN t b ON a.id=b.k WHERE a.k IS NULL OR b.medium_amt>0.01".to_owned(),
        "SELECT a.id,b.id FROM t a FULL JOIN t b ON a.id=b.k INNER JOIN t c ON c.id=b.id WHERE c.id<7".to_owned(),
    ];
    for sql in [
        "SELECT x,y,z FROM (SELECT COUNT(*) x FROM t WHERE k IS NULL) a CROSS JOIN (SELECT COUNT(DISTINCT small_amt) y,SUM(1/id) z FROM t WHERE id>0) b",
        "SELECT x,y,z FROM (SELECT COUNT(*) x FROM t WHERE id<0) a CROSS JOIN (SELECT COUNT(DISTINCT small_amt) y,SUM(1/id) z FROM t WHERE id<0) b",
        "SELECT a.c,b.c FROM (SELECT COUNT(*) c FROM t WHERE id<3) a CROSS JOIN (SELECT COUNT(*) c FROM t WHERE id>8) b",
        "SELECT id,small_amt,medium_amt,large_amt,r FROM (SELECT t.*,RANK() OVER (PARTITION BY k ORDER BY small_amt) r FROM t) q WHERE r<=1",
        "SELECT x FROM (SELECT k x FROM t UNION ALL SELECT CAST(id AS BIGINT) z FROM t) u JOIN (SELECT k kk FROM t WHERE id<3) d ON x=kk",
        "SELECT id,small_amt FROM t WHERE small_amt IS NULL OR (large_amt IS NOT NULL AND k IS NULL)",
    ] {
        queries.push(sql.into());
    }
    let fused = "SELECT x,y FROM (SELECT COUNT(*) x FROM t WHERE id<3) a CROSS JOIN (SELECT COUNT(DISTINCT k) y FROM t WHERE id>3) b";
    assert_eq!(
        local
            .fixture_query(fused)
            .unwrap()
            .optimized_plan()
            .unwrap()
            .display_tree()
            .matches("TableScan: t")
            .count(),
        1
    );
    queries.push(fused.into());
    for filter in ["", " WHERE id<0"] {
        let sql = format!("{rollup}{filter} GROUP BY ROLLUP(k,small_amt)");
        assert!(
            local
                .fixture_query(&sql)
                .unwrap()
                .explain()
                .unwrap()
                .contains("HashAggExec (Rollup)")
        );
        for ctx in [&tcp, &four] {
            let tree = ctx.fixture_query(&sql).unwrap().explain().unwrap();
            assert!(
                tree.contains("HashAggExec (RollupPartial)")
                    && tree.contains("ShuffleExchangeExec: Hash")
                    && !tree.contains("ShuffleExchangeExec: Single"),
                "{tree}"
            );
            assert_eq!(
                collect_formatted(ctx, &sql),
                collect_formatted(&local, &sql)
            );
        }
        queries.push(format!(
            "SELECT gid,n FROM ({sql}) u UNION ALL SELECT gid,n FROM ({sql}) v"
        ));
        queries.push(sql);
        let short = format!(
            "SELECT k,GROUPING(k),COUNT(*),SUM(large_amt) FROM t{filter} GROUP BY ROLLUP(k)"
        );
        assert!(
            local
                .fixture_query(&short)
                .unwrap()
                .explain()
                .unwrap()
                .contains("HashAggExec (Rollup)")
        );
        queries.push(short);
    }
    for exists in ["EXISTS", "NOT EXISTS"] {
        queries.push(format!("SELECT kept.x,dim.z FROM (SELECT a.id x FROM t a WHERE {exists}(SELECT 1 FROM t b WHERE a.id=b.k AND a.small_amt<>b.medium_amt)) kept JOIN (SELECT c.k z FROM t c WHERE c.id<8) dim ON kept.x=dim.z"));
    }
    for sql in queries {
        compare_with_oracle(&oracle, &[&local, &tcp], &sql).unwrap();
    }
    let deviation = "SELECT k,GROUPING(k),STDDEV_SAMP(id),AVG(id),AVG(medium_amt),SUM(large_amt) FROM t WHERE id<=2 GROUP BY ROLLUP(k)";
    assert!(
        local
            .fixture_query(deviation)
            .unwrap()
            .explain()
            .unwrap()
            .contains("HashAggExec (Rollup)")
    );
    compare_with_oracle(&oracle, &[&local, &tcp, &four], deviation).unwrap();
    for ctx in [&local, &tcp] {
        let rows = collect_formatted(
            ctx,
            "SELECT SUM(NULL) OVER(), AVG(NULL) OVER(), COUNT(NULL) OVER() FROM t",
        );
        assert_eq!(rows, vec![vec!["NULL", "NULL", "0"]; 97]);
    }
}

#[test]
fn typed_groups_frames_cases_and_membership_match_on_two_workers() {
    use DataType::*;
    let config = ExecutionConfig::default().with_num_drivers(2);
    let mut local = SessionContext::with_config(config.clone());
    let fields = [
        ("id", Int32),
        ("k", Int32),
        ("flag", Boolean),
        ("day", Date32),
        ("ts", TimestampMicros),
        ("name", Utf8),
        ("single_val", Float32),
        ("double_val", Float64),
        ("amt", Decimal(38, 0)),
    ];
    let schema = Schema::new(
        fields
            .iter()
            .map(|(n, t)| Field::new(*n, t.clone(), true))
            .collect(),
    );
    let mut batches = vec![];
    for pass in 0..3 {
        let cols = fields
            .iter()
            .enumerate()
            .map(|(c, (_, t))| {
                let vals = (0..5003)
                    .map(|k| {
                        let id = pass * 5003 + k;
                        if c >= 2 && id % 23 == 0 {
                            return ScalarValue::Null(t.clone());
                        }
                        match c {
                            0 => ScalarValue::Int32(id),
                            1 => ScalarValue::Int32(k),
                            2 => ScalarValue::Boolean(k % 2 == 0),
                            3 => ScalarValue::Date32(k % 5 - 2),
                            4 => ScalarValue::TimestampMicros(i64::from(k % 7 - 3)),
                            5 => ScalarValue::Utf8(
                                ["longer than an inline string", "second", ""][k as usize % 3]
                                    .into(),
                            ),
                            6 => ScalarValue::Float32(
                                [0., -0., f32::NAN, f32::from_bits(0x7f800001), -1.]
                                    [id as usize % 5],
                            ),
                            7 => ScalarValue::Float64(
                                [0., -0., f64::NAN, f64::from_bits(0x7ff0000000000001), -1.]
                                    [id as usize % 5],
                            ),
                            _ => ScalarValue::Decimal128(
                                [1, -1, 1, -1][id as usize % 4] * (10i128.pow(38) - 1),
                                38,
                                0,
                            ),
                        }
                    })
                    .collect::<Vec<_>>();
                Arc::new(Vector::from_scalars(t, &vals).unwrap())
            })
            .collect();
        batches.push(RowVector::new(Arc::new(schema.clone()), cols).unwrap());
    }
    local.register_memory(
        "dim",
        schema.clone(),
        vec![batches[0].take(&[1, 4, 11, 23])],
    );
    local.register_memory("facts", schema, batches);
    let workers = TestWorkerCluster::start(2, &config);
    let tcp = tcp_with_catalog(&local, &workers, 2);
    for sql in [
        "SELECT k,day,COUNT(*) FROM facts GROUP BY k,day",
        "SELECT k,ts,flag,COUNT(*) FROM facts GROUP BY k,ts,flag",
        "SELECT flag,COUNT(DISTINCT name),COUNT(DISTINCT flag),COUNT(DISTINCT single_val),COUNT(DISTINCT double_val) FROM facts GROUP BY flag",
        "SELECT id, MIN(name) OVER(ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING), MAX(day) OVER(ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), MIN(flag) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING), MAX(k) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM dim",
        "SELECT id,CASE k WHEN 1 THEN name WHEN 4 THEN 'four' ELSE 'other' END,CASE WHEN k=1 THEN 0 WHEN k<>4 THEN 1 DIV (k-4) ELSE k END FROM dim",
        "SELECT id, k / 2, k DIV 2, CAST(k AS DECIMAL(10,2)) / 2 FROM dim",
        "SELECT d.id FROM dim d WHERE EXISTS(SELECT 1 FROM facts f WHERE f.name=d.name AND f.ts=d.ts)",
        "SELECT d.id FROM dim d WHERE NOT EXISTS(SELECT 1 FROM facts f WHERE f.name=d.name AND f.ts=d.ts)",
    ] {
        compare_with_oracle(&local, &[&local, &tcp], sql).unwrap();
    }
    let sql = "SELECT SUM(amt) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM facts WHERE id BETWEEN 1 AND 5 ORDER BY id";
    let max = (10i128.pow(38) - 1).to_string();
    let mut expected = vec![vec![format!("-{max}")]];
    expected.extend(vec![vec!["0".to_string()]; 4]);
    expected.sort();
    for ctx in [&local, &tcp] {
        assert_eq!(collect_formatted(ctx, sql), expected);
    }
}

#[test]
fn grouped_approx_distinct_preserves_explicit_precision_over_tcp_and_raw_spill() {
    let dir = TestDir::new("approx_distinct_precision");
    let schema = Arc::new(Schema::new(vec![
        Field::new("bucket", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let cardinality = 12_000i64;
    let buckets = (0..4 * cardinality)
        .map(|row| ScalarValue::Int64(row % 4))
        .collect::<Vec<_>>();
    let values = (0..4 * cardinality)
        .map(|row| ScalarValue::Int64(row / 4))
        .collect::<Vec<_>>();
    let columns = [&buckets, &values]
        .map(|values| Arc::new(Vector::from_scalars(&DataType::Int64, values).unwrap()));
    let batch = RowVector::new(schema.clone(), columns.into()).unwrap();
    let rows_per_file = batch.num_rows / 2;
    let paths = (0..2)
        .map(|split| {
            let path = dir.join(format!("values-{split}.parquet"));
            let batch = batch.slice(split * rows_per_file, rows_per_file);
            write_parquet_file(&path, &schema, &[batch], 512).unwrap();
            path
        })
        .collect::<Vec<_>>();

    let config = ExecutionConfig::default().with_num_drivers(1);
    let mut local = SessionContext::with_config(config.clone());
    local.register_parquet("t", paths.clone()).unwrap();
    let agg = "SELECT bucket, APPROX_DISTINCT(value, 0.0040625) FROM t GROUP BY bucket";
    let expected = collect_formatted(&local, agg);
    assert_eq!(expected.len(), 4);
    for row in &expected {
        let estimate = row[1].parse::<i64>().unwrap();
        assert!((estimate - cardinality).abs() <= cardinality / 50);
    }

    let workers = TestWorkerCluster::with_storage(2, &config, &goose_io::io_storage_provider());
    let mut tcp = SessionContext::with_config(config.clone().with_execution_mode(
        ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses(),
        },
    ));
    tcp.register_parquet("t", paths.clone()).unwrap();
    let frame = tcp.fixture_query(agg).unwrap();
    assert!(frame.explain().unwrap().contains("HashAggExec (Partial)"));
    let actual = collect_formatted(&tcp, agg);
    assert_eq!(actual.len(), expected.len());
    for (tcp_row, local_row) in actual.iter().zip(&expected) {
        assert_eq!(tcp_row[0], local_row[0]);
        let estimate = tcp_row[1].parse::<i64>().unwrap();
        assert!((estimate - cardinality).abs() <= cardinality / 50);
    }

    // Overlapping distinct values and filtered samples must merge exactly across scan drivers.
    let mixed_parallel = "SELECT bucket, COUNT(DISTINCT value % 37),
                                  MEDIAN(value) FILTER (WHERE value % 3 = 1)
                           FROM t GROUP BY bucket";
    let mut parallel = SessionContext::with_config(
        config
            .clone()
            .with_num_drivers(4)
            .with_memory_limit_bytes(Some(32 * 1024 * 1024)),
    )
    .with_spill_dir(dir.join("roomy"));
    parallel.register_parquet("t", paths.clone()).unwrap();
    let frame = parallel.fixture_query(mixed_parallel).unwrap();
    let (batches, profile) = frame.collect_with_profile().unwrap();
    assert_eq!(profile.aggregate_spilled_bytes(), 0);
    let rows = concat_batches_to_rows(Arc::new(frame.schema()), &batches).unwrap();
    assert_eq!(
        normalize_rows(rows),
        collect_formatted(&local, mixed_parallel)
    );

    let mut spilled = SessionContext::with_config(config.with_memory_limit_bytes(Some(512 * 1024)))
        .with_spill_dir(dir.join("spill"));
    spilled.register_parquet("t", paths).unwrap();
    let mixed = "SELECT bucket, APPROX_DISTINCT(value, 0.0040625), COUNT(DISTINCT value)
                 FROM t GROUP BY bucket";
    let frame = spilled.fixture_query(mixed).unwrap();
    let (batches, profile) = frame.collect_with_profile().unwrap();
    assert!(profile.aggregate_spilled_bytes() > 0);
    let rows = concat_batches_to_rows(Arc::new(frame.schema()), &batches).unwrap();
    let actual = normalize_rows(rows);
    let expected = expected
        .into_iter()
        .map(|mut row| {
            row.push(cardinality.to_string());
            row
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

#[test]
fn decimal_distinct_sum_cancels_across_files_workers_and_spill() {
    let dir = TestDir::new("distinct_decimal_sum");
    let ty = DataType::Decimal(38, 0);
    let schema = Arc::new(Schema::new(vec![Field::new("v", ty.clone(), true)]));
    let max = 10i128.pow(38) - 1;
    let mut paths = Vec::new();
    for (index, sign) in [1, 1, -1, -1].into_iter().enumerate() {
        // Each sign occurs in two files. A subtotal of just two adjacent coefficients
        // exceeds i128, but all positive and negative coefficients ultimately cancel.
        let mut values = (0..8192)
            .map(|i| ScalarValue::Decimal128(sign * (max - i), 38, 0))
            .collect::<Vec<_>>();
        values.push(ScalarValue::Decimal128(1, 38, 0));
        values.push(ScalarValue::Null(ty.clone()));
        let vector = Vector::from_scalars(&ty, &values).unwrap();
        let batch = RowVector::new(schema.clone(), vec![Arc::new(vector)]).unwrap();
        let path = dir.join(format!("part-{index}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 512).unwrap();
        paths.push(path);
    }

    let config = ExecutionConfig::default().with_num_drivers(2);
    let workers = TestWorkerCluster::with_storage(2, &config, &goose_io::io_storage_provider());
    let tcp = config
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses(),
        });
    let spill = config.clone().with_memory_limit_bytes(Some(512 * 1024));
    for (cfg, expect_spill) in [
        (config, false),
        (tcp.clone(), false),
        (tcp, false),
        (spill, true),
    ] {
        let mut ctx = SessionContext::with_config(cfg).with_spill_dir(dir.join("scratch"));
        ctx.register_parquet("t", paths.clone()).unwrap();
        let query = ctx
            .fixture_query(
                "SELECT SUM(DISTINCT v), SUM(v) FROM t GROUP BY v IS NULL ORDER BY v IS NULL",
            )
            .unwrap();
        let (batches, profile) = query.collect_with_profile().unwrap();
        let rows = concat_batches_to_rows(Arc::new(query.schema()), &batches).unwrap();
        let null = ScalarValue::Null(ty.clone());
        assert_eq!(
            rows,
            [
                vec![
                    ScalarValue::Decimal128(1, 38, 0),
                    ScalarValue::Decimal128(4, 38, 0)
                ],
                vec![null.clone(), null],
            ]
        );
        if expect_spill {
            assert!(
                profile.aggregate_spilled_bytes() > 0,
                "{}",
                profile.format_tree()
            );
        }
        paths.reverse();
    }
}

#[test]
fn distributed_rollup_finalizes_wide_decimal_only_after_merging_workers() {
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut local = SessionContext::with_config(cfg.clone());
    let decimal = DataType::Decimal(38, 0);
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", decimal.clone(), false),
    ]);
    let max = 10i128.pow(38) - 1;
    // Each key in an input batch has a signed sum beyond i128, but all output groups cancel.
    let batches = [1, -1, 1, -1]
        .into_iter()
        .map(|sign| {
            let keys = [
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(1),
                ScalarValue::Int64(1),
            ];
            let vals = vec![ScalarValue::Decimal128(sign * max, 38, 0); 4];
            row_batch(&schema, &[keys.to_vec(), vals])
        })
        .collect();
    local.register_memory("t", schema, batches);
    let workers = TestWorkerCluster::start(4, &cfg);
    let sql = "SELECT k,GROUPING(k),SUM(v),AVG(v),COUNT(*) FROM t GROUP BY ROLLUP(k)";
    let good = collect_formatted(&local, sql);
    assert_eq!(good.len(), 3);
    let bad = "SELECT k,SUM(v) FROM t WHERE v>0 GROUP BY ROLLUP(k)";
    assert!(local.fixture_query(bad).unwrap().collect().is_err());
    for w in [2, 4] {
        let tcp = tcp_with_catalog(&local, &workers, w);
        assert!(
            tcp.fixture_query(sql)
                .unwrap()
                .explain()
                .unwrap()
                .contains("HashAggExec (RollupPartial)")
        );
        assert_eq!(collect_formatted(&tcp, sql), good);
        assert!(tcp.fixture_query(bad).unwrap().collect().is_err());
        assert_eq!(collect_formatted(&tcp, sql), good);
    }
}

#[test]
fn shared_distributed_sink_keeps_its_root_and_writes_all_shards() {
    let dir = TestDir::new("cte_inlining_distributed");
    let mut ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
    );
    let items = dir.join("items.parquet");
    let seed = format!(
        "COPY (SELECT * FROM (VALUES (1,10),(2,20),(3,30)) t(id,val)) TO '{}' (FORMAT PARQUET)",
        items.display()
    );
    SessionContext::new()
        .fixture_query(&seed)
        .unwrap()
        .collect()
        .unwrap();
    ctx.register_parquet("items", vec![items]).unwrap();
    let path = dir.join("copied.parquet");
    let copy = format!(
        "COPY (WITH c AS (SELECT id,val FROM items) SELECT * FROM c UNION ALL SELECT * FROM c) TO '{}' (FORMAT PARQUET)",
        path.display()
    );
    let frame = ctx.fixture_query(&copy).unwrap();
    assert!(matches!(
        *frame.optimized_plan().unwrap(),
        goose_ir::LogicalPlan::Sink { .. }
    ));
    frame.collect().unwrap();
    ctx.register_parquet("copied", vec![path]).unwrap();
    assert_eq!(
        collect_formatted(&ctx, "SELECT id, val FROM copied ORDER BY id"),
        [
            ["1", "10"],
            ["1", "10"],
            ["2", "20"],
            ["2", "20"],
            ["3", "30"],
            ["3", "30"]
        ]
    );
}

fn join_domain_catalog(cfg: ExecutionConfig) -> SessionContext {
    let mut local = SessionContext::with_config(cfg);
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let ints = |xs: Vec<i64>| xs.into_iter().map(ScalarValue::Int64).collect::<Vec<_>>();
    let mut dim = ints((0..32).collect());
    dim.extend([ScalarValue::Int64(2048), ScalarValue::Null(DataType::Int64)]);
    let dim_vals = ints((0..34).map(|v| i64::from(v == 1 || v >= 32)).collect());
    let dim = row_batch(&schema, &[dim, dim_vals]);
    let fact = row_batch(
        &schema,
        &[
            ints((0..16384).map(|v| v % 2048).collect()),
            ints((0..16384).map(|v| v % 2048).collect()),
        ],
    );
    local.register_memory("dim", schema.clone(), vec![dim]);
    local.register_memory("fact", schema, vec![fact]);
    local
}

#[test]
fn committed_groups_prune_partial_input_without_hiding_errors_or_unmatched_rows() {
    let cfg = ExecutionConfig {
        broadcast_threshold_bytes: 0,
        ..ExecutionConfig::default().with_num_drivers(2)
    };
    let local = join_domain_catalog(cfg.clone());
    let workers = TestWorkerCluster::start(2, &cfg);
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let sql = "SELECT d.k, g.m FROM dim d LEFT JOIN
        (SELECT k, MAX(v) AS m FROM fact GROUP BY k) g ON d.k=g.k
        WHERE d.v=1 ORDER BY d.k";
    let wanted = collect_formatted(&local, sql);
    let frame = tcp.fixture_query(sql).unwrap();
    let (batches, profile) = frame.collect_with_profile().unwrap();
    assert_eq!(
        format_rows(concat_batches_to_rows(Arc::new(frame.schema()), &batches).unwrap()),
        wanted
    );
    assert!(
        profile
            .exchange_profiles
            .values()
            .any(|n| n.operator.contains("HashAggExec (Partial)") && n.metrics.rows_in == 8),
        "{:?}",
        profile.exchange_profiles
    );
    let bad = sql.replace("MAX(v)", "MAX(1 / v)");
    assert!(tcp.fixture_query(&bad).unwrap().collect().is_err());
}

#[test]
fn committed_broadcast_filters_only_eligible_earlier_probe_stages() {
    use goose_exec::PhysicalPlan;
    use goose_ir::BinaryOp;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::TableScanSpec;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let local = join_domain_catalog(cfg.clone());
    let workers = TestWorkerCluster::start(2, &cfg);
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let schema = local.catalog()["fact"].schema().clone();
    let scan = |name| TableScanSpec::new(name, schema.clone());
    let dim = PhysicalPlan::Filter {
        predicate: binary(col("v"), BinaryOp::Eq, lit(1i64)),
        input: Box::new(PhysicalPlan::Scan { spec: scan("dim") }),
    };
    let exchanged = |input, partitioning| {
        Box::new(PhysicalPlan::Exchange {
            input: Box::new(input),
            partitioning,
        })
    };
    for (kind, wanted, scanned) in [
        (JoinType::LeftSemi, 8, 8),
        (JoinType::LeftAnti, 16376, 16384),
    ] {
        let plan = PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: exchanged(
                    PhysicalPlan::Scan { spec: scan("fact") },
                    Partitioning::RoundRobin(2),
                ),
                right: exchanged(dim.clone(), Partitioning::Broadcast),
                join_type: kind,
                on: vec![(col("k"), col("k"))],
                null_equals_null: vec![],
                filter: None,
                schema: schema.clone(),
                output_projection: None,
            }),
            partitioning: Partitioning::Single,
        };
        let (rows, profile) =
            goose_exec::Coordinator::execute(&plan, tcp.config(), tcp.catalog()).unwrap();
        assert_eq!(
            rows.iter().map(RowVector::active_rows).sum::<usize>(),
            wanted
        );
        assert!(
            profile
                .exchange_profiles
                .values()
                .any(|n| (n.operator.contains("ScanExec (fact)")
                    || n.children
                        .iter()
                        .any(|c| c.operator.contains("ScanExec (fact)")))
                    && n.metrics.rows_out == scanned),
            "{:?}",
            profile.exchange_profiles
        );
    }
}

#[test]
fn small_probe_prunes_nested_broadcast_build_without_losing_unmatched_rows() {
    use goose_exec::PhysicalPlan;
    use goose_ir::BinaryOp;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::TableScanSpec;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_target_stage_bytes_per_worker = 1024;
    let local = join_domain_catalog(cfg.clone());
    let workers = TestWorkerCluster::start(2, &cfg);
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let schema = local.catalog()["fact"].schema().clone();
    let scan = |name| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    };
    let exchange = |input, partitioning| {
        Box::new(PhysicalPlan::Exchange {
            input: Box::new(input),
            partitioning,
        })
    };
    let probe = PhysicalPlan::Filter {
        input: Box::new(scan("dim")),
        predicate: binary(col("v"), BinaryOp::Eq, lit(1i64)),
    };
    let build = exchange(scan("fact"), Partitioning::Hash(vec![col("k")], 2));
    let fallible_probe = PhysicalPlan::Project {
        input: Box::new(probe.clone()),
        exprs: vec![col("k"), binary(col("v"), BinaryOp::IntDiv, col("v"))],
        schema: schema.clone(),
    };
    for (kind, probe, expected, shuffled) in [
        (JoinType::LeftSemi, &probe, vec![vec!["1", "1"]], 8),
        (
            JoinType::LeftAnti,
            &probe,
            vec![vec!["2048", "1"], vec!["NULL", "1"]],
            8,
        ),
        (
            JoinType::LeftSemi,
            &fallible_probe,
            vec![vec!["1", "1"]],
            16384,
        ),
    ] {
        let plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(probe.clone()),
            right: exchange(*build.clone(), Partitioning::Broadcast),
            on: vec![(col("k"), col("k"))],
            null_equals_null: vec![],
            join_type: kind,
            filter: None,
            output_projection: None,
            schema: schema.clone(),
        };
        let (batches, profile) =
            goose_exec::Coordinator::execute(&plan, tcp.config(), tcp.catalog()).unwrap();
        let mut values =
            format_rows(concat_batches_to_rows(Arc::new(schema.clone()), &batches).unwrap());
        values.sort();
        assert_eq!(values, expected);
        assert!(
            profile
                .exchange_profiles
                .values()
                .any(|p| (p.operator.contains("ScanExec (fact)")
                    || p.children
                        .iter()
                        .any(|node| node.operator.contains("ScanExec (fact)")))
                    && p.metrics.rows_out == shuffled),
            "{:?}",
            profile.exchange_profiles
        );
    }
}

#[test]
fn reduced_partitioned_inputs_prune_the_peer_before_shuffle() {
    use goose_exec::PhysicalPlan;
    use goose_ir::BinaryOp;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::TableScanSpec;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_target_stage_bytes_per_worker = 1024;
    let mut local = join_domain_catalog(cfg.clone());
    let schema = local.catalog()["fact"].schema().clone();
    let keys: Vec<_> = (0..8192).map(ScalarValue::Int64).collect();
    local.register_memory(
        "peer",
        schema.clone(),
        vec![row_batch(&schema, &[keys.clone(), keys])],
    );
    local.register_memory(
        "keys",
        schema.clone(),
        vec![row_batch(
            &schema,
            &[
                vec![ScalarValue::Int64(100), ScalarValue::Int64(1025)],
                vec![ScalarValue::Int64(1), ScalarValue::Int64(1)],
            ],
        )],
    );
    let workers = TestWorkerCluster::start(2, &cfg);
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let scan = |name| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    };
    let hash = |p| PhysicalPlan::Exchange {
        input: Box::new(p),
        partitioning: Partitioning::Hash(vec![col("k")], 2),
    };
    let join = |left, right| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(left),
        right: Box::new(right),
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        output_projection: Some((vec![0], vec![1])),
        schema: schema.clone(),
    };
    for reduced_left in [true, false] {
        let reduced = PhysicalPlan::Filter {
            input: Box::new(hash(scan("dim"))),
            predicate: binary(col("v"), BinaryOp::Eq, lit(1i64)),
        };
        let target = hash(scan("fact"));
        let (left, right) = if reduced_left {
            (reduced, target)
        } else {
            (target, reduced)
        };
        let plan = join(left, right);
        for threshold in [0, 16 << 20] {
            let mut config = tcp.config().clone();
            config.aqe_broadcast_join_threshold_bytes = threshold;
            let (rows, profile) =
                goose_exec::Coordinator::execute(&plan, &config, tcp.catalog()).unwrap();
            let values = concat_batches_to_rows(Arc::new(schema.clone()), &rows).unwrap();
            assert_eq!(format_rows(values), vec![vec!["1", "1"]; 8]);
            // One stage scatters the dimension, one publishes its filtered keys.
            // Only the committed small broadcast can elide the fact exchange.
            assert_eq!(
                profile.exchange_profiles.len(),
                if reduced_left || threshold == 0 { 3 } else { 2 }
            );
        }
    }

    // The cold nested estimate is half the peer. Its required probe exchange
    // actually emits sixteen rows across just two peer keys.
    let dimension = PhysicalPlan::Filter {
        input: Box::new(scan("keys")),
        predicate: binary(col("v"), BinaryOp::Eq, lit(1i64)),
    };
    let nested = join(hash(scan("fact")), hash(dimension));
    let plan = join(hash(nested), hash(scan("peer")));
    let mut config = tcp.config().clone();
    config.aqe_broadcast_join_threshold_bytes = 0;
    let (rows, profile) = goose_exec::Coordinator::execute(&plan, &config, tcp.catalog()).unwrap();
    let values = format_rows(concat_batches_to_rows(Arc::new(schema), &rows).unwrap());
    assert_eq!(values.len(), 16);
    for key in ["100", "1025"] {
        assert_eq!(values.iter().filter(|row| **row == [key, key]).count(), 8);
    }
    assert!(
        profile
            .exchange_profiles
            .values()
            .any(|node| (node.operator.contains("ScanExec (peer)")
                || node
                    .children
                    .iter()
                    .any(|c| c.operator.contains("ScanExec (peer)")))
                && node.metrics.rows_out == 2),
        "{:?}",
        profile.exchange_profiles
    );
    assert_eq!(profile.exchange_profiles.len(), 4);
}

#[test]
fn committed_scan_membership_prunes_the_next_shuffle_on_a_different_key() {
    use goose_exec::PhysicalPlan;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::ScanKeySet;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    let mut local = join_domain_catalog(cfg.clone());
    let schema = local.catalog()["fact"].schema().clone();
    let dir = TestDir::new("committed_scan_membership");
    let path = dir.join("lookup.parquet");
    let keys = (0..16384).map(ScalarValue::Int64).collect();
    let values = (2..16386).map(ScalarValue::Int64).collect();
    write_parquet_file(&path, &schema, &[row_batch(&schema, &[keys, values])], 1024).unwrap();
    local.register_parquet("lookup", vec![path]).unwrap();
    let path = dir.join("fact.parquet");
    let keys: Vec<_> = (0..16384).map(|v| ScalarValue::Int64(v % 2048)).collect();
    write_parquet_file(
        &path,
        &schema,
        &[row_batch(&schema, &[keys.clone(), keys])],
        1024,
    )
    .unwrap();
    local.register_parquet("fact", vec![path]).unwrap();
    let workers = TestWorkerCluster::with_storage(2, &cfg, &goose_io::io_storage_provider());
    let tcp = tcp_with_catalog(&local, &workers, 2);
    let exchange = |spec, key| {
        Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan { spec }),
            partitioning: Partitioning::Hash(vec![col(key)], 2),
        })
    };
    let mut lookup = TableScanSpec::new("lookup", schema.clone());
    lookup.key_sets = vec![ScanKeySet {
        slot: 0,
        base: 0,
        max: 257,
        is_bloom: false,
        words: Arc::new(vec![2, 0, 0, 0, 2]),
    }];
    let join = |lookup| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: exchange(lookup, "v"),
        right: exchange(TableScanSpec::new("fact", schema.clone()), "k"),
        on: vec![(col("v"), col("k"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        output_projection: Some((vec![0, 1], vec![])),
        schema: schema.clone(),
    };
    let plan = join(lookup);
    let (batches, profile) =
        goose_exec::Coordinator::execute(&plan, tcp.config(), tcp.catalog()).unwrap();
    let mut rows = format_rows(concat_batches_to_rows(Arc::new(schema.clone()), &batches).unwrap());
    rows.sort();
    assert_eq!(
        rows,
        [vec![["1", "3"]; 8], vec![["257", "259"]; 8]].concat()
    );
    assert!(
        profile
            .exchange_profiles
            .values()
            .any(|p| (p.operator.contains("ScanExec (fact)")
                || p.children
                    .iter()
                    .any(|n| n.operator.contains("ScanExec (fact)")))
                && p.metrics.rows_out == 16),
        "{:?}",
        profile.exchange_profiles
    );
    let chain = |source| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(join(TableScanSpec::new("lookup", schema.clone()))),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(source),
            partitioning: Partitioning::Broadcast,
        }),
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        output_projection: Some((vec![0, 1], vec![])),
        schema: schema.clone(),
    };
    for (selected, count) in [(1i64, 8), (-1, 0)] {
        let chain = chain(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", schema.clone()),
            }),
            predicate: goose_ir::binary(col("k"), goose_ir::BinaryOp::Eq, goose_ir::lit(selected)),
        });
        let (batches, profile) =
            goose_exec::Coordinator::execute(&chain, tcp.config(), tcp.catalog()).unwrap();
        assert_eq!(
            batches.iter().map(RowVector::active_rows).sum::<usize>(),
            count
        );
        assert!(
            profile.exchange_profiles.values().any(|node| (node
                .operator
                .contains("ScanExec (fact)")
                || node
                    .children
                    .iter()
                    .any(|c| c.operator.contains("ScanExec (fact)")))
                && node.metrics.rows_out == count as u64),
            "{:?}",
            profile.exchange_profiles
        );
    }
    // The incoming range can also cover the entire probe. In that case the
    // conventional right build may fit broadcast and elide the probe exchange.
    let source = (0..4).fold(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("lookup", schema.clone()),
        },
        |input, _| PhysicalPlan::Filter {
            input: Box::new(input),
            predicate: goose_ir::binary(col("k"), goose_ir::BinaryOp::GtEq, goose_ir::lit(0i64)),
        },
    );
    let config = ExecutionConfig {
        aqe_broadcast_join_threshold_bytes: 16 << 20,
        ..tcp.config().clone()
    };
    let (rows, profile) =
        goose_exec::Coordinator::execute(&chain(source), &config, tcp.catalog()).unwrap();
    assert_eq!(
        rows.iter().map(RowVector::active_rows).sum::<usize>(),
        (2048 - 2) * 8
    );
    assert_eq!(
        profile.exchange_profiles.len(),
        2,
        "{:?}",
        profile.exchange_profiles
    );
}

#[test]
fn eight_worker_small_dim_broadcast_and_cross_stage_rf_match_four_workers() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    // Keep tiny dimension tables (region/nation) well inside broadcast while
    // customer/orders/lineitem hash-repartition just like SF100 Q05.
    cfg.broadcast_threshold_bytes = 1024;
    cfg.memory_limit_bytes = Some(1 << 30);

    let mut base = SessionContext::with_config(cfg.clone());

    let region_schema = Schema::new(vec![
        Field::new("r_regionkey", DataType::Int64, false),
        Field::new("r_name", DataType::Utf8, false),
    ]);
    let region_names = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];
    base.register_memory(
        "region",
        region_schema.clone(),
        vec![row_batch(
            &region_schema,
            &[
                (0..5).map(ScalarValue::Int64).collect(),
                region_names
                    .iter()
                    .map(|s| ScalarValue::Utf8((*s).to_owned()))
                    .collect(),
            ],
        )],
    );

    let nation_schema = Schema::new(vec![
        Field::new("n_nationkey", DataType::Int64, false),
        Field::new("n_regionkey", DataType::Int64, false),
        Field::new("n_name", DataType::Utf8, false),
    ]);
    base.register_memory(
        "nation",
        nation_schema.clone(),
        vec![row_batch(
            &nation_schema,
            &[
                (0..25).map(ScalarValue::Int64).collect(),
                (0..25).map(|i| ScalarValue::Int64(i % 5)).collect(),
                (0..25)
                    .map(|i| ScalarValue::Utf8(format!("NATION_{i:02}")))
                    .collect(),
            ],
        )],
    );

    let customer_schema = Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_nationkey", DataType::Int64, false),
    ]);
    base.register_memory(
        "customer",
        customer_schema.clone(),
        vec![row_batch(
            &customer_schema,
            &[
                (1..=1500).map(ScalarValue::Int64).collect(),
                (1..=1500).map(|i| ScalarValue::Int64(i % 25)).collect(),
            ],
        )],
    );

    let orders_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_custkey", DataType::Int64, false),
        Field::new("o_year", DataType::Int64, false),
    ]);
    base.register_memory(
        "orders",
        orders_schema.clone(),
        vec![row_batch(
            &orders_schema,
            &[
                (1..=3000).map(ScalarValue::Int64).collect(),
                (1..=3000)
                    .map(|i| ScalarValue::Int64((i % 1500) + 1))
                    .collect(),
                (1..=3000)
                    .map(|i| ScalarValue::Int64(1993 + (i % 4)))
                    .collect(),
            ],
        )],
    );

    let lineitem_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_price", DataType::Int64, false),
    ]);
    base.register_memory(
        "lineitem",
        lineitem_schema.clone(),
        vec![row_batch(
            &lineitem_schema,
            &[
                (0..12_000)
                    .map(|i| ScalarValue::Int64((i % 3000) + 1))
                    .collect(),
                (0..12_000)
                    .map(|i| ScalarValue::Int64(10 + (i % 7)))
                    .collect(),
            ],
        )],
    );

    let sql = "SELECT n.n_name, SUM(l.l_price) AS rev \
        FROM region r \
        JOIN nation n ON n.n_regionkey = r.r_regionkey \
        JOIN customer c ON c.c_nationkey = n.n_nationkey \
        JOIN orders o ON o.o_custkey = c.c_custkey \
        JOIN lineitem l ON l.l_orderkey = o.o_orderkey \
        WHERE r.r_name = 'ASIA' AND o.o_year >= 1994 \
        GROUP BY n.n_name \
        ORDER BY n.n_name";

    let (local_batches, _) = base
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let expected = format_rows(
        concat_batches_to_rows(Arc::clone(&local_batches[0].schema), &local_batches).unwrap(),
    );
    assert_eq!(expected.len(), 5);

    let find_lineitem_scan = |profile: &goose_exec::ExecutionProfile| -> Option<(String, u64)> {
        fn find_scan_op(node: &goose_exec::ExecutionProfileNode) -> Option<String> {
            if node.operator.contains("ScanExec (lineitem)") {
                return Some(node.operator.clone());
            }
            node.children.iter().find_map(find_scan_op)
        }
        // Check exchange stage root rows_out (post-RF) alongside the scan operator string.
        profile
            .exchange_profiles
            .values()
            .find_map(|stage| find_scan_op(stage).map(|op| (op, stage.metrics.rows_out)))
            .or_else(|| {
                profile
                    .root
                    .as_ref()
                    .and_then(|root| find_scan_op(root).map(|op| (op, root.metrics.rows_out)))
            })
    };

    let workers = TestWorkerCluster::start(8, &cfg);

    // 1. Default broadcast threshold: region/nation stay broadcast at both 4w and 8w, and lineitem
    //    receives l_orderkey RF scanning the exact same pruned rows.
    let mut scan_rows_by_width = Vec::new();
    for width in [4usize, 8usize] {
        let tcp = tcp_with_catalog(&base, &workers, width);
        let plan_tree = tcp
            .fixture_query(sql)
            .unwrap()
            .physical_plan()
            .unwrap()
            .display_tree();
        assert!(
            plan_tree.contains("ShuffleExchangeExec: Broadcast"),
            "expected Broadcast at {width}w:\n{plan_tree}"
        );
        let (batches, profile) = tcp
            .fixture_query(sql)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let actual = format_rows(
            concat_batches_to_rows(Arc::clone(&local_batches[0].schema), &batches).unwrap(),
        );
        assert_eq!(actual, expected, "result mismatch at {width}w");
        let (op, rows_out) = find_lineitem_scan(&profile).expect("lineitem scan in profile");
        assert!(
            op.contains("l_orderkey"),
            "expected l_orderkey RF on lineitem at {width}w, got: {op}"
        );
        assert!(
            rows_out < 10_000,
            "expected lineitem RF pruning at {width}w, got {rows_out} rows ({op})"
        );
        scan_rows_by_width.push(rows_out);
    }
    assert_eq!(
        scan_rows_by_width[0], scan_rows_by_width[1],
        "8w lineitem scan rows must match 4w: {scan_rows_by_width:?}"
    );

    // 2. Even with broadcast_threshold_bytes = 0 (extra hash shuffle stages on every join),
    //    l_orderkey RF still propagates across stages to lineitem at 8w.
    let mut no_bcast_cfg = base.config().clone();
    no_bcast_cfg.broadcast_threshold_bytes = 0;
    no_bcast_cfg = no_bcast_cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.addresses()[..8].to_vec(),
    });
    let mut no_bcast_tcp = SessionContext::with_config(no_bcast_cfg);
    for (name, source) in base.catalog() {
        no_bcast_tcp.register_table(name, source.clone());
    }
    let (batches, profile) = no_bcast_tcp
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual = format_rows(
        concat_batches_to_rows(Arc::clone(&local_batches[0].schema), &batches).unwrap(),
    );
    assert_eq!(actual, expected, "no-broadcast 8w result mismatch");
    let (op, rows_out) = find_lineitem_scan(&profile).expect("lineitem scan in no-bcast profile");
    assert!(
        op.contains("l_orderkey"),
        "expected l_orderkey RF across extra shuffle stages at 8w, got: {op}"
    );
    assert_eq!(
        rows_out, scan_rows_by_width[0],
        "lineitem RF across extra shuffle stages should match 4w rows"
    );
}

#[test]
fn eight_worker_filter_pool_keeps_wide_exact_key_range_without_halving() {
    use goose_exec::PhysicalPlan;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    cfg.memory_limit_bytes = Some(1 << 30);

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]);
    let mut base = SessionContext::with_config(cfg.clone());
    // 600,000 rows with `v IS NOT NULL` (0.95 selectivity => 570,000 estimated rows)
    // requests 262,144 words (2 MiB) for KeyRange, while only 2 rows actually pass
    // with keys spanning 1..=12_000_000 (187,501 words > 131,072 words = 1 MiB).
    // With a fixed 32 MiB filter_pool, 8 workers (copies=18) halved 2 MiB filters
    // to 1 MiB, forcing this range to degrade from exact to bloom.
    const BUILD_ROWS: usize = 600_000;
    let mut build_keys = vec![ScalarValue::Int64(500); BUILD_ROWS];
    let mut build_vals = vec![ScalarValue::Null(DataType::Int64); BUILD_ROWS];
    build_keys[0] = ScalarValue::Int64(1);
    build_vals[0] = ScalarValue::Int64(1);
    build_keys[1] = ScalarValue::Int64(12_000_000);
    build_vals[1] = ScalarValue::Int64(1);
    base.register_memory(
        "build",
        schema.clone(),
        vec![row_batch(&schema, &[build_keys, build_vals])],
    );
    let probe_keys: Vec<_> = (0..4096)
        .map(|i| {
            ScalarValue::Int64(match i {
                0 => 1,
                1 => 12_000_000,
                _ => 2 + i * 2000,
            })
        })
        .collect();
    let probe_vals = vec![ScalarValue::Int64(7); 4096];
    base.register_memory(
        "probe",
        schema.clone(),
        vec![row_batch(&schema, &[probe_keys, probe_vals])],
    );

    let workers = TestWorkerCluster::start(8, &cfg);
    let tcp = tcp_with_catalog(&base, &workers, 8);
    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe", schema.clone()),
            }),
            partitioning: Partitioning::Hash(vec![col("k")], 8),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("build", schema.clone()),
                }),
                predicate: Expr::IsNotNull(Box::new(col("v"))),
            }),
            partitioning: Partitioning::Hash(vec![col("k")], 8),
        }),
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        output_projection: Some((vec![0], vec![1])),
        schema: schema.clone(),
    };
    let (batches, profile) =
        goose_exec::Coordinator::execute(&plan, tcp.config(), tcp.catalog()).unwrap();
    let rows: usize = batches.iter().map(RowVector::active_rows).sum();
    assert_eq!(rows, 2);
    fn find_probe_op(node: &goose_exec::ExecutionProfileNode) -> Option<String> {
        if node.operator.contains("ScanExec (probe)") {
            return Some(node.operator.clone());
        }
        node.children.iter().find_map(find_probe_op)
    }
    let (op, scanned) = profile
        .exchange_profiles
        .values()
        .find_map(|stage| find_probe_op(stage).map(|op| (op, stage.metrics.rows_out)))
        .expect("probe scan in profile");
    assert!(
        op.contains("k exact"),
        "expected exact RF at 8w without filter_pool halving, got: {op}"
    );
    assert_eq!(scanned, 2);
}

#[test]
fn co_partitioned_probe_takes_a_multi_key_filter_from_its_shuffled_build() {
    use goose_exec::PhysicalPlan;
    use goose_ir::BinaryOp;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::TableScanSpec;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    const WORKERS: usize = 4;
    const LINEITEM_ROWS: i64 = 40_000;
    const PARTS: i64 = 4_000;
    const SUPPLIERS: i64 = 100;
    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    cfg.broadcast_threshold_bytes = 0;
    let ints = |names: &[&str]| {
        Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, false))
                .collect(),
        )
    };
    let column = |values: Vec<i64>| {
        values
            .into_iter()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>()
    };
    let lineitem = ints(&["l_partkey", "l_suppkey"]);
    let part = ints(&["p_partkey", "p_size"]);
    let partsupp = ints(&["ps_partkey", "ps_suppkey"]);
    let supp_of = |pk: i64, j: i64| (pk * 7 + j * 31) % SUPPLIERS;
    let mut base = SessionContext::with_config(cfg.clone());
    base.register_memory(
        "lineitem",
        lineitem.clone(),
        vec![row_batch(
            &lineitem,
            &[
                column((0..LINEITEM_ROWS).map(|i| (i * 13) % PARTS).collect()),
                column((0..LINEITEM_ROWS).map(|i| i % SUPPLIERS).collect()),
            ],
        )],
    );
    base.register_memory(
        "part",
        part.clone(),
        vec![row_batch(
            &part,
            &[
                column((0..PARTS).collect()),
                column((0..PARTS).map(|pk| pk % 50).collect()),
            ],
        )],
    );
    // Each part has four suppliers. The filtered parts are selective on the part
    // key, while their suppliers still cover most of the supplier domain.
    let (ps_part, ps_supp): (Vec<i64>, Vec<i64>) = (0..PARTS)
        .flat_map(|pk| (0..4).map(move |j| (pk, supp_of(pk, j))))
        .unzip();
    base.register_memory(
        "partsupp",
        partsupp.clone(),
        vec![row_batch(&partsupp, &[column(ps_part), column(ps_supp)])],
    );
    let exchange = |input: PhysicalPlan, key: &str| {
        Box::new(PhysicalPlan::Exchange {
            input: Box::new(input),
            partitioning: Partitioning::Hash(vec![col(key)], WORKERS),
        })
    };
    let scan = |name: &str, schema: &Schema| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    };
    // The left side is already partitioned on the part key by its own join, so only
    // the filtered partsupp build has a top-level exchange.
    let left = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: exchange(scan("lineitem", &lineitem), "l_partkey"),
        right: exchange(scan("part", &part), "p_partkey"),
        on: vec![(col("l_partkey"), col("p_partkey"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        output_projection: Some((vec![0, 1], vec![])),
        schema: lineitem.clone(),
    };
    let build = PhysicalPlan::Filter {
        input: Box::new(scan("partsupp", &partsupp)),
        predicate: binary(
            binary(col("ps_partkey"), BinaryOp::Mod, lit(100i64)),
            BinaryOp::Eq,
            lit(0i64),
        ),
    };
    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(left),
        right: exchange(build, "ps_partkey"),
        on: vec![
            (col("l_partkey"), col("ps_partkey")),
            (col("l_suppkey"), col("ps_suppkey")),
        ],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        output_projection: Some((vec![0, 1], vec![])),
        schema: lineitem.clone(),
    };
    let mut expected: Vec<Vec<String>> = (0..LINEITEM_ROWS)
        .map(|i| ((i * 13) % PARTS, i % SUPPLIERS))
        .filter(|&(pk, sk)| pk % 100 == 0 && (0..4).any(|j| supp_of(pk, j) == sk))
        .map(|(pk, sk)| vec![pk.to_string(), sk.to_string()])
        .collect();
    expected.sort();
    assert!(!expected.is_empty());

    let workers = TestWorkerCluster::start(WORKERS, &cfg);
    let tcp = tcp_with_catalog(&base, &workers, WORKERS);
    let (batches, profile) =
        goose_exec::Coordinator::execute(&plan, tcp.config(), tcp.catalog()).unwrap();
    let mut rows = format_rows(concat_batches_to_rows(Arc::new(lineitem), &batches).unwrap());
    rows.sort();
    assert_eq!(rows, expected);
    fn scan_op(node: &goose_exec::ExecutionProfileNode) -> Option<String> {
        if node.operator.contains("ScanExec (lineitem)") {
            return Some(node.operator.clone());
        }
        node.children.iter().find_map(scan_op)
    }
    // The lineitem stage sends only the rows its scan keeps.
    let (op, scanned) = profile
        .exchange_profiles
        .values()
        .find_map(|stage| scan_op(stage).map(|op| (op, stage.metrics.rows_out)))
        .expect("lineitem scan in profile");
    // 40 of 4,000 parts pass. Without the right build's keys every row is scanned.
    assert!(op.contains("l_partkey"), "{op}");
    assert!(
        scanned < LINEITEM_ROWS as u64 / 10,
        "expected lineitem pruning, scanned {scanned} rows ({op})"
    );
}

#[test]
fn having_filtered_final_agg_publishes_rf_and_matches_local_on_tcp() {
    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    // Set the per-worker stage budget so `orders` (60,000 rows, ~960 KiB) satisfies
    // `volume >= budget` while `volume < budget * 4`, exercising the HAVING-filtered
    // final aggregate escape hatch for cross-stage RF publication and AQE broadcast.
    cfg.aqe_target_stage_bytes_per_worker = 512 * 1024;
    cfg.broadcast_threshold_bytes = 0;

    let orders_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_val", DataType::Int64, false),
    ]);
    let lineitem_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_qty", DataType::Int64, false),
    ]);

    let n_orders = 60_000i64;
    let o_keys: Vec<_> = (1..=n_orders).map(ScalarValue::Int64).collect();
    let o_vals: Vec<_> = (1..=n_orders).map(|k| ScalarValue::Int64(k * 10)).collect();

    let mut l_keys = Vec::with_capacity((n_orders * 2) as usize);
    let mut l_qtys = Vec::with_capacity((n_orders * 2) as usize);
    for pass in 0..2 {
        for k in 1..=n_orders {
            l_keys.push(ScalarValue::Int64(k));
            l_qtys.push(ScalarValue::Int64(if k <= 5 { 200 + pass } else { 1 }));
        }
    }

    let mut local = SessionContext::with_config(cfg.clone());
    local.register_memory(
        "orders",
        orders_schema.clone(),
        vec![row_batch(&orders_schema, &[o_keys, o_vals])],
    );
    local.register_memory(
        "lineitem",
        lineitem_schema.clone(),
        vec![row_batch(&lineitem_schema, &[l_keys, l_qtys])],
    );

    let sql = "SELECT o.o_orderkey, o.o_val, s.sq \
               FROM orders o \
               JOIN (SELECT l_orderkey, SUM(l_qty) AS sq FROM lineitem GROUP BY l_orderkey HAVING SUM(l_qty) > 300) s \
                 ON o.o_orderkey = s.l_orderkey \
               ORDER BY o.o_orderkey";
    let expected = collect_formatted(&local, sql);
    assert_eq!(expected.len(), 5);

    let workers = TestWorkerCluster::start(4, &cfg);
    let tcp = tcp_with_catalog(&local, &workers, 4);
    let (batches, profile) = tcp
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let schema = batches[0].schema.clone();
    let actual = format_rows(concat_batches_to_rows(schema, &batches).unwrap());
    assert_eq!(actual, expected);

    fn find_orders_scan(node: &goose_exec::ExecutionProfileNode) -> Option<String> {
        if node.operator.contains("ScanExec (orders)") {
            return Some(node.operator.clone());
        }
        node.children.iter().find_map(find_orders_scan)
    }
    fn find_orders_rf(node: &goose_exec::ExecutionProfileNode) -> Option<u64> {
        if node.operator.contains("RuntimeFilterExec ([o_orderkey])") {
            return Some(node.metrics.rows_out);
        }
        node.children.iter().find_map(find_orders_rf)
    }
    let op = profile
        .root
        .as_ref()
        .and_then(find_orders_scan)
        .or_else(|| {
            profile
                .exchange_profiles
                .values()
                .find_map(find_orders_scan)
        })
        .expect("orders scan in distributed profile");
    assert!(
        op.contains("o_orderkey"),
        "expected o_orderkey RF on orders scan from HAVING build, got: {op}"
    );
    let rf_rows_out = profile
        .root
        .as_ref()
        .and_then(find_orders_rf)
        .or_else(|| profile.exchange_profiles.values().find_map(find_orders_rf))
        .expect("o_orderkey RuntimeFilterExec in distributed profile");
    assert_eq!(
        rf_rows_out,
        5,
        "expected HAVING RF to prune orders to 5 rows, got {rf_rows_out}\n{}",
        profile.format_tree()
    );
    // The tiny post-HAVING exchange must be AQE-promoted to broadcast, inlining `orders`
    // directly into the join stage (so the profile contains only 3 exchanges, not 4).
    assert_eq!(
        profile.exchange_profiles.len(),
        3,
        "expected AQE broadcast promotion to eliminate orders shuffle exchange\n{}",
        profile.format_tree()
    );
}

#[test]
fn distributed_partial_hash_agg_uses_disjoint_key_ranges_on_worker_shards() {
    let dir = TestDir::new("dist_disjoint_key_ranges");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let mut paths = Vec::new();
    for file_idx in 0..16i64 {
        let base = file_idx * 500;
        let mut ks = Vec::with_capacity(1_000);
        let mut vs = Vec::with_capacity(1_000);
        for offset in 0..500i64 {
            let k = base + offset;
            ks.push(ScalarValue::Int64(k));
            vs.push(ScalarValue::Int64(k % 17));
            ks.push(ScalarValue::Int64(k));
            vs.push(ScalarValue::Int64(3));
        }
        let batch = row_batch(&schema, &[ks, vs]);
        let path = dir.join(format!("part_{file_idx:02}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 1_000).unwrap();
        paths.push(path);
    }

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    let workers = TestWorkerCluster::with_storage(2, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg);
    local.register_parquet("t", paths).unwrap();
    let tcp = tcp_with_catalog(&local, &workers, 2);

    let sql = "SELECT k, SUM(v), COUNT(*) FROM t GROUP BY k ORDER BY k";
    let expected = collect_formatted(&local, sql);
    assert_eq!(expected.len(), 8_000);

    let (batches, profile) = tcp
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let out_schema = batches[0].schema.clone();
    let actual = format_rows(concat_batches_to_rows(out_schema, &batches).unwrap());
    assert_eq!(actual, expected);

    fn has_disjoint_partial(node: &goose_exec::ExecutionProfileNode) -> bool {
        if node.operator.contains("HashAggExec (Partial)")
            && node.operator.contains("[disjoint key ranges=")
        {
            return true;
        }
        node.children.iter().any(has_disjoint_partial)
    }
    let found = profile.root.as_ref().is_some_and(has_disjoint_partial)
        || profile.exchange_profiles.values().any(has_disjoint_partial);
    assert!(
        found,
        "expected distributed HashAggExec (Partial) to use [disjoint key ranges=...]\n{}",
        profile.format_tree()
    );
}

#[test]
fn distributed_rollup_partial_matches_local_with_dictionary_build_keys() {
    let dim_schema = Schema::new(vec![
        Field::new("item_sk", DataType::Int64, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("product", DataType::Utf8, false),
    ]);
    let fact_schema = Schema::new(vec![
        Field::new("item_sk", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]);

    let n_dim = 200usize;
    let dim_sk: Vec<_> = (0..n_dim).map(|i| ScalarValue::Int64(i as i64)).collect();
    let dim_brand: Vec<_> = (0..n_dim)
        .map(|i| ScalarValue::Utf8(format!("brand_label_{:02}", i % 10)))
        .collect();
    let dim_cat: Vec<_> = (0..n_dim)
        .map(|i| ScalarValue::Utf8(format!("category_label_{:02}", i % 5)))
        .collect();
    let dim_prod: Vec<_> = (0..n_dim)
        .map(|i| ScalarValue::Utf8(format!("product_long_description_{i:04}")))
        .collect();

    let n_fact = 40_000usize;
    let fact_sk: Vec<_> = (0..n_fact)
        .map(|i| ScalarValue::Int64((i % n_dim) as i64))
        .collect();
    let fact_amt: Vec<_> = (0..n_fact)
        .map(|i| ScalarValue::Int64((i % 97) as i64))
        .collect();

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    let mut local = SessionContext::with_config(cfg.clone());
    local.register_memory(
        "dim",
        dim_schema.clone(),
        vec![row_batch(
            &dim_schema,
            &[dim_sk, dim_brand, dim_cat, dim_prod],
        )],
    );
    local.register_memory(
        "fact",
        fact_schema.clone(),
        vec![row_batch(&fact_schema, &[fact_sk, fact_amt])],
    );

    let sql = "SELECT d.brand, d.category, d.product, SUM(f.amount), COUNT(*) \
               FROM fact f \
               JOIN dim d ON f.item_sk = d.item_sk \
               GROUP BY ROLLUP(d.brand, d.category, d.product) \
               ORDER BY d.brand NULLS LAST, d.category NULLS LAST, d.product NULLS LAST";
    let expected = collect_formatted(&local, sql);
    assert!(expected.len() > n_dim);

    let workers = TestWorkerCluster::start(4, &cfg);
    let tcp = tcp_with_catalog(&local, &workers, 4);
    let actual = collect_formatted(&tcp, sql);
    assert_eq!(actual, expected);
}

#[test]
fn shuffle_wire_compression_policy_toggles_lz4_and_preserves_parity() {
    goose_io::ensure_wire_chunk_compression();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]);
    // Highly compressible repeated text so LZ4 strictly shrinks wire bytes when enabled.
    let n = 40_000usize;
    let ks: Vec<_> = (0..n)
        .map(|i| ScalarValue::Int64((i % 2_000) as i64))
        .collect();
    let tags: Vec<_> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "compressible_repeated_payload_segment_{:02}_aaaaaaaaaaaaaaaaaaaa",
                i % 8
            ))
        })
        .collect();
    let vs: Vec<_> = (0..n)
        .map(|i| ScalarValue::Int64((i % 97) as i64))
        .collect();

    let mut base_cfg = ExecutionConfig::default().with_num_drivers(2);
    base_cfg.pipeline_overlap_enabled = false;
    // Isolate the chunk-level compression policy from column encoding coverage/skip behavior.
    base_cfg.shuffle_column_encoding = goose_exec::ShuffleColumnEncoding::OFF;
    let mut local = SessionContext::with_config(base_cfg.clone());
    local.register_memory(
        "t",
        schema.clone(),
        vec![row_batch(&schema, &[ks, tags, vs])],
    );

    let sql = "SELECT k, tag, SUM(v), COUNT(*) FROM t GROUP BY k, tag ORDER BY k, tag";
    let expected = collect_formatted(&local, sql);

    let workers = TestWorkerCluster::start(2, &base_cfg);
    let run_with_policy = |policy: goose_exec::ShuffleWireCompression| {
        let mut cfg = base_cfg.clone();
        cfg.shuffle_wire_compression = policy;
        cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses()[..2].to_vec(),
        });
        let mut ctx = SessionContext::with_config(cfg);
        for (name, source) in local.catalog() {
            ctx.register_table(name, source.clone());
        }
        let (batches, profile) = ctx
            .fixture_query(sql)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let out_schema = batches[0].schema.clone();
        let actual = format_rows(concat_batches_to_rows(out_schema, &batches).unwrap());
        assert_eq!(actual, expected);
        let tree = profile.format_tree();
        (tree, profile)
    };

    let (always_tree, _) = run_with_policy(goose_exec::ShuffleWireCompression::Always);
    let (never_tree, _) = run_with_policy(goose_exec::ShuffleWireCompression::Never);
    assert!(
        always_tree.contains("compress_cpu_ns="),
        "expected Always policy to compress shuffle frames on loopback:\n{always_tree}"
    );
    assert!(
        !never_tree.contains("compress_cpu_ns="),
        "expected Never policy to skip LZ4 wire compression:\n{never_tree}"
    );
}

#[test]
fn shuffle_column_encoding_forced_modes_preserve_parity_and_emit_metrics() {
    goose_io::ensure_wire_codecs();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 20_000usize;
    // Keep enough rows per frame for PforFastLanes1024 to be a valid candidate.
    let ks: Vec<_> = (0..n)
        .map(|i| ScalarValue::Int64((i % 20_000) as i64))
        .collect();
    let vs: Vec<_> = (0..n)
        .map(|i| ScalarValue::Int64((i % 97) as i64 * 1_000))
        .collect();
    let mut base_cfg = ExecutionConfig::default().with_num_drivers(2);
    base_cfg.pipeline_overlap_enabled = false;
    let mut local = SessionContext::with_config(base_cfg.clone());
    local.register_memory("t", schema.clone(), vec![row_batch(&schema, &[ks, vs])]);
    let sql = "SELECT k, SUM(v), COUNT(*) FROM t GROUP BY k ORDER BY k";
    let expected = collect_formatted(&local, sql);

    let workers = TestWorkerCluster::start(2, &base_cfg);
    for (column_policy, expect_columns) in [
        (goose_exec::ShuffleColumnEncoding::OFF, false),
        (goose_exec::ShuffleColumnEncoding::AUTO, true),
        (
            goose_exec::ShuffleColumnEncoding::from_bits(
                goose_vector::WireColumnEncodingSet::FOR_BITPACK.bits(),
            )
            .unwrap(),
            true,
        ),
        (
            goose_exec::ShuffleColumnEncoding::from_bits(
                goose_vector::WireColumnEncodingSet::DELTA_BITPACK.bits(),
            )
            .unwrap(),
            true,
        ),
        (
            goose_exec::ShuffleColumnEncoding::from_bits(
                goose_vector::WireColumnEncodingSet::PFOR_FASTLANES_1024.bits(),
            )
            .unwrap(),
            true,
        ),
    ] {
        let mut cfg = base_cfg.clone();
        cfg.shuffle_wire_compression = goose_exec::ShuffleWireCompression::Always;
        cfg.shuffle_column_encoding = column_policy;
        cfg.virtual_shuffle_buckets = 2;
        cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses()[..2].to_vec(),
        });
        let mut ctx = SessionContext::with_config(cfg);
        for (name, source) in local.catalog() {
            ctx.register_table(name, source.clone());
        }
        let (batches, profile) = ctx
            .fixture_query(sql)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let out_schema = batches[0].schema.clone();
        let actual = format_rows(concat_batches_to_rows(out_schema, &batches).unwrap());
        assert_eq!(actual, expected, "{column_policy:?}");
        let tree = profile.format_tree();
        assert_eq!(
            tree.contains("column_encoded_columns="),
            expect_columns,
            "{column_policy:?}\n{tree}"
        );
        if expect_columns {
            assert!(
                tree.contains("column_encode_cpu_ns="),
                "{column_policy:?}\n{tree}"
            );
        }
    }
}

#[test]
fn distributed_colocated_anti_join_agg_and_shared_cte_self_join_match_local_on_tcp() {
    let dir = TestDir::new("dist_colocate_anti_cte");
    let sales_schema = Arc::new(Schema::new(vec![
        Field::new("ticket", DataType::Int64, false),
        Field::new("item", DataType::Int64, false),
        Field::new("cust", DataType::Int64, false),
        Field::new("yr", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("cid", DataType::Utf8, false),
    ]));
    let ret_schema = Arc::new(Schema::new(vec![
        Field::new("r_ticket", DataType::Int64, false),
        Field::new("r_item", DataType::Int64, false),
    ]));

    let n_sales = 20_000usize;
    let s_ticket: Vec<_> = (0..n_sales).map(|i| ScalarValue::Int64(i as i64)).collect();
    let s_item: Vec<_> = (0..n_sales)
        .map(|i| ScalarValue::Int64((i % 500) as i64))
        .collect();
    let s_cust: Vec<_> = (0..n_sales)
        .map(|i| ScalarValue::Int64((i % 250) as i64))
        .collect();
    let s_yr: Vec<_> = (0..n_sales)
        .map(|i| ScalarValue::Int64(2000 + ((i / 250) % 2) as i64))
        .collect();
    let s_qty: Vec<_> = (0..n_sales)
        .map(|i| ScalarValue::Int64((i % 13 + 1) as i64))
        .collect();
    let s_cid: Vec<_> = (0..n_sales)
        .map(|i| ScalarValue::Utf8(format!("cust_{:04}", i % 250)))
        .collect();

    let n_ret = 4_000usize;
    let r_ticket: Vec<_> = (0..n_ret)
        .map(|i| ScalarValue::Int64((i * 5) as i64))
        .collect();
    let r_item: Vec<_> = (0..n_ret)
        .map(|i| ScalarValue::Int64(((i * 5) % 500) as i64))
        .collect();

    let sales_path = dir.join("sales.parquet");
    let ret_path = dir.join("returns.parquet");
    write_parquet_file(
        &sales_path,
        &sales_schema,
        &[row_batch(
            &sales_schema,
            &[s_ticket, s_item, s_cust, s_yr, s_qty, s_cid],
        )],
        4_096,
    )
    .unwrap();
    write_parquet_file(
        &ret_path,
        &ret_schema,
        &[row_batch(&ret_schema, &[r_ticket, r_item])],
        4_096,
    )
    .unwrap();

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.broadcast_threshold_bytes = 0;

    let workers = TestWorkerCluster::with_storage(4, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg.clone());
    local.register_parquet("sales", vec![sales_path]).unwrap();
    local.register_parquet("returns", vec![ret_path]).unwrap();

    let tcp_cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.addresses()[..4].to_vec(),
    });
    let mut tcp = SessionContext::with_config(tcp_cfg);
    for (name, source) in local.catalog() {
        tcp.register_table(name, source.clone());
    }

    // 1. Multi-key LeftAnti feeding HashAgg aligns on high-NDV `item` and runs Single agg.
    let anti_sql = "SELECT s.yr, s.item, s.cust, SUM(s.qty) AS total_qty \
                    FROM sales s \
                    LEFT JOIN returns r ON s.ticket = r.r_ticket AND s.item = r.r_item \
                    WHERE r.r_ticket IS NULL \
                    GROUP BY s.yr, s.item, s.cust \
                    ORDER BY s.yr, s.item, s.cust";
    let expected_anti = collect_formatted(&local, anti_sql);
    let (batches, profile) = tcp
        .fixture_query(anti_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual_anti =
        format_rows(concat_batches_to_rows(batches[0].schema.clone(), &batches).unwrap());
    assert_eq!(actual_anti, expected_anti);
    let anti_tree = profile.format_tree();
    assert!(
        anti_tree.contains("HashAggExec (Single)"),
        "expected co-located Single HashAgg over multi-key LeftAnti:\n{anti_tree}"
    );
    assert!(
        !anti_tree.contains("HashAggExec (Partial)"),
        "unexpected Partial HashAgg over co-located LeftAnti:\n{anti_tree}"
    );

    // 2. Shared CTE over UNION ALL self-joined on Utf8 `cid` stays co-located with exact parity.
    let cte_sql = "WITH totals AS ( \
                       SELECT cid, yr, SUM(qty) AS amt FROM sales WHERE yr = 2000 GROUP BY cid, yr \
                       UNION ALL \
                       SELECT cid, yr, SUM(qty * 2) AS amt FROM sales WHERE yr = 2001 GROUP BY cid, yr \
                   ) \
                   SELECT a.cid, a.amt AS y0, b.amt AS y1 \
                   FROM totals a \
                   JOIN totals b ON a.cid = b.cid \
                   WHERE a.yr = 2000 AND b.yr = 2001 \
                   ORDER BY a.cid";
    let expected_cte = collect_formatted(&local, cte_sql);
    assert_eq!(expected_cte.len(), 250);
    let (cte_batches, cte_profile) = tcp
        .fixture_query(cte_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual_cte =
        format_rows(concat_batches_to_rows(cte_batches[0].schema.clone(), &cte_batches).unwrap());
    assert_eq!(actual_cte, expected_cte);
    // Count non-CTE shuffle exchanges (shared CTE materialization uses the high bit).
    // Only the 2 CTE-branch HashAgg exchanges + final Single gather should exist
    // (zero self-join exchanges).
    let shuffle_exchanges = cte_profile
        .exchange_profiles
        .keys()
        .filter(|&&id| id < (1u64 << 63))
        .count();
    assert_eq!(
        shuffle_exchanges,
        3,
        "expected co-located CTE self-join to avoid extra join exchanges:\n{}",
        cte_profile.format_tree()
    );
}

#[test]
fn distributed_partial_window_prefix_and_split_rollup_match_local_with_ties_nulls_and_empty() {
    let dir = TestDir::new("dist_partial_win_split_rollup");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Utf8, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("k3", DataType::Int64, true),
        Field::new("k4", DataType::Int64, true),
        Field::new("amt", DataType::Decimal(10, 2), false),
    ]));

    let n = 12_000usize;
    let mut k0 = Vec::with_capacity(n);
    let mut k1 = Vec::with_capacity(n);
    let mut k2 = Vec::with_capacity(n);
    let mut k3 = Vec::with_capacity(n);
    let mut k4 = Vec::with_capacity(n);
    let mut amt = Vec::with_capacity(n);
    for i in 0..n {
        // Include NULL partition/rollup keys and intentional score ties at rank boundaries.
        k0.push(if i % 19 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("cat_{:02}", i % 6))
        });
        k1.push(if i % 31 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((i % 200) as i64)
        });
        k2.push(ScalarValue::Int64((i % 400) as i64));
        k3.push(ScalarValue::Int64((i % 600) as i64));
        k4.push(ScalarValue::Int64((i % 1_000) as i64));
        // Heavy ties (values in 0..25) so RANK/DENSE_RANK boundary ties span all workers.
        amt.push(ScalarValue::Decimal128(((i % 25) as i128) * 100, 10, 2));
    }

    let path = dir.join("sales.parquet");
    write_parquet_file(
        &path,
        &schema,
        &[row_batch(&schema, &[k0, k1, k2, k3, k4, amt])],
        2_048,
    )
    .unwrap();

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    // Keep all 4 workers active on every exchange stage so multi-worker partial
    // state merging and in-place rollup pruning are exercised across all 4 shards.
    cfg.aqe_target_stage_bytes_per_worker = 1;
    let workers = TestWorkerCluster::with_storage(4, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg.clone());
    local.register_parquet("t", vec![path]).unwrap();
    let tcp = tcp_with_catalog(&local, &workers, 4);

    // 1. DS67-shaped 5-key ROLLUP + partitioned RANK() <= 5 with NULL keys and boundary ties.
    let ds67_sql = "SELECT k0, k1, k2, k3, k4, total, rk \
                    FROM ( \
                        SELECT k0, k1, k2, k3, k4, total, \
                               RANK() OVER (PARTITION BY k0 ORDER BY total DESC NULLS LAST) AS rk \
                        FROM ( \
                            SELECT k0, k1, k2, k3, k4, SUM(amt) AS total \
                            FROM t \
                            GROUP BY ROLLUP(k0, k1, k2, k3, k4) \
                        ) r \
                    ) w \
                    WHERE rk <= 5 \
                    ORDER BY k0 NULLS FIRST, rk, total DESC, k1 NULLS FIRST, k2 NULLS FIRST, k3 NULLS FIRST, k4 NULLS FIRST";
    let expected_ds67 = collect_formatted(&local, ds67_sql);
    let (batches, profile) = tcp
        .fixture_query(ds67_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual_ds67 =
        format_rows(concat_batches_to_rows(batches[0].schema.clone(), &batches).unwrap());
    assert_eq!(actual_ds67, expected_ds67);
    let tree = profile.format_tree();
    assert!(
        tree.contains("CascadingRollupExec")
            && !tree.contains("MaterializeCte")
            && !tree.contains("CteScan")
            && !tree.contains("WindowExec (Partial)"),
        "expected single-pass pruned CascadingRollupExec without SharedCte:\n{tree}"
    );
    assert!(
        tree.contains("Stage 2: 4 fragment attempts"),
        "expected all 4 shards to execute pruned rollup in parallel:\n{tree}"
    );

    // 2. Standalone DENSE_RANK() <= 3 across heavy ties and unpartitioned global ORDER BY still
    //    uses pre-exchange WindowExec (Partial).
    let dense_sql = "SELECT k0, k1, amt, drk \
                     FROM ( \
                         SELECT k0, k1, amt, \
                                DENSE_RANK() OVER (ORDER BY amt DESC NULLS LAST) AS drk \
                         FROM t \
                     ) w \
                     WHERE drk <= 3 \
                     ORDER BY drk, amt DESC, k0 NULLS FIRST, k1 NULLS FIRST";
    let expected_dense = collect_formatted(&local, dense_sql);
    let (dense_batches, dense_profile) = tcp
        .fixture_query(dense_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual_dense = format_rows(
        concat_batches_to_rows(dense_batches[0].schema.clone(), &dense_batches).unwrap(),
    );
    assert_eq!(actual_dense, expected_dense);
    let dense_tree = dense_profile.format_tree();
    assert!(
        dense_tree.contains("WindowExec (Partial)"),
        "expected pre-exchange partial Window pruning:\n{dense_tree}"
    );

    // 3. Unpartitioned global DENSE_RANK() <= 3 over 5-key ROLLUP (stage6_positions = None).
    let global_rollup_win_sql = "SELECT k0, k1, k2, k3, k4, total, drk \
         FROM ( \
             SELECT k0, k1, k2, k3, k4, total, \
                    DENSE_RANK() OVER (ORDER BY total DESC NULLS LAST) AS drk \
             FROM ( \
                 SELECT k0, k1, k2, k3, k4, SUM(amt) AS total \
                 FROM t \
                 GROUP BY ROLLUP(k0, k1, k2, k3, k4) \
             ) r \
         ) w \
         WHERE drk <= 3 \
         ORDER BY drk, total DESC, k0 NULLS FIRST, k1 NULLS FIRST, k2 NULLS FIRST, k3 NULLS FIRST, k4 NULLS FIRST";
    assert_eq!(
        collect_formatted(&tcp, global_rollup_win_sql),
        collect_formatted(&local, global_rollup_win_sql)
    );

    // 4. Empty-input 5-key ROLLUP (with and without ranking Window) preserves the grand-total row.
    let empty_rollup_sql = "SELECT k0, k1, k2, k3, k4, SUM(amt), COUNT(*) \
                            FROM t \
                            WHERE k4 < 0 \
                            GROUP BY ROLLUP(k0, k1, k2, k3, k4)";
    let expected_empty = collect_formatted(&local, empty_rollup_sql);
    assert_eq!(expected_empty.len(), 1);
    assert_eq!(collect_formatted(&tcp, empty_rollup_sql), expected_empty);

    let empty_rollup_win_sql = "SELECT k0, k1, k2, k3, k4, total, rk \
         FROM ( \
             SELECT k0, k1, k2, k3, k4, total, \
                    RANK() OVER (PARTITION BY k0 ORDER BY total DESC NULLS LAST) AS rk \
             FROM ( \
                 SELECT k0, k1, k2, k3, k4, SUM(amt) AS total \
                 FROM t \
                 WHERE k4 < 0 \
                 GROUP BY ROLLUP(k0, k1, k2, k3, k4) \
             ) r \
         ) w \
         WHERE rk <= 5";
    let expected_empty_win = collect_formatted(&local, empty_rollup_win_sql);
    assert_eq!(expected_empty_win.len(), 1);
    assert_eq!(
        collect_formatted(&tcp, empty_rollup_win_sql),
        expected_empty_win
    );
}

#[test]
fn distributed_hash_join_publishes_multi_key_and_non_equi_range_filters_for_row_group_pruning() {
    let dir = TestDir::new("dist_multi_key_and_non_equi_rf");
    let inv_schema = Arc::new(Schema::new(vec![
        Field::new("inv_item_sk", DataType::Int32, false),
        Field::new("inv_date_sk", DataType::Int32, false),
        Field::new("inv_quantity_on_hand", DataType::Int32, true),
    ]));
    let cs_schema = Arc::new(Schema::new(vec![
        Field::new("cs_item_sk", DataType::Int32, false),
        Field::new("cs_date_sk", DataType::Int32, false),
        Field::new("cs_quantity", DataType::Int64, true),
        Field::new("cs_flag", DataType::Int32, false),
    ]));

    // Write `inventory` with 10 sorted date row groups (2,000 rows/RG = 20,000 rows).
    // `inv_item_sk` spans 0..100 in EVERY row group (unsorted across RGs), while
    // `inv_date_sk` is strictly partitioned by RG (`rg * 1000 .. rg * 1000 + 19`) and
    // `inv_quantity_on_hand` spans 0..1000.
    let mut inv_batches = Vec::new();
    for rg in 0..10i32 {
        let mut items = Vec::with_capacity(2_000);
        let mut dates = Vec::with_capacity(2_000);
        let mut qtys = Vec::with_capacity(2_000);
        for i in 0..2_000i32 {
            items.push(ScalarValue::Int32(i % 100));
            dates.push(ScalarValue::Int32(rg * 1_000 + (i % 20)));
            qtys.push(if i % 97 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(i % 1_000)
            });
        }
        inv_batches.push(row_batch(&inv_schema, &[items, dates, qtys]));
    }
    let inv_path = dir.join("inventory.parquet");
    write_parquet_file(&inv_path, &inv_schema, &inv_batches, 2_000).unwrap();

    // `catalog_sales` has three partitions by `cs_flag`:
    //   1 -> dates only in RG 3 (3000..3009) and cs_quantity in 1..=50 (5% of inv_qty)
    //   2 -> all-NULL cs_quantity (must drop all probe rows on Inner, preserve on Left)
    //   3 -> full range (unfiltered noise)
    let mut cs_items = Vec::new();
    let mut cs_dates = Vec::new();
    let mut cs_qtys = Vec::new();
    let mut cs_flags = Vec::new();
    for i in 0..500i32 {
        cs_items.push(ScalarValue::Int32(i % 100));
        cs_dates.push(ScalarValue::Int32(3_000 + (i % 10)));
        cs_qtys.push(ScalarValue::Int64(i64::from(1 + (i % 50))));
        cs_flags.push(ScalarValue::Int32(1));
    }
    for i in 0..50i32 {
        cs_items.push(ScalarValue::Int32(i % 100));
        cs_dates.push(ScalarValue::Int32(3_000 + (i % 10)));
        cs_qtys.push(ScalarValue::Null(DataType::Int64));
        cs_flags.push(ScalarValue::Int32(2));
    }
    for i in 0..1_000i32 {
        cs_items.push(ScalarValue::Int32(i % 100));
        cs_dates.push(ScalarValue::Int32((i % 10) * 1_000 + (i % 20)));
        cs_qtys.push(ScalarValue::Int64(i64::from(1 + (i % 900))));
        cs_flags.push(ScalarValue::Int32(3));
    }
    let cs_path = dir.join("catalog_sales.parquet");
    write_parquet_file(
        &cs_path,
        &cs_schema,
        &[row_batch(
            &cs_schema,
            &[cs_items, cs_dates, cs_qtys, cs_flags],
        )],
        2_000,
    )
    .unwrap();

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.broadcast_threshold_bytes = 0;
    cfg.aqe_broadcast_join_threshold_bytes = 0;

    let workers = TestWorkerCluster::with_storage(4, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg.clone());
    local.register_parquet("inventory", vec![inv_path]).unwrap();
    local
        .register_parquet("catalog_sales", vec![cs_path])
        .unwrap();
    let tcp_cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.addresses()[..4].to_vec(),
    });
    let mut tcp = SessionContext::with_config(tcp_cfg);
    for (name, source) in local.catalog() {
        tcp.register_table(name, source.clone());
    }

    let collect_tcp = |sql: &str| {
        let (batches, profile) = tcp
            .fixture_query(sql)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let rows = if batches.is_empty() {
            Vec::new()
        } else {
            format_rows(concat_batches_to_rows(batches[0].schema.clone(), &batches).unwrap())
        };
        (rows, profile)
    };

    fn find_inv_scan(node: &goose_exec::ExecutionProfileNode) -> Option<(u64, u64)> {
        if node.operator.contains("ScanExec (inventory)") {
            return Some((node.metrics.morsels_processed, node.metrics.rows_out));
        }
        node.children.iter().find_map(find_inv_scan)
    }

    // 1. Inner join with 2 equi-keys + CAST(Int32 AS Int64) < Int64 non-equi filter.
    let inner_sql = "SELECT inv_item_sk, inv_date_sk, COUNT(*) AS cnt, SUM(cs_quantity) AS sq \
                     FROM inventory \
                     JOIN catalog_sales \
                       ON inv_item_sk = cs_item_sk \
                      AND inv_date_sk = cs_date_sk \
                     WHERE cs_flag = 1 \
                       AND CAST(inv_quantity_on_hand AS BIGINT) < cs_quantity \
                     GROUP BY inv_item_sk, inv_date_sk \
                     ORDER BY inv_item_sk, inv_date_sk";
    let expected_inner = collect_formatted(&local, inner_sql);
    assert!(!expected_inner.is_empty());
    let (actual_inner, inner_prof) = collect_tcp(inner_sql);
    assert_eq!(actual_inner, expected_inner);

    let (inv_morsels, inv_rows) = inner_prof
        .root
        .as_ref()
        .and_then(find_inv_scan)
        .or_else(|| {
            inner_prof
                .exchange_profiles
                .values()
                .find_map(find_inv_scan)
        })
        .expect("inventory scan in distributed profile");
    // Secondary equi-key `inv_date_sk` must prune 9 of 10 row groups, leaving only 1 morsel.
    assert_eq!(
        inv_morsels,
        1,
        "expected secondary equi-key inv_date_sk to prune 9/10 row groups, got {inv_morsels} morsels\n{}",
        inner_prof.format_tree()
    );
    // Inside that 1 row group, 1,000 rows match `inv_date_sk` and all 100 `inv_item_sk` match;
    // only the non-equi range bound `inv_quantity_on_hand <= 49` cuts 1,000 rows down to ~50-60.
    assert!(
        inv_rows < 150,
        "expected multi-key + non-equi cross-stage RF to prune inventory from 20,000 rows to < 150 before shuffle, got {inv_rows}\n{}",
        inner_prof.format_tree()
    );

    // 2. Empty build -> 0 rows with exact parity and 0 inventory rows scanned/shuffled.
    let empty_sql = "SELECT COUNT(*) \
                     FROM inventory \
                     JOIN catalog_sales \
                       ON inv_item_sk = cs_item_sk \
                      AND inv_date_sk = cs_date_sk \
                     WHERE cs_flag = -1 \
                       AND CAST(inv_quantity_on_hand AS BIGINT) < cs_quantity";
    let (actual_empty, empty_prof) = collect_tcp(empty_sql);
    assert_eq!(actual_empty, collect_formatted(&local, empty_sql));
    let (_, empty_inv_rows) = empty_prof
        .root
        .as_ref()
        .and_then(find_inv_scan)
        .or_else(|| {
            empty_prof
                .exchange_profiles
                .values()
                .find_map(find_inv_scan)
        })
        .expect("inventory scan in empty build profile");
    assert_eq!(empty_inv_rows, 0);

    // 3. All-NULL build cs_quantity -> 0 matching rows, inventory pruned to 0 rows.
    let null_sql = "SELECT COUNT(*) \
                    FROM inventory \
                    JOIN catalog_sales \
                      ON inv_item_sk = cs_item_sk \
                     AND inv_date_sk = cs_date_sk \
                    WHERE cs_flag = 2 \
                      AND CAST(inv_quantity_on_hand AS BIGINT) < cs_quantity";
    let (actual_null, null_prof) = collect_tcp(null_sql);
    assert_eq!(actual_null, collect_formatted(&local, null_sql));
    let (_, null_inv_rows) = null_prof
        .root
        .as_ref()
        .and_then(find_inv_scan)
        .or_else(|| null_prof.exchange_profiles.values().find_map(find_inv_scan))
        .expect("inventory scan in all-null build profile");
    assert_eq!(null_inv_rows, 0);

    // 4. LEFT OUTER JOIN must preserve all inventory rows (must NOT push non-equi bound to left).
    let left_sql = "SELECT COUNT(*), COUNT(cs_quantity) \
                    FROM inventory \
                    LEFT JOIN (SELECT * FROM catalog_sales WHERE cs_flag = 1) cs \
                      ON inv_item_sk = cs_item_sk \
                     AND inv_date_sk = cs_date_sk \
                     AND CAST(inv_quantity_on_hand AS BIGINT) < cs_quantity";
    let (actual_left, _) = collect_tcp(left_sql);
    assert_eq!(actual_left, collect_formatted(&local, left_sql));

    // 5. RIGHT OUTER JOIN preserves all right rows (including all-NULL cs_quantity) while pruning
    //    left.
    let right_sql = "SELECT COUNT(*), COUNT(inv_quantity_on_hand) \
                     FROM inventory \
                     RIGHT JOIN (SELECT * FROM catalog_sales WHERE cs_flag IN (1, 2)) cs \
                       ON inv_item_sk = cs_item_sk \
                      AND inv_date_sk = cs_date_sk \
                      AND CAST(inv_quantity_on_hand AS BIGINT) < cs_quantity";
    let (actual_right, _) = collect_tcp(right_sql);
    assert_eq!(actual_right, collect_formatted(&local, right_sql));

    // 6. Negative (pre-1970) Date32 and TimestampMicros residual range bounds across shuffle.
    let ev_schema = Arc::new(Schema::new(vec![
        Field::new("ek", DataType::Int32, false),
        Field::new("ev_date", DataType::Date32, false),
        Field::new("ev_ts", DataType::TimestampMicros, false),
    ]));
    let win_schema = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("win_date", DataType::Date32, false),
        Field::new("win_ts", DataType::TimestampMicros, false),
        Field::new("wflag", DataType::Int32, false),
    ]));
    let mut ev_batches = Vec::new();
    for rg in 0..4i32 {
        let mut eks = Vec::with_capacity(500);
        let mut dts = Vec::with_capacity(500);
        let mut tss = Vec::with_capacity(500);
        for i in 0..500i32 {
            eks.push(ScalarValue::Int32(i % 50));
            // Span negative (pre-1970) through positive epoch days/micros across row groups.
            let day = -2_000 + rg * 1_000 + (i % 100);
            dts.push(ScalarValue::Date32(day));
            tss.push(ScalarValue::TimestampMicros(
                i64::from(day) * 86_400_000_000 + i64::from(i),
            ));
        }
        ev_batches.push(row_batch(&ev_schema, &[eks, dts, tss]));
    }
    let ev_path = dir.join("events.parquet");
    write_parquet_file(&ev_path, &ev_schema, &ev_batches, 500).unwrap();

    let mut wks = Vec::new();
    let mut wdts = Vec::new();
    let mut wtss = Vec::new();
    let mut wflags = Vec::new();
    for i in 0..200i32 {
        wks.push(ScalarValue::Int32(i % 50));
        // Only pre-1970 days in [-1_950, -1_900] for wflag = 1 (matches only RG 0).
        let day = -1_950 + (i % 51);
        wdts.push(ScalarValue::Date32(day));
        wtss.push(ScalarValue::TimestampMicros(
            i64::from(day) * 86_400_000_000,
        ));
        wflags.push(ScalarValue::Int32(1));
    }
    for i in 0..200i32 {
        wks.push(ScalarValue::Int32(i % 50));
        let day = 1_500 + (i % 50);
        wdts.push(ScalarValue::Date32(day));
        wtss.push(ScalarValue::TimestampMicros(
            i64::from(day) * 86_400_000_000,
        ));
        wflags.push(ScalarValue::Int32(2));
    }
    let win_path = dir.join("windows.parquet");
    write_parquet_file(
        &win_path,
        &win_schema,
        &[row_batch(&win_schema, &[wks, wdts, wtss, wflags])],
        500,
    )
    .unwrap();
    local.register_parquet("events", vec![ev_path]).unwrap();
    local.register_parquet("windows", vec![win_path]).unwrap();
    for name in ["events", "windows"] {
        let src = local.catalog().get(name).unwrap().clone();
        tcp.register_table(name, src);
    }

    let temporal_sql = "SELECT ek, COUNT(*) AS cnt \
                        FROM events \
                        JOIN windows ON ek = wk \
                        WHERE wflag = 1 \
                          AND ev_date <= win_date \
                          AND ev_ts >= win_ts \
                        GROUP BY ek \
                        ORDER BY ek";
    let expected_temporal = collect_formatted(&local, temporal_sql);
    assert!(!expected_temporal.is_empty());
    let (temporal_batches, temporal_prof) = tcp
        .fixture_query(temporal_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual_temporal = format_rows(
        concat_batches_to_rows(temporal_batches[0].schema.clone(), &temporal_batches).unwrap(),
    );
    assert_eq!(actual_temporal, expected_temporal);
    fn find_ev_scan(node: &goose_exec::ExecutionProfileNode) -> Option<u64> {
        if node.operator.contains("ScanExec (events)") {
            return Some(node.metrics.morsels_processed);
        }
        node.children.iter().find_map(find_ev_scan)
    }
    let ev_morsels = temporal_prof
        .root
        .as_ref()
        .and_then(find_ev_scan)
        .or_else(|| {
            temporal_prof
                .exchange_profiles
                .values()
                .find_map(find_ev_scan)
        })
        .expect("events scan in distributed profile");
    assert_eq!(
        ev_morsels,
        1,
        "expected pre-1970 Date32/TimestampMicros range bounds to prune 3/4 row groups, got {ev_morsels}\n{}",
        temporal_prof.format_tree()
    );
}

#[test]
fn distributed_mixed_and_multi_distinct_aggregates_match_local_across_edge_cases() {
    let dir = TestDir::new("dist_mixed_multi_distinct");
    let schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, true),
        Field::new("qty", DataType::Int32, false),
        Field::new("price", DataType::Decimal(7, 2), true),
        Field::new("ord_id", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, true),
        Field::new("cost", DataType::Decimal(7, 2), true),
    ]));

    // Build 4 Parquet row groups so all 4 distributed shards get distinct slices,
    // including NULL group keys, an all-NULL group (`grp = 2`), duplicate prices/order IDs
    // across shards, and negative/zero values.
    let mut batches = Vec::new();
    for rg in 0..4i64 {
        let mut grp = Vec::new();
        let mut qty = Vec::new();
        let mut price = Vec::new();
        let mut ord_id = Vec::new();
        let mut tag = Vec::new();
        let mut cost = Vec::new();
        for i in 0..200i64 {
            let g = match i % 5 {
                0 => Some(0),
                1 => Some(1),
                2 => Some(2), // all distinct columns NULL!
                3 => None,
                _ => Some(3),
            };
            grp.push(g.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            let q = ((rg * 7 + i) % 30) as i32;
            qty.push(ScalarValue::Int32(q));
            if g == Some(2) {
                price.push(ScalarValue::Null(DataType::Decimal(7, 2)));
                ord_id.push(ScalarValue::Null(DataType::Int64));
                tag.push(ScalarValue::Null(DataType::Utf8));
                cost.push(ScalarValue::Decimal128((i * 13) as i128, 7, 2));
            } else {
                price.push(if i % 11 == 0 {
                    ScalarValue::Null(DataType::Decimal(7, 2))
                } else {
                    ScalarValue::Decimal128(1000 + ((i + rg * 3) % 25) as i128 * 25, 7, 2)
                });
                ord_id.push(if i % 9 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(100 + (i + rg * 5) % 40)
                });
                tag.push(if i % 7 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("t{}", (i + rg) % 12))
                });
                cost.push(if i % 13 == 0 {
                    ScalarValue::Null(DataType::Decimal(7, 2))
                } else {
                    ScalarValue::Decimal128(500 + ((i * 7 + rg * 11) % 90) as i128 * 10, 7, 2)
                });
            }
        }
        batches.push(row_batch(&schema, &[grp, qty, price, ord_id, tag, cost]));
    }
    let path = dir.join("t.parquet");
    write_parquet_file(&path, &schema, &batches, 200).unwrap();

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_target_stage_bytes_per_worker = 1;
    let workers = TestWorkerCluster::with_storage(4, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg);
    local.register_parquet("t", vec![path]).unwrap();
    let tcp = tcp_with_catalog(&local, &workers, 4);

    // 1. DS28 shape: global multi-bucket CASE WHEN with DECIMAL AVG, COUNT, COUNT(DISTINCT).
    let ds28_sql = "SELECT \
        AVG(CASE WHEN qty BETWEEN 0 AND 9 THEN price END) AS b1_lp, \
        COUNT(CASE WHEN qty BETWEEN 0 AND 9 THEN price END) AS b1_cnt, \
        COUNT(DISTINCT CASE WHEN qty BETWEEN 0 AND 9 THEN price END) AS b1_cntd, \
        AVG(CASE WHEN qty BETWEEN 10 AND 19 THEN price END) AS b2_lp, \
        COUNT(CASE WHEN qty BETWEEN 10 AND 19 THEN price END) AS b2_cnt, \
        COUNT(DISTINCT CASE WHEN qty BETWEEN 10 AND 19 THEN price END) AS b2_cntd, \
        AVG(CASE WHEN qty BETWEEN 20 AND 29 THEN price END) AS b3_lp, \
        COUNT(CASE WHEN qty BETWEEN 20 AND 29 THEN price END) AS b3_cnt, \
        COUNT(DISTINCT CASE WHEN qty BETWEEN 20 AND 29 THEN price END) AS b3_cntd \
        FROM t";
    let expected_ds28 = collect_formatted(&local, ds28_sql);
    let (ds28_batches, ds28_prof) = tcp
        .fixture_query(ds28_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let actual_ds28 =
        format_rows(concat_batches_to_rows(ds28_batches[0].schema.clone(), &ds28_batches).unwrap());
    assert_eq!(actual_ds28, expected_ds28);
    let ds28_tree = ds28_prof.format_tree();
    assert!(
        !ds28_tree.contains("HashAggExec (Single)")
            && ds28_tree.contains("ExpandExec")
            && ds28_tree.contains("Stage 2: 4 fragment attempts"),
        "expected distributed 4-shard multi-distinct plan without HashAgg(Single):\n{ds28_tree}"
    );

    // 2. DS16/DS94/DS95 shape + mixed DECIMAL AVG / STDDEV_SAMP / SUM / COUNT(*) / FILTER /
    //    APPROX_COUNT_DISTINCT with explicit literal error parameter.
    let mixed_global_sql = "SELECT \
        COUNT(DISTINCT ord_id) AS cd_ord, \
        COUNT(DISTINCT tag) AS cd_tag, \
        SUM(DISTINCT price) AS sum_d_price, \
        AVG(DISTINCT price) AS avg_d_price, \
        SUM(cost) AS total_cost, \
        AVG(cost) AS avg_cost, \
        STDDEV_SAMP(cost) AS sd_cost, \
        COUNT(*) AS total_rows, \
        COUNT(price) AS nn_price, \
        APPROX_COUNT_DISTINCT(ord_id, 0.05) AS acd_ord, \
        SUM(cost) FILTER (WHERE qty < 15) AS filtered_cost \
        FROM t";
    assert_eq!(
        collect_formatted(&tcp, mixed_global_sql),
        collect_formatted(&local, mixed_global_sql)
    );

    // 3. Empty-input grand total: COUNT(*), COUNT(x), COUNT(DISTINCT x), and
    //    APPROX_COUNT_DISTINCT(x) MUST return 0, while AVG/SUM/STDDEV_SAMP/MIN/MAX return NULL.
    let empty_global_sql = "SELECT \
        COUNT(*) AS c_all, \
        COUNT(price) AS c_price, \
        COUNT(DISTINCT ord_id) AS cd_ord, \
        COUNT(DISTINCT tag) AS cd_tag, \
        APPROX_COUNT_DISTINCT(ord_id) AS acd_ord, \
        APPROX_COUNT_DISTINCT(ord_id, 0.05) AS acd_ord_eps, \
        SUM(cost) AS s_cost, \
        AVG(price) AS a_price, \
        STDDEV_SAMP(cost) AS sd_cost, \
        MIN(DISTINCT price) AS min_d, \
        MAX(DISTINCT tag) AS max_d \
        FROM t WHERE qty < 0";
    let expected_empty = collect_formatted(&local, empty_global_sql);
    assert_eq!(expected_empty.len(), 1);
    assert_eq!(collect_formatted(&tcp, empty_global_sql), expected_empty);

    // 3b. Fallible argument inside filtered non-distinct aggregate (`100 / grp` when `grp = 0`
    //     exists in input) must NOT be hoisted into unconditional `Expand` evaluation.
    let fallible_filter_sql = "SELECT \
        COUNT(DISTINCT ord_id) AS cd_ord, \
        SUM(100 / grp) FILTER (WHERE grp <> 0) AS safe_div \
        FROM t";
    assert_eq!(
        collect_formatted(&tcp, fallible_filter_sql),
        collect_formatted(&local, fallible_filter_sql)
    );

    // 4. All-NULL groups (`grp = 2` has all distinct columns NULL; `grp IS NULL` also present):
    //    both mixed with non-distinct aggregates and distinct-only.
    let all_null_mixed_sql = "SELECT \
        grp, \
        COUNT(*) AS c_all, \
        COUNT(price) AS c_price, \
        COUNT(DISTINCT price) AS cd_price, \
        COUNT(DISTINCT tag) AS cd_tag, \
        AVG(cost) AS a_cost, \
        STDDEV_SAMP(cost) AS sd_cost \
        FROM t \
        GROUP BY grp \
        ORDER BY grp NULLS FIRST";
    assert_eq!(
        collect_formatted(&tcp, all_null_mixed_sql),
        collect_formatted(&local, all_null_mixed_sql)
    );

    let all_null_distinct_only_sql = "SELECT \
        grp, \
        COUNT(DISTINCT price) AS cd_price, \
        COUNT(DISTINCT tag) AS cd_tag, \
        SUM(DISTINCT ord_id) AS sd_ord \
        FROM t \
        GROUP BY grp \
        ORDER BY grp NULLS FIRST";
    assert_eq!(
        collect_formatted(&tcp, all_null_distinct_only_sql),
        collect_formatted(&local, all_null_distinct_only_sql)
    );
}

#[test]
fn distributed_rollup_window_preserves_fallible_project_errors_on_pruned_rows() {
    let dir = TestDir::new("dist_rollup_fallible_project");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int64, false),
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    // Group (k0=1, k1=1, k2=1) has total=100 (rank 1); group (k0=1, k1=2, k2=2) has total=0
    // (rank 2, below partition_limit=1) so `100 / total` MUST fail with division-by-zero on both
    // local and distributed engines rather than being silently pruned.
    let mut k0 = Vec::new();
    let mut k1 = Vec::new();
    let mut k2 = Vec::new();
    let mut v = Vec::new();
    for i in 0..200_i64 {
        k0.push(ScalarValue::Int64(1));
        k1.push(ScalarValue::Int64(if i == 0 { 2 } else { 1 }));
        k2.push(ScalarValue::Int64(if i == 0 { 2 } else { (i % 4) + 1 }));
        v.push(ScalarValue::Int64(if i == 0 { 0 } else { 10 }));
    }
    let path = dir.join("rollup_div.parquet");
    write_parquet_file(&path, &schema, &[row_batch(&schema, &[k0, k1, k2, v])], 64).unwrap();

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_target_stage_bytes_per_worker = 1;
    let workers = TestWorkerCluster::with_storage(4, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg);
    local.register_parquet("t", vec![path]).unwrap();
    let tcp = tcp_with_catalog(&local, &workers, 4);

    let sql = "SELECT k0, k1, ratio, rk FROM ( \
        SELECT k0, k1, ratio, RANK() OVER (PARTITION BY k0 ORDER BY total DESC) AS rk \
        FROM ( \
            SELECT k0, k1, k2, total, 100 / total AS ratio \
            FROM (SELECT k0, k1, k2, SUM(v) AS total FROM t GROUP BY ROLLUP(k0, k1, k2)) s \
        ) p \
    ) w WHERE rk <= 1";

    let local_err = local
        .fixture_query(sql)
        .unwrap()
        .collect()
        .expect_err("local engine must raise division-by-zero");
    let dist_err = tcp
        .fixture_query(sql)
        .unwrap()
        .collect()
        .expect_err("distributed engine must preserve division-by-zero on pruned rollup row");
    assert_eq!(local_err.code, dist_err.code);
}

#[test]
fn distributed_dictionary_rollup_matches_local_with_nulls_and_window_pruning() {
    let dir = TestDir::new("dist_dict_rollup_parity");
    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("item_sk", DataType::Int32, false),
        Field::new("cat", DataType::Utf8, true),
        Field::new("brand", DataType::Utf8, true),
        Field::new("product", DataType::Utf8, true),
    ]));
    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("item_sk", DataType::Int32, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("mo", DataType::Int32, false),
        Field::new("amt", DataType::Decimal(12, 2), true),
    ]));

    // 400 items with long out-of-line dictionary strings + periodic NULLs.
    let mut item_sk = Vec::new();
    let mut cat = Vec::new();
    let mut brand = Vec::new();
    let mut product = Vec::new();
    for i in 0..400_i32 {
        item_sk.push(ScalarValue::Int32(i));
        cat.push(if i % 37 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("category_group_{:02}", i % 6))
        });
        brand.push(if i % 41 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("out_of_line_brand_label_{:03}", i % 35))
        });
        product.push(if i % 53 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("out_of_line_product_descriptor_entry_{i:04}"))
        });
    }
    let dim_path = dir.join("dim.parquet");
    write_parquet_file(
        &dim_path,
        &dim_schema,
        &[row_batch(&dim_schema, &[item_sk, cat, brand, product])],
        128,
    )
    .unwrap();

    // 4 fact files × 4,000 rows = 16,000 fact rows across 400 items (40 probes/item ->
    // triggers HashAgg dictionary encoding in Stage 1 and compacted dict shuffle into
    // Stage 2 CascadingRollupExec dictionary unification).
    let mut fact_paths = Vec::new();
    for part in 0..4_i32 {
        let mut f_sk = Vec::with_capacity(4_000);
        let mut f_yr = Vec::with_capacity(4_000);
        let mut f_mo = Vec::with_capacity(4_000);
        let mut f_amt = Vec::with_capacity(4_000);
        for r in 0..4_000_i32 {
            let idx = part * 4_000 + r;
            f_sk.push(ScalarValue::Int32(idx % 400));
            f_yr.push(ScalarValue::Int32(2024 + (idx % 2)));
            f_mo.push(ScalarValue::Int32(1 + (idx % 12)));
            f_amt.push(if idx % 29 == 0 {
                ScalarValue::Null(DataType::Decimal(12, 2))
            } else {
                ScalarValue::Decimal128(i128::from((idx % 97) * 100 + 25), 12, 2)
            });
        }
        let path = dir.join(format!("fact-{part}.parquet"));
        write_parquet_file(
            &path,
            &fact_schema,
            &[row_batch(&fact_schema, &[f_sk, f_yr, f_mo, f_amt])],
            512,
        )
        .unwrap();
        fact_paths.push(path);
    }

    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.pipeline_overlap_enabled = false;
    cfg.aqe_target_stage_bytes_per_worker = 1;
    let workers = TestWorkerCluster::with_storage(4, &cfg, &goose_io::io_storage_provider());
    let mut local = SessionContext::with_config(cfg);
    local.register_parquet("dim", vec![dim_path]).unwrap();
    local.register_parquet("fact", fact_paths).unwrap();
    let tcp = tcp_with_catalog(&local, &workers, 4);

    // 1. Full ROLLUP parity (including NULL keys & partial-to-rollup dict unification).
    let rollup_sql = "SELECT cat, brand, product, yr, mo, SUM(COALESCE(amt, 0.00)) AS total \
                      FROM fact JOIN dim ON fact.item_sk = dim.item_sk \
                      GROUP BY ROLLUP(cat, brand, product, yr, mo)";
    assert_eq!(
        collect_formatted(&tcp, rollup_sql),
        collect_formatted(&local, rollup_sql)
    );

    // 2. DS67-shaped ROLLUP + RANK() OVER (PARTITION BY cat ORDER BY total DESC) <= 20.
    let ds67_like_sql = "SELECT * FROM ( \
        SELECT cat, brand, product, yr, mo, total, \
               RANK() OVER (PARTITION BY cat ORDER BY total DESC) AS rk \
        FROM ( \
            SELECT cat, brand, product, yr, mo, SUM(COALESCE(amt, 0.00)) AS total \
            FROM fact JOIN dim ON fact.item_sk = dim.item_sk \
            GROUP BY ROLLUP(cat, brand, product, yr, mo) \
        ) s \
    ) w WHERE rk <= 20 \
    ORDER BY cat NULLS FIRST, brand NULLS FIRST, product NULLS FIRST, \
             yr NULLS FIRST, mo NULLS FIRST, total NULLS FIRST, rk NULLS FIRST \
    LIMIT 100";
    assert_eq!(
        collect_formatted(&tcp, ds67_like_sql),
        collect_formatted(&local, ds67_like_sql)
    );
}
