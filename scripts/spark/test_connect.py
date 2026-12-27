#!/usr/bin/env python3
"""Exercise the .NET endpoint with a stock Spark 4.3 client in a separate process."""

from __future__ import annotations

import argparse
import json
import math
import os
import secrets
import subprocess
import sys
from collections.abc import Callable, Iterable, Iterator
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from typing import TYPE_CHECKING
from uuid import uuid4

if TYPE_CHECKING:
    import grpc
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.connect import proto as p


_Metadata = tuple[tuple[str, str], ...]


def expect_status(code: grpc.StatusCode, action: Callable[[], object]) -> None:
    import grpc

    try:
        action()
    except grpc.RpcError as error:
        assert error.code() == code, (error.code(), error.details())
    else:
        raise AssertionError(f"Expected Connect status {code}")


def run_protocol_checks(port: int, token: str, other_token: str) -> dict[str, bool]:
    import grpc
    import pyarrow as pa
    from pyspark.sql.connect import proto as p

    def headers(bearer: str) -> _Metadata:
        return (("authorization", f"Bearer {bearer}"),)

    alice, bob = headers(token), headers(other_token)
    session = str(uuid4())

    def version(observed: str = "") -> p.AnalyzePlanRequest:
        return p.AnalyzePlanRequest(
            session_id=session,
            client_observed_server_side_session_id=observed,
            spark_version=p.AnalyzePlanRequest.SparkVersion(),
        )

    def named_table(name: str) -> p.Relation:
        return p.Relation(read=p.Read(named_table=p.Read.NamedTable(unparsed_identifier=name)))

    def execution(root: p.Relation, operation: str | None = None) -> p.ExecutePlanRequest:
        return p.ExecutePlanRequest(session_id=session, operation_id=operation or str(uuid4()), plan=p.Plan(root=root))

    def release(operation: str) -> p.ReleaseExecuteRequest:
        return p.ReleaseExecuteRequest(
            session_id=session, operation_id=operation, release_all=p.ReleaseExecuteRequest.ReleaseAll()
        )

    def project(name: str, expression: p.Expression) -> p.Relation:
        return p.Relation(
            project=p.Project(
                input=named_table("orders"),
                expressions=[
                    p.Expression(alias=p.Expression.Alias(name=[name], expr=expression)),
                ],
            )
        )

    with grpc.insecure_channel(f"127.0.0.1:{port}", options=[("grpc.max_receive_message_length", 8 << 20)]) as channel:
        stub = p.SparkConnectServiceStub(channel)

        def analyze(request: p.AnalyzePlanRequest, metadata: _Metadata = alice) -> p.AnalyzePlanResponse:
            return stub.AnalyzePlan(request, timeout=5, metadata=metadata)

        def rows(root: p.Relation) -> list[p.ExecutePlanResponse]:
            return list(stub.ExecutePlan(execution(root), timeout=8, metadata=alice))

        expect_status(grpc.StatusCode.UNAUTHENTICATED, lambda: analyze(version(), ()))
        expect_status(grpc.StatusCode.UNAUTHENTICATED, lambda: analyze(version(), headers("invalid")))
        first = analyze(version()).server_side_session_id
        expect_status(grpc.StatusCode.NOT_FOUND, lambda: analyze(version(first), bob))
        release_session = p.ReleaseSessionRequest(session_id=session)
        expect_status(grpc.StatusCode.NOT_FOUND, lambda: stub.ReleaseSession(release_session, timeout=5, metadata=bob))
        expect_status(
            grpc.StatusCode.NOT_FOUND,
            lambda: stub.Interrupt(
                p.InterruptRequest(session_id=session, interrupt_type=p.InterruptRequest.INTERRUPT_TYPE_ALL),
                timeout=5,
                metadata=bob,
            ),
        )
        second = analyze(version(), bob).server_side_session_id
        assert second != first
        expect_status(grpc.StatusCode.FAILED_PRECONDITION, lambda: analyze(version(first), bob))
        assert stub.ReleaseSession(release_session, timeout=5, metadata=bob).server_side_session_id == second
        expect_status(grpc.StatusCode.NOT_FOUND, lambda: analyze(version(), bob))
        assert analyze(version(first)).server_side_session_id == first

        expect_status(grpc.StatusCode.NOT_FOUND, lambda: rows(named_table("unmounted")))
        invalid_source = p.Relation(
            read=p.Read(data_source=p.Read.DataSource(format="parquet", paths=["orders.parquet"]))
        )
        expect_status(grpc.StatusCode.UNIMPLEMENTED, lambda: rows(invalid_source))
        expect_status(grpc.StatusCode.RESOURCE_EXHAUSTED, lambda: rows(named_table("oversized")))
        stream_source = p.Relation(
            read=p.Read(is_streaming=True, named_table=p.Read.NamedTable(unparsed_identifier="orders"))
        )
        expect_status(
            grpc.StatusCode.UNIMPLEMENTED,
            lambda: analyze(
                p.AnalyzePlanRequest(
                    session_id=session, is_streaming=p.AnalyzePlanRequest.IsStreaming(plan=p.Plan(root=stream_source))
                )
            ),
        )
        expect_status(
            grpc.StatusCode.UNIMPLEMENTED,
            lambda: analyze(
                p.AnalyzePlanRequest(
                    session_id=session,
                    input_files=p.AnalyzePlanRequest.InputFiles(plan=p.Plan(root=named_table("orders"))),
                )
            ),
        )
        write_plan = p.Plan(command=p.Command(write_operation=p.WriteOperation(input=named_table("orders"))))
        expect_status(
            grpc.StatusCode.UNIMPLEMENTED,
            lambda: list(
                stub.ExecutePlan(p.ExecutePlanRequest(session_id=session, plan=write_plan), timeout=5, metadata=alice)
            ),
        )
        global_view_plan = p.Plan(
            command=p.Command(
                create_dataframe_view=p.CreateDataFrameViewCommand(
                    input=named_table("orders"), name="global_disallowed", is_global=True, replace=True
                )
            )
        )
        expect_status(
            grpc.StatusCode.UNIMPLEMENTED,
            lambda: list(
                stub.ExecutePlan(
                    p.ExecutePlanRequest(session_id=session, plan=global_view_plan), timeout=5, metadata=alice
                )
            ),
        )
        local_view_plan = p.Plan(
            command=p.Command(
                create_dataframe_view=p.CreateDataFrameViewCommand(
                    input=named_table("orders"), name="alice_private_view", is_global=False, replace=False
                )
            )
        )
        assert list(
            stub.ExecutePlan(p.ExecutePlanRequest(session_id=session, plan=local_view_plan), timeout=5, metadata=alice)
        )[-1].HasField("result_complete")
        expect_status(
            grpc.StatusCode.ALREADY_EXISTS,
            lambda: list(
                stub.ExecutePlan(
                    p.ExecutePlanRequest(session_id=session, plan=local_view_plan), timeout=5, metadata=alice
                )
            ),
        )
        bob_session = str(uuid4())
        bob_view_req = p.ExecutePlanRequest(session_id=bob_session, plan=p.Plan(root=named_table("alice_private_view")))
        expect_status(grpc.StatusCode.NOT_FOUND, lambda: list(stub.ExecutePlan(bob_view_req, timeout=5, metadata=bob)))
        stub.ReleaseSession(p.ReleaseSessionRequest(session_id=bob_session), timeout=5, metadata=bob)

        claimed = p.Expression(
            unresolved_attribute=p.Expression.UnresolvedAttribute(
                unparsed_identifier="amount",
                plan_id=9,
            )
        )
        expect_status(grpc.StatusCode.INVALID_ARGUMENT, lambda: rows(project("wrong_plan", claimed)))
        # H1: Range with step == 0 must fail closed.
        expect_status(
            grpc.StatusCode.INVALID_ARGUMENT,
            lambda: rows(p.Relation(range=p.Range(start=0, end=10, step=0))),
        )
        # C1: SQL injection via Decimal parameter must fail closed.
        injected_sql = p.Relation(
            sql=p.SQL(
                query="SELECT :d AS v",
                args={
                    "d": p.Expression.Literal(decimal=p.Expression.Literal.Decimal(value="1.0BD; DROP TABLE orders"))
                },
            )
        )
        expect_status(grpc.StatusCode.INVALID_ARGUMENT, lambda: rows(injected_sql))
        # H6: Decimal literal edge cases (small scaled 0.05@scale=0, scientific 1E-7, and out-of-range precision/scale).
        dec_small = rows(
            project(
                "d",
                p.Expression(
                    literal=p.Expression.Literal(
                        decimal=p.Expression.Literal.Decimal(value="0.05", precision=10, scale=0)
                    )
                ),
            )
        )
        dec_small_batches = [r.arrow_batch for r in dec_small if r.HasField("arrow_batch")]
        with pa.ipc.open_stream(dec_small_batches[0].data) as reader:
            assert next(reader).column(0)[0].as_py() == 0
        dec_sci = rows(
            project(
                "d",
                p.Expression(literal=p.Expression.Literal(decimal=p.Expression.Literal.Decimal(value="1E-7"))),
            )
        )
        dec_sci_batches = [r.arrow_batch for r in dec_sci if r.HasField("arrow_batch")]
        with pa.ipc.open_stream(dec_sci_batches[0].data) as reader:
            from decimal import Decimal

            assert next(reader).column(0)[0].as_py() == Decimal("0.0000001")
        expect_status(
            grpc.StatusCode.INVALID_ARGUMENT,
            lambda: rows(
                project(
                    "d",
                    p.Expression(
                        literal=p.Expression.Literal(
                            decimal=p.Expression.Literal.Decimal(value="1.0", precision=10, scale=1_000_000)
                        )
                    ),
                )
            ),
        )
        # H3: ShowString AnalyzePlan(Schema) must be lazy (never executing the oversized table read!).
        show_schema = analyze(
            p.AnalyzePlanRequest(
                session_id=session,
                schema=p.AnalyzePlanRequest.Schema(
                    plan=p.Plan(
                        root=p.Relation(
                            show_string=p.ShowString(input=named_table("oversized"), num_rows=5, truncate=20)
                        )
                    )
                ),
            )
        )
        assert show_schema.schema.schema.struct.fields[0].name == "show_string"
        # H5: window first(col, ignoreNulls=True) must fail closed with UNIMPLEMENTED.
        bad_win = p.Expression(
            window=p.Expression.Window(
                window_function=p.Expression(
                    unresolved_function=p.Expression.UnresolvedFunction(
                        function_name="first",
                        arguments=[
                            p.Expression(
                                unresolved_attribute=p.Expression.UnresolvedAttribute(unparsed_identifier="amount")
                            ),
                            p.Expression(literal=p.Expression.Literal(boolean=True)),
                        ],
                    )
                ),
                order_spec=[
                    p.Expression.SortOrder(
                        child=p.Expression(
                            unresolved_attribute=p.Expression.UnresolvedAttribute(unparsed_identifier="customer_id")
                        ),
                        direction=p.Expression.SortOrder.SORT_DIRECTION_ASCENDING,
                    )
                ],
            )
        )
        expect_status(grpc.StatusCode.UNIMPLEMENTED, lambda: rows(project("w", bad_win)))
        # M4: NAFill without cols and >1 values or Null value must fail closed.
        expect_status(
            grpc.StatusCode.INVALID_ARGUMENT,
            lambda: rows(
                p.Relation(
                    fill_na=p.NAFill(
                        input=named_table("orders"),
                        values=[p.Expression.Literal(integer=1), p.Expression.Literal(integer=2)],
                    )
                )
            ),
        )
        expect_status(
            grpc.StatusCode.INVALID_ARGUMENT,
            lambda: rows(
                p.Relation(
                    fill_na=p.NAFill(
                        input=named_table("orders"),
                        cols=["amount"],
                        values=[p.Expression.Literal(null=p.DataType(null=p.DataType.NULL()))],
                    )
                )
            ),
        )
        # M2: explode(lit(None)) must fail closed cleanly with INVALID_ARGUMENT.
        expect_status(
            grpc.StatusCode.INVALID_ARGUMENT,
            lambda: rows(
                p.Relation(
                    project=p.Project(
                        input=named_table("orders"),
                        expressions=[
                            p.Expression(
                                unresolved_function=p.Expression.UnresolvedFunction(
                                    function_name="explode",
                                    arguments=[
                                        p.Expression(
                                            literal=p.Expression.Literal(null=p.DataType(null=p.DataType.NULL()))
                                        )
                                    ],
                                )
                            )
                        ],
                    )
                )
            ),
        )
        # H2: LocalRelation with both data and schema (DDL + JSON with timestamp_ltz & 1-arg decimal(10)).
        raw_tbl = pa.table({"_1": pa.array([1, 2], pa.int64()), "_2": pa.array([10, 20], pa.int64())})
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, raw_tbl.schema) as writer:
            writer.write_table(raw_tbl)
        raw_ipc = sink.getvalue().to_pybytes()
        lr_ddl = rows(p.Relation(local_relation=p.LocalRelation(data=raw_ipc, schema="x INT, y DOUBLE")))
        lr_batches = [r.arrow_batch for r in lr_ddl if r.HasField("arrow_batch")]
        with pa.ipc.open_stream(lr_batches[0].data) as reader:
            assert reader.schema.names == ["x", "y"]
            assert reader.schema.field("x").type == pa.int32()
            assert reader.schema.field("y").type == pa.float64()
        json_schema = json.dumps(
            {
                "type": "struct",
                "fields": [
                    {"name": "d", "type": "decimal(10)", "nullable": True, "metadata": {}},
                    {"name": "ts", "type": "timestamp_ltz", "nullable": True, "metadata": {}},
                ],
            }
        )
        lr_empty_json = rows(p.Relation(local_relation=p.LocalRelation(schema=json_schema)))
        lr_empty_batches = [r.arrow_batch for r in lr_empty_json if r.HasField("arrow_batch")]
        with pa.ipc.open_stream(lr_empty_batches[0].data) as reader:
            assert reader.schema.field("d").type == pa.decimal128(10, 0)
            assert reader.schema.field("ts").type == pa.timestamp("us", tz="UTC")
        expect_status(
            grpc.StatusCode.UNIMPLEMENTED,
            lambda: rows(
                p.Relation(
                    join=p.Join(
                        left=named_table("orders"),
                        right=named_table("customers"),
                        join_type=p.Join.JOIN_TYPE_UNSPECIFIED,
                        using_columns=["customer_id"],
                    )
                )
            ),
        )
        nested = named_table("orders")
        for _ in range(29):
            nested = p.Relation(limit=p.Limit(input=nested, limit=1))
        expect_status(grpc.StatusCode.RESOURCE_EXHAUSTED, lambda: rows(nested))

        for field, literal, arrow_type, expected in (
            ("long_one", p.Expression.Literal(long=1), pa.int64(), 1),
            ("double_one", p.Expression.Literal(double=1.0), pa.float64(), 1.0),
            ("negative_zero", p.Expression.Literal(double=-0.0), pa.float64(), -0.0),
        ):
            responses = rows(project(field, p.Expression(literal=literal)))
            batches = [r.arrow_batch for r in responses if r.HasField("arrow_batch")]
            assert batches and responses[-1].HasField("result_complete")
            with pa.ipc.open_stream(batches[0].data) as reader:
                assert reader.schema.field(field).type == arrow_type
                value = next(reader).column(0)[0].as_py()
                assert value == expected
                if field == "negative_zero":
                    assert math.copysign(1, value) == -1

        overflow = p.Expression(
            unresolved_function=p.Expression.UnresolvedFunction(
                function_name="+",
                arguments=[
                    p.Expression(literal=p.Expression.Literal(long=2**63 - 1)),
                    p.Expression(literal=p.Expression.Literal(long=1)),
                ],
            )
        )
        expect_status(grpc.StatusCode.OUT_OF_RANGE, lambda: rows(project("overflow", overflow)))

        # Do not consume the Arrow payload. HTTP/2 flow control keeps all four executions admitted.
        operations = [str(uuid4()) for _ in range(4)]
        streams = []
        try:
            joined = p.Relation(
                join=p.Join(
                    left=named_table("slow"),
                    right=named_table("customers"),
                    join_type=p.Join.JOIN_TYPE_INNER,
                    using_columns=["customer_id"],
                )
            )
            for root, operation in zip([joined] + [named_table("slow")] * 3, operations, strict=True):
                stream = stub.ExecutePlan(execution(root, operation), timeout=20, metadata=alice)
                streams.append(stream)
                assert next(stream).HasField("schema")
            expect_status(grpc.StatusCode.RESOURCE_EXHAUSTED, lambda: analyze(version(first)))
            expect_status(grpc.StatusCode.RESOURCE_EXHAUSTED, lambda: rows(named_table("orders")))
            expect_status(
                grpc.StatusCode.NOT_FOUND, lambda: stub.ReleaseExecute(release(operations[0]), timeout=5, metadata=bob)
            )
            # Drain in-flight frames while the release RPC awaits teardown.
            # Waiting for the RPC first can deadlock on the HTTP/2 flow window.
            released = stub.ReleaseExecute.future(release(operations[0]), timeout=5, metadata=alice)
            expect_status(grpc.StatusCode.CANCELLED, lambda: list(streams[0]))
            assert released.result().operation_id == operations[0]
            assert analyze(version(first)).server_side_session_id == first
            interrupt = p.InterruptRequest(
                session_id=session,
                interrupt_type=p.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID,
                operation_id=operations[1],
            )
            expect_status(grpc.StatusCode.NOT_FOUND, lambda: stub.Interrupt(interrupt, timeout=5, metadata=bob))
            assert list(stub.Interrupt(interrupt, timeout=5, metadata=alice).interrupted_ids) == [operations[1]]
            expect_status(grpc.StatusCode.CANCELLED, lambda: list(streams[1]))
            reconnect = p.ReleaseSessionRequest(session_id=session, allow_reconnect=True)
            closed = stub.ReleaseSession.future(reconnect, timeout=5, metadata=alice)
            for stream in streams[2:]:
                expect_status(grpc.StatusCode.CANCELLED, lambda: list(stream))
            assert closed.result().server_side_session_id == first
        finally:
            for stream in streams:
                stream.cancel()

        expect_status(grpc.StatusCode.NOT_FOUND, lambda: analyze(version(first)))
        third = analyze(version()).server_side_session_id
        assert third not in (first, second)
        assert stub.ReleaseSession(release_session, timeout=5, metadata=alice).server_side_session_id == third
        assert stub.ReleaseSession(release_session, timeout=5, metadata=alice).server_side_session_id == third
        expect_status(grpc.StatusCode.NOT_FOUND, lambda: analyze(version()))

        # Phase 2: Operation tags, INTERRUPT_TYPE_TAG, and bounded ReattachExecute + ReleaseUntil.
        p2_session = str(uuid4())
        try:
            # Invalid comma tag must fail with INVALID_ARGUMENT.
            expect_status(
                grpc.StatusCode.INVALID_ARGUMENT,
                lambda: list(
                    stub.ExecutePlan(
                        p.ExecutePlanRequest(
                            session_id=p2_session,
                            plan=p.Plan(root=named_table("orders")),
                            tags=["bad,tag"],
                        ),
                        timeout=5,
                        metadata=alice,
                    )
                ),
            )
            tagged_op = str(uuid4())
            other_op = str(uuid4())
            tagged_stream = stub.ExecutePlan(
                p.ExecutePlanRequest(
                    session_id=p2_session,
                    operation_id=tagged_op,
                    plan=p.Plan(root=named_table("slow")),
                    tags=["wave2-tag"],
                ),
                timeout=20,
                metadata=alice,
            )
            other_stream = stub.ExecutePlan(
                p.ExecutePlanRequest(
                    session_id=p2_session,
                    operation_id=other_op,
                    plan=p.Plan(root=named_table("slow")),
                    tags=["keep-me"],
                ),
                timeout=20,
                metadata=alice,
            )
            try:
                assert next(tagged_stream).HasField("schema")
                assert next(other_stream).HasField("schema")
                tag_int = stub.Interrupt(
                    p.InterruptRequest(
                        session_id=p2_session,
                        interrupt_type=p.InterruptRequest.INTERRUPT_TYPE_TAG,
                        operation_tag="wave2-tag",
                    ),
                    timeout=5,
                    metadata=alice,
                )
                assert list(tag_int.interrupted_ids) == [tagged_op]
                expect_status(grpc.StatusCode.CANCELLED, lambda: list(tagged_stream))
                # Release the other stream cleanly.
                rel_other = stub.ReleaseExecute.future(
                    p.ReleaseExecuteRequest(
                        session_id=p2_session,
                        operation_id=other_op,
                        release_all=p.ReleaseExecuteRequest.ReleaseAll(),
                    ),
                    timeout=5,
                    metadata=alice,
                )
                expect_status(grpc.StatusCode.CANCELLED, lambda: list(other_stream))
                assert rel_other.result().operation_id == other_op
            finally:
                tagged_stream.cancel()
                other_stream.cancel()

            # Bounded ReattachExecute + ReleaseUntil across simulated disconnect.
            reattach_op = str(uuid4())
            reattach_req = p.ExecutePlanRequest(
                session_id=p2_session,
                operation_id=reattach_op,
                plan=p.Plan(root=named_table("orders")),
                request_options=[
                    p.ExecutePlanRequest.RequestOption(reattach_options=p.ReattachOptions(reattachable=True))
                ],
            )
            initial_stream = stub.ExecutePlan(reattach_req, timeout=10, metadata=alice)
            first_resp = next(initial_stream)
            assert first_resp.HasField("schema")
            # Duplicate operation_id must fail with ALREADY_EXISTS and must NOT evict the live op.
            expect_status(
                grpc.StatusCode.ALREADY_EXISTS,
                lambda: list(stub.ExecutePlan(reattach_req, timeout=5, metadata=alice)),
            )
            initial_stream.cancel()
            # Unmatched ReleaseUntil response_id must NOT evict the live reattachable op.
            stub.ReleaseExecute(
                p.ReleaseExecuteRequest(
                    session_id=p2_session,
                    operation_id=reattach_op,
                    release_until=p.ReleaseExecuteRequest.ReleaseUntil(response_id="nonexistent-response-id"),
                ),
                timeout=5,
                metadata=alice,
            )
            # Reattach from the first response ID and read remaining arrow batch + result_complete.
            resumed = list(
                stub.ReattachExecute(
                    p.ReattachExecuteRequest(
                        session_id=p2_session,
                        operation_id=reattach_op,
                        last_response_id=first_resp.response_id,
                    ),
                    timeout=10,
                    metadata=alice,
                )
            )
            assert any(r.HasField("arrow_batch") for r in resumed)
            assert resumed[-1].HasField("result_complete")
            # Release up to first_resp, then verify reattaching from the start fails with FAILED_PRECONDITION.
            stub.ReleaseExecute(
                p.ReleaseExecuteRequest(
                    session_id=p2_session,
                    operation_id=reattach_op,
                    release_until=p.ReleaseExecuteRequest.ReleaseUntil(response_id=first_resp.response_id),
                ),
                timeout=5,
                metadata=alice,
            )
            expect_status(
                grpc.StatusCode.FAILED_PRECONDITION,
                lambda: list(
                    stub.ReattachExecute(
                        p.ReattachExecuteRequest(session_id=p2_session, operation_id=reattach_op),
                        timeout=5,
                        metadata=alice,
                    )
                ),
            )
            # Releasing through the final response cleans up the operation.
            stub.ReleaseExecute(
                p.ReleaseExecuteRequest(
                    session_id=p2_session,
                    operation_id=reattach_op,
                    release_until=p.ReleaseExecuteRequest.ReleaseUntil(response_id=resumed[-1].response_id),
                ),
                timeout=5,
                metadata=alice,
            )
            expect_status(
                grpc.StatusCode.NOT_FOUND,
                lambda: list(
                    stub.ReattachExecute(
                        p.ReattachExecuteRequest(session_id=p2_session, operation_id=reattach_op),
                        timeout=5,
                        metadata=alice,
                    )
                ),
            )
            # Raw WriteOperationV2 MODE_OVERWRITE without overwrite_condition must fail closed (INVALID_ARGUMENT).
            expect_status(
                grpc.StatusCode.INVALID_ARGUMENT,
                lambda: list(
                    stub.ExecutePlan(
                        p.ExecutePlanRequest(
                            session_id=p2_session,
                            plan=p.Plan(
                                command=p.Command(
                                    write_operation_v2=p.WriteOperationV2(
                                        input=named_table("orders"),
                                        table_name="lake_rw.sales.events",
                                        mode=p.WriteOperationV2.MODE_OVERWRITE,
                                    )
                                )
                            ),
                        ),
                        timeout=5,
                        metadata=alice,
                    )
                ),
            )
        finally:
            stub.ReleaseSession(p.ReleaseSessionRequest(session_id=p2_session), timeout=5, metadata=alice)
    return {
        "separate_tokens": True,
        "release_and_reconnect": True,
        "bounded_concurrency": True,
        "literal_types_and_signed_zero": True,
        "stable_error_statuses": True,
        "join_cancellation": True,
        "targeted_interrupt": True,
        "tag_interrupt": True,
        "reattachable_execute": True,
        "blocked_commands_and_paths": True,
        "temp_view_isolation": True,
    }


def run_client(output: Path) -> None:
    from pyspark import SparkContext
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StructField, StructType

    port = int(os.environ["REPARK_CONNECT_TEST_PORT"])
    token = os.environ["REPARK_CONNECT_TOKEN"]
    assert SparkContext._gateway is None
    spark = SparkSession.builder.remote(f"sc://localhost:{port}/;token={token}").getOrCreate()
    result: dict[str, object] = {}
    try:
        assert spark.version == "4.3.0"
        schema = StructType([StructField("customer_id", LongType()), StructField("amount", LongType())])
        table = spark.table("orders")
        projected = table.filter(F.col("amount") > 0).select("customer_id", "amount").orderBy("customer_id", "amount")
        assert projected.schema == schema
        rows = [tuple(row) for row in projected.collect()]
        assert rows == [(None, 8), (1, 2), (1, 2), (2, 5), (4, 9007199254740993)]
        empty = table.filter(F.col("amount") < -100).select("customer_id", "amount")
        assert empty.schema == schema
        assert empty.collect() == []
        result["projected"] = {"schema": projected.schema.jsonValue(), "rows": rows}
        result["empty"] = {"schema": empty.schema.jsonValue(), "rows": []}

        grouped = spark.sql(
            "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY customer_id"
        )
        assert grouped.schema == StructType([StructField("customer_id", LongType()), StructField("total", LongType())])
        totals = [tuple(row) for row in grouped.collect()]
        assert totals == [(None, 8), (1, 0), (2, 5), (3, None), (4, 9007199254740993)]
        result["grouped"] = {"schema": grouped.schema.jsonValue(), "rows": totals}
        result["dataframe"] = run_dataframe_checks(spark, table)
        result["spark_version"] = spark.version
    finally:
        spark.stop()
    assert not any(module == "repark_dotnet" or module.startswith("repark_dotnet.") for module in sys.modules)
    assert SparkContext._gateway is None
    assert SparkContext._active_spark_context is None
    result["session_stopped"] = True
    result["protocol_checks"] = run_protocol_checks(port, token, os.environ["REPARK_CONNECT_OTHER_TOKEN"])
    (output / "verification.json").write_text(json.dumps(result, indent=2) + "\n")


def run_dataframe_checks(spark: SparkSession, orders: DataFrame) -> dict[str, object]:
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    def tuples(query: DataFrame) -> list[tuple[object, ...]]:
        return [tuple(row) for row in query.collect()]

    grouped = orders.groupBy("customer_id").agg(F.count("*").alias("rows"), F.sum("amount").alias("total"))
    grouped = grouped.orderBy(F.col("customer_id").asc_nulls_last())
    assert grouped.schema == StructType(
        [
            StructField("customer_id", LongType()),
            StructField("rows", LongType(), False),
            StructField("total", LongType()),
        ]
    )
    totals = [(1, 3, 0), (2, 1, 5), (3, 1, None), (4, 1, 9007199254740993), (None, 1, 8)]
    assert tuples(grouped) == totals
    assert orders.count() == 7
    unique = orders.groupBy("customer_id").agg(F.count_distinct("amount").alias("unique_amounts"))
    assert tuples(unique.orderBy("customer_id")) == [(None, 1), (1, 2), (2, 1), (3, 0), (4, 1)]
    assert tuples(orders.select("customer_id").groupBy("customer_id").count().orderBy("customer_id")) == [
        (None, 1),
        (1, 3),
        (2, 1),
        (3, 1),
        (4, 1),
    ]

    ids = orders.select("customer_id")
    keys = orders.filter(F.col("customer_id") == 1).limit(2).select(F.col("customer_id").alias("id"))
    assert tuples(ids.intersect(keys)) == [(1,)]
    assert tuples(ids.intersectAll(keys)) == [(1,), (1,)]
    assert tuples(ids.subtract(keys).orderBy("customer_id")) == [(None,), (2,), (3,), (4,)]
    assert tuples(ids.exceptAll(keys).orderBy("customer_id")) == [(None,), (1,), (2,), (3,), (4,)]

    customers = spark.table("customers")
    joined = orders.join(customers, "customer_id", "left").orderBy("customer_id", "amount", "label")
    left_rows = [
        (None, 8, None),
        (1, -4, "a"),
        (1, -4, "b"),
        (1, 2, "a"),
        (1, 2, "a"),
        (1, 2, "b"),
        (1, 2, "b"),
        (2, 5, "c"),
        (3, None, None),
        (4, 9007199254740993, None),
    ]
    assert joined.schema == StructType(
        [
            StructField("customer_id", LongType()),
            StructField("amount", LongType()),
            StructField("label", StringType()),
        ]
    )
    assert tuples(joined.select("*")) == left_rows
    semi = orders.join(customers, "customer_id", "left_semi")
    anti = orders.join(customers, orders["customer_id"] == customers["customer_id"], "left_anti")
    assert semi.schema == anti.schema == orders.schema
    assert tuples(semi.orderBy("customer_id", "amount")) == [(1, -4), (1, 2), (1, 2), (2, 5)]
    assert tuples(anti.orderBy("customer_id")) == [(None, 8), (3, None), (4, 9007199254740993)]
    names = customers.select(
        F.when(F.col("customer_id").isNull(), "missing")
        .when(F.length("label") == 1, F.upper(F.trim("label")))
        .otherwise(F.lower("label"))
        .alias("name")
    )
    assert tuples(names.orderBy("name")) == [("A",), ("B",), ("C",), ("D",), ("missing",)]
    calendar = orders.limit(1).select(F.lit("2024-02-29").cast("date").alias("d"))
    assert tuples(calendar.select(F.year("d"), F.month("d"), F.dayofmonth("d"))) == [(2024, 2, 29)]
    transformed = calendar.select(
        F.datediff(F.last_day(F.add_months("d", 1)), "d").alias("days"),
        F.substring(F.lpad(F.lit("🍎"), 3, "xy"), 2, 2).alias("slice"),
        F.concat_ws("-", F.lit("x"), F.lit("y")).alias("label"),
    )
    assert tuples(transformed) == [(31, "y🍎", "x-y")]
    assert tuples(spark.sql("SELECT * FROM (SELECT amount FROM orders ORDER BY amount DESC LIMIT 1) AS top")) == [
        (9007199254740993,)
    ]
    right_rows = left_rows[1:8] + [(5, None, "d")]
    right_joined = orders.join(customers, "customer_id", "right").orderBy(
        F.col("customer_id").asc_nulls_last(), "amount", "label"
    )
    assert tuples(right_joined) == right_rows + [(None, None, "null")]
    assert tuples(
        orders.join(customers, "customer_id", "left")
        .select(orders["customer_id"].alias("order_key"), customers["customer_id"].alias("matched_key"))
        .distinct()
        .orderBy("order_key")
    ) == [(None, None), (1, 1), (2, 2), (3, None), (4, None)]

    left, right = orders.alias("l"), orders.alias("r")
    self_join = left.join(right, left["customer_id"] == right["customer_id"])
    assert self_join.schema.names == ["customer_id", "amount", "customer_id", "amount"]
    direct_rows = tuples(self_join)
    assert len(direct_rows) == 12 and all(row[0] == row[2] for row in direct_rows)
    qualified = (
        self_join.select(
            F.col("l.customer_id").alias("key"), left["amount"].alias("low"), right["amount"].alias("high")
        )
        .filter(F.col("low") < F.col("high"))
        .orderBy("key", "low", "high")
    )
    assert tuples(qualified) == [(1, -4, 2), (1, -4, 2)]
    assert tuples(self_join.select("l.*").distinct().orderBy("customer_id", "amount")) == [
        (1, -4),
        (1, 2),
        (2, 5),
        (3, None),
        (4, 9007199254740993),
    ]
    both_keys = left.join(right, [left["customer_id"] == right["customer_id"], left["amount"] == right["amount"]])
    assert both_keys.count() == 7

    original = orders.select("customer_id", "amount")
    swapped = orders.select("amount", "customer_id")
    union = original.unionByName(swapped).distinct().orderBy("customer_id", "amount")
    assert tuples(union) == [(None, 8), (1, -4), (1, 2), (2, 5), (3, None), (4, 9007199254740993)]
    assert original.union(original).count() == 14
    renamed = original.withColumnsRenamed({"customer_id": "amount", "amount": "customer_id"})
    assert tuples(renamed.orderBy("amount", "customer_id")) == [
        (None, 8),
        (1, -4),
        (1, 2),
        (1, 2),
        (2, 5),
        (3, None),
        (4, 9007199254740993),
    ]

    changed = orders.withColumns({"customer_id": F.col("amount"), "amount": F.col("customer_id")})
    changed = changed.withColumn("as_double", F.col("amount").cast("double")).drop("amount")
    assert tuples(changed.filter(F.col("as_double").isNotNull()).orderBy(F.col("customer_id").desc_nulls_first())) == [
        (None, 3.0),
        (9007199254740993, 4.0),
        (5, 2.0),
        (2, 1.0),
        (2, 1.0),
        (-4, 1.0),
    ]

    # Per-session temp views: create, query via SQL & DataFrame, replace, and drop.
    orders.filter(F.col("amount") > 0).createTempView("positive_orders")
    assert tuples(
        spark.sql(
            "SELECT customer_id, SUM(amount) AS total FROM positive_orders GROUP BY customer_id ORDER BY customer_id"
        )
    ) == [(None, 8), (1, 4), (2, 5), (4, 9007199254740993)]
    orders.filter(F.col("amount") > 4).createOrReplaceTempView("positive_orders")
    assert tuples(spark.table("positive_orders").orderBy("customer_id")) == [(None, 8), (2, 5), (4, 9007199254740993)]
    assert spark.catalog.dropTempView("positive_orders") is True
    assert spark.catalog.dropTempView("positive_orders") is False

    # Mounted Iceberg V3 catalog reads (including Puffin Deletion Vectors and VERSION AS OF time travel).
    iceberg_snap1 = os.environ.get("REPARK_CONNECT_ICEBERG_SNAP1")
    iceberg_verified = False
    if iceberg_snap1:
        events = spark.table("lake.sales.events")
        assert tuples(events.orderBy("id")) == [(1, "east", 10), (3, "east", 30), (4, "west", 40)]
        assert tuples(
            spark.sql("SELECT region, SUM(amount) AS total FROM lake.sales.events GROUP BY region ORDER BY region")
        ) == [("east", 40), ("west", 40)]
        assert tuples(
            spark.sql(f"SELECT id, amount FROM lake.sales.events VERSION AS OF {iceberg_snap1} ORDER BY id")
        ) == [(1, 10), (2, 20)]
        events.filter(F.col("amount") >= 30).createOrReplaceTempView("large_events")
        assert tuples(spark.sql("SELECT id, region FROM large_events ORDER BY id")) == [(3, "east"), (4, "west")]
        assert spark.catalog.dropTempView("large_events") is True
        iceberg_verified = True

    # Connect parity for FULL OUTER / CROSS joins, CTEs + JOIN ON, windows, complex constructors, aggregates.
    from pyspark.sql import Window as ConnectWindow

    full_join_rows = tuples(
        orders.join(customers, on="customer_id", how="full").orderBy("customer_id", "amount", "label")
    )
    assert any(r[0] == 5 and r[1] is None and r[2] == "d" for r in full_join_rows)
    assert any(r[0] == 3 and r[2] is None for r in full_join_rows)
    assert orders.limit(2).crossJoin(customers.limit(2)).count() == 4

    cte_rows = tuples(
        spark.sql(
            """
            WITH big AS (SELECT customer_id, amount FROM orders WHERE amount > 0)
            SELECT c.customer_id, c.label, SUM(b.amount) AS total
            FROM customers c
            LEFT JOIN big b ON c.customer_id = b.customer_id
            WHERE c.customer_id IS NOT NULL
            GROUP BY c.customer_id, c.label
            ORDER BY c.customer_id, c.label
            """
        )
    )
    assert cte_rows == [(1, "a", 4), (1, "b", 4), (2, "c", 5), (5, "d", None)]

    win_spec = ConnectWindow.partitionBy("customer_id").orderBy(F.col("amount").asc_nulls_last())
    win_rows = tuples(
        orders.filter(F.col("customer_id") == 1)
        .select(
            "amount",
            F.ntile(2).over(win_spec).alias("nt"),
            F.percent_rank().over(win_spec).alias("pr"),
            F.cume_dist().over(win_spec).alias("cd"),
        )
        .orderBy("amount")
    )
    assert [(r[0], r[1], round(float(str(r[2])), 6), round(float(str(r[3])), 6)) for r in win_rows] == [
        (-4, 1, 0.0, round(1 / 3, 6)),
        (2, 1, 0.5, 1.0),
        (2, 2, 0.5, 1.0),
    ]

    distinct_median_set_aggs = tuples(
        orders.filter(F.col("customer_id") == 1)
        .groupBy("customer_id")
        .agg(
            F.approx_count_distinct("amount").alias("acd"),
            F.median("amount").alias("med"),
            F.collect_set("amount").alias("amt_set"),
        )
        .select("customer_id", "acd", "med", F.size("amt_set").alias("set_sz"))
    )
    assert distinct_median_set_aggs == [(1, 2, 2.0, 2)]

    # Fail-closed read-only catalog rejects DML; authorized writable catalog accepts INSERT/UPDATE/DELETE/MERGE.
    iceberg_dml_verified = False
    if iceberg_snap1:
        try:
            spark.sql("DELETE FROM lake.sales.events WHERE id = 1").collect()
            raise AssertionError("Read-only Connect catalog unexpectedly allowed DELETE")
        except Exception as err:
            assert "PERMISSION_DENIED" in str(err) or "read-only" in str(err).lower(), err

        spark.sql("INSERT INTO lake_rw.sales.events SELECT 5 AS id, 'north' AS region, 50 AS amount").collect()
        spark.sql("UPDATE lake_rw.sales.events SET amount = 55 WHERE id = 5").collect()
        spark.sql("DELETE FROM lake_rw.sales.events WHERE id = 1").collect()
        spark.sql(
            """
            MERGE INTO lake_rw.sales.events t
            USING (
                SELECT CAST(3 AS BIGINT) AS id, 'east' AS region, CAST(33 AS BIGINT) AS amount
                UNION ALL
                SELECT CAST(6 AS BIGINT) AS id, 'south' AS region, CAST(60 AS BIGINT) AS amount
            ) s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET amount = s.amount
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()
        assert tuples(spark.sql("SELECT id, region, amount FROM lake_rw.sales.events ORDER BY id")) == [
            (3, "east", 33),
            (4, "west", 40),
            (5, "north", 55),
            (6, "south", 60),
        ]
        # Spark 4.3 INSERT BY NAME with omitted nullable column
        spark.sql(
            "INSERT INTO lake_rw.sales.events BY NAME SELECT CAST(7 AS BIGINT) AS id, 'south' AS region"
        ).collect()
        assert tuples(spark.sql("SELECT id, region, amount FROM lake_rw.sales.events WHERE id = 7")) == [
            (7, "south", None),
        ]
        # Static partition INSERT append, invalid full-width/non-identity rejections, and static OVERWRITE
        spark.sql(
            "INSERT INTO lake_rw.sales.part_events PARTITION (region='west') SELECT CAST(2 AS BIGINT), CAST(20 AS BIGINT)"
        ).collect()
        for bad_sql in (
            "INSERT INTO lake_rw.sales.part_events PARTITION (region='west') SELECT CAST(9 AS BIGINT), 'east', CAST(90 AS BIGINT)",
            "INSERT INTO lake_rw.sales.part_events PARTITION (id=9) SELECT 'west', CAST(90 AS BIGINT)",
        ):
            try:
                spark.sql(bad_sql).collect()
                raise AssertionError(f"Connect unexpectedly accepted invalid static partition SQL: {bad_sql}")
            except Exception as err:
                assert "INVALID_ARGUMENT" in str(err) or "INSERT PARTITION" in str(err), err
        spark.sql(
            "INSERT OVERWRITE lake_rw.sales.part_events PARTITION (region='west') SELECT CAST(20 AS BIGINT), CAST(200 AS BIGINT)"
        ).collect()
        assert tuples(spark.sql("SELECT id, region, amount FROM lake_rw.sales.part_events ORDER BY id")) == [
            (1, "east", 10),
            (20, "west", 200),
        ]
        # Iceberg metadata tables (.snapshots, .history) & DDL/SHOW/DESCRIBE via Connect
        snaps = tuples(spark.sql("SELECT snapshot_id FROM lake.sales.events.snapshots"))
        assert len(snaps) >= 2
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake_rw.connect_ddl").collect()
        spark.sql(
            "CREATE TABLE IF NOT EXISTS lake_rw.connect_ddl.demo (id BIGINT, name STRING, meta STRUCT<k:STRING,v:INT>) "
            "USING iceberg PARTITIONED BY (name)"
        ).collect()
        spark.sql(
            "INSERT INTO lake_rw.connect_ddl.demo SELECT CAST(10 AS BIGINT), 'ok', NAMED_STRUCT('k', 'a', 'v', 1)"
        ).collect()
        assert tuples(spark.sql("SELECT id, name FROM lake_rw.connect_ddl.demo")) == [(10, "ok")]
        shown_tables = [r.tableName for r in spark.sql("SHOW TABLES IN lake_rw.connect_ddl").collect()]
        assert "demo" in shown_tables
        described = [(r.col_name, r.data_type) for r in spark.sql("DESCRIBE lake_rw.connect_ddl.demo").collect()]
        assert ("id", "long") in described and ("name", "string") in described
        # H4: DESCRIBE must recursively format nested IcebergType.
        assert ("meta", "struct<k:string,v:int>") in described
        # M5 & H4: listColumns reflects isPartition from default partition spec.
        demo_cols = {c.name: c for c in spark.catalog.listColumns("lake_rw.connect_ddl.demo")}
        assert demo_cols["name"].isPartition is True and demo_cols["id"].isPartition is False
        # Phase 2: DESCRIBE EXTENDED, CTAS, CREATE OR REPLACE TABLE, and DataFrameWriterV2 via Connect.
        ext_rows = [
            (r.col_name, r.data_type) for r in spark.sql("DESCRIBE EXTENDED lake_rw.connect_ddl.demo").collect()
        ]
        assert ("# Detailed Table Information", "") in ext_rows
        assert ("Provider", "iceberg") in ext_rows
        assert not any(v.startswith("/") for _, v in ext_rows)

        spark.sql(
            "CREATE TABLE lake_rw.connect_ddl.ctas_demo USING iceberg AS SELECT id, name FROM lake_rw.connect_ddl.demo"
        ).collect()
        assert tuples(spark.sql("SELECT id, name FROM lake_rw.connect_ddl.ctas_demo")) == [(10, "ok")]
        spark.sql(
            "CREATE OR REPLACE TABLE lake_rw.connect_ddl.ctas_demo USING iceberg AS "
            "SELECT CAST(99 AS BIGINT) AS id, 'replaced' AS name"
        ).collect()
        assert tuples(spark.sql("SELECT id, name FROM lake_rw.connect_ddl.ctas_demo")) == [(99, "replaced")]

        v2_src = spark.createDataFrame([(1, "east", 10), (2, "west", 20)], "id BIGINT, region STRING, amount BIGINT")
        v2_src.writeTo("lake_rw.connect_ddl.v2_tbl").using("iceberg").partitionedBy("region").create()
        spark.createDataFrame([(3, "east", 30)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.connect_ddl.v2_tbl"
        ).append()
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl").orderBy("id")) == [
            (1, "east", 10),
            (2, "west", 20),
            (3, "east", 30),
        ]
        spark.createDataFrame([(4, "west", 40)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.connect_ddl.v2_tbl"
        ).overwritePartitions()
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl").orderBy("id")) == [
            (1, "east", 10),
            (3, "east", 30),
            (4, "west", 40),
        ]
        spark.createDataFrame([(7, "north", 70)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.connect_ddl.v2_tbl"
        ).overwrite(F.lit(True))
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl").orderBy("id")) == [(7, "north", 70)]
        spark.createDataFrame([(8, "south", 80)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.connect_ddl.v2_tbl"
        ).using("iceberg").createOrReplace()
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl").orderBy("id")) == [(8, "south", 80)]

        # Track 2: WriteOperationV2 predicate overwrite(condition), ALTER TABLE DDL, SHOW TBLPROPERTIES,
        # TRUNCATE TABLE, and MERGE with source column aliases.
        spark.createDataFrame(
            [(1, "east", 10), (2, "west", 20), (3, "west", 30)], "id BIGINT, region STRING, amount BIGINT"
        ).writeTo("lake_rw.connect_ddl.v2_tbl").using("iceberg").createOrReplace()
        spark.createDataFrame([(20, "west", 200)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.connect_ddl.v2_tbl"
        ).overwrite(F.col("region") == F.lit("west"))
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl").orderBy("id")) == [
            (1, "east", 10),
            (20, "west", 200),
        ]
        # Audit regressions: WriteOperationV2 preserves logical column names on projected DFs,
        # handles tableProperty("format-version", "3"), PlanId overwrite predicates, invalid options/props,
        # and scoped SHOW NAMESPACES IN catalog.parent.
        proj_df = spark.table("lake_rw.connect_ddl.v2_tbl").select(
            (F.col("id") + F.lit(100)).alias("id"),
            F.col("region").alias("region"),
            (F.col("amount") * F.lit(2)).alias("amount"),
        )
        proj_df.writeTo("lake_rw.connect_ddl.v2_proj").using("iceberg").tableProperty("format-version", "3").create()
        assert spark.table("lake_rw.connect_ddl.v2_proj").schema.names == ["id", "region", "amount"]
        spark.table("lake_rw.connect_ddl.v2_tbl").filter(F.col("id") == 1).select(
            (F.col("id") + F.lit(200)).alias("id"),
            F.lit("south").alias("region"),
            F.lit(500).alias("amount"),
        ).writeTo("lake_rw.connect_ddl.v2_proj").append()
        v2_proj_tbl = spark.table("lake_rw.connect_ddl.v2_proj")
        spark.createDataFrame([(120, "west", 999)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.connect_ddl.v2_proj"
        ).overwrite(v2_proj_tbl["region"] == F.lit("west"))
        assert tuples(spark.table("lake_rw.connect_ddl.v2_proj").orderBy("id")) == [
            (101, "east", 20),
            (120, "west", 999),
            (201, "south", 500),
        ]
        assert tuples(spark.sql("SHOW NAMESPACES IN lake_rw.connect_ddl")) == []
        for bad_write in (
            lambda: (
                proj_df.writeTo("lake_rw.connect_ddl.v2_bad_fv")
                .using("iceberg")
                .tableProperty("format-version", "99")
                .create()
            ),
            lambda: (
                proj_df.writeTo("lake_rw.connect_ddl.v2_bad_opt").using("iceberg").option("unknown-opt", "1").create()
            ),
            lambda: spark.sql(
                "ALTER TABLE lake_rw.connect_ddl.v2_proj SET TBLPROPERTIES ('s3.endpoint' = 'http://127.0.0.1:9999')"
            ).collect(),
        ):
            try:
                bad_write()
                raise AssertionError("Connect unexpectedly accepted invalid WriteOperationV2/property setting")
            except Exception as err:
                assert any(
                    tok in str(err) for tok in ("INVALID_ARGUMENT", "UNIMPLEMENTED", "PERMISSION_DENIED", "Unsupported")
                ), err
        # MERGE with source column aliases
        spark.sql(
            """
            MERGE INTO lake_rw.connect_ddl.v2_tbl t
            USING (
                SELECT CAST(1 AS BIGINT), 'east', CAST(15 AS BIGINT)
                UNION ALL
                SELECT CAST(21 AS BIGINT), 'north', CAST(210 AS BIGINT)
            ) AS s(sid, sreg, samt)
            ON t.id = s.sid
            WHEN MATCHED THEN UPDATE SET amount = s.samt
            WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.sid, s.sreg, s.samt)
            """
        ).collect()
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl").orderBy("id")) == [
            (1, "east", 15),
            (20, "west", 200),
            (21, "north", 210),
        ]
        # ALTER TABLE: schema evolution, partition evolution, properties + SHOW TBLPROPERTIES, TRUNCATE, RENAME
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl ADD COLUMN note STRING").collect()
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl RENAME COLUMN note TO memo").collect()
        assert "memo" in [c.name for c in spark.catalog.listColumns("lake_rw.connect_ddl.v2_tbl")]
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl DROP COLUMN memo").collect()
        assert "memo" not in [c.name for c in spark.catalog.listColumns("lake_rw.connect_ddl.v2_tbl")]
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl SET TBLPROPERTIES ('owner' = 'connect-qa')").collect()
        props_all = {row[0]: row[1] for row in tuples(spark.sql("SHOW TBLPROPERTIES lake_rw.connect_ddl.v2_tbl"))}
        assert props_all.get("owner") == "connect-qa"
        assert tuples(spark.sql("SHOW TBLPROPERTIES lake_rw.connect_ddl.v2_tbl ('owner')")) == [("owner", "connect-qa")]
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl UNSET TBLPROPERTIES ('owner')").collect()
        props_after = {row[0]: row[1] for row in tuples(spark.sql("SHOW TBLPROPERTIES lake_rw.connect_ddl.v2_tbl"))}
        assert "owner" not in props_after
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl ADD PARTITION FIELD region").collect()
        assert {c.name: c.isPartition for c in spark.catalog.listColumns("lake_rw.connect_ddl.v2_tbl")}[
            "region"
        ] is True
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl DROP PARTITION FIELD region").collect()
        spark.sql("TRUNCATE TABLE lake_rw.connect_ddl.v2_tbl").collect()
        assert tuples(spark.table("lake_rw.connect_ddl.v2_tbl")) == []
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl RENAME TO lake_rw.connect_ddl.v2_tbl_renamed").collect()
        assert spark.catalog.tableExists("lake_rw.connect_ddl.v2_tbl_renamed")
        assert not spark.catalog.tableExists("lake_rw.connect_ddl.v2_tbl")
        spark.sql("ALTER TABLE lake_rw.connect_ddl.v2_tbl_renamed RENAME TO lake_rw.connect_ddl.v2_tbl").collect()

        # Binary length/octet_length and struct cast to string over Connect
        bs_row = spark.sql(
            "SELECT LENGTH(X'010203') AS bl, OCTET_LENGTH('café') AS so, "
            "CAST(NAMED_STRUCT('a', 1, 'b', CAST(NULL AS STRING)) AS STRING) AS st"
        ).collect()[0]
        assert (bs_row.bl, bs_row.so, bs_row.st) == (3, 5, "{1, null}")

        # Read-only catalog rejects WriteOperationV2 and ALTER TABLE fail-closed.
        try:
            v2_src.writeTo("lake.sales.v2_denied").using("iceberg").create()
            raise AssertionError("Read-only Connect catalog unexpectedly allowed WriteOperationV2")
        except Exception as err:
            assert "PERMISSION_DENIED" in str(err) or "read-only" in str(err).lower(), err
        try:
            spark.sql("ALTER TABLE lake.sales.events SET TBLPROPERTIES ('owner' = 'nope')").collect()
            raise AssertionError("Read-only Connect catalog unexpectedly allowed ALTER TABLE")
        except Exception as err:
            assert "PERMISSION_DENIED" in str(err) or "read-only" in str(err).lower(), err

        # Unsupported LOCATION / WRITE ORDERED BY remain rejected fail-closed.
        for unsupported_ddl in (
            "CREATE TABLE lake_rw.connect_ddl.bad2 (id BIGINT) USING iceberg LOCATION '/tmp/nowhere'",
            "CREATE TABLE lake_rw.connect_ddl.bad3 (id BIGINT) USING iceberg WRITE ORDERED BY id",
        ):
            try:
                spark.sql(unsupported_ddl).collect()
                raise AssertionError(f"Connect unexpectedly accepted unsupported DDL: {unsupported_ddl}")
            except Exception as err:
                assert "UNIMPLEMENTED" in str(err) or "Unsupported" in str(err), err
        spark.sql("DROP TABLE IF EXISTS lake_rw.connect_ddl.v2_proj").collect()
        spark.sql("DROP TABLE IF EXISTS lake_rw.connect_ddl.v2_tbl").collect()
        spark.sql("DROP TABLE IF EXISTS lake_rw.connect_ddl.ctas_demo").collect()
        spark.sql("DROP TABLE IF EXISTS lake_rw.connect_ddl.demo").collect()
        spark.sql("DROP NAMESPACE IF EXISTS lake_rw.connect_ddl").collect()
        iceberg_dml_verified = True

    # Connect parity: range, LocalRelation, offset+limit, tail, toDF, subset dropDuplicates,
    # unionByName(allowMissingColumns=True), na.fill/na.drop, unpivot, monotonically_increasing_id,
    # explode, isin/between/like/ilike/eqNullSafe, parameterized SQL, catalog RPCs, and explain.
    assert tuples(spark.range(2, 10, 2)) == [(2,), (4,), (6,), (8,)]
    assert tuples(spark.range(0, 6).offset(2).limit(2)) == [(2,), (3,)]
    assert [tuple(r) for r in spark.range(0, 5).tail(2)] == [(3,), (4,)]
    local_df = spark.createDataFrame([(1, "Alpha", 10.5), (2, "beta", None), (2, "beta2", 20.0)], ["k", "s", "v"])
    assert tuples(local_df.toDF("a", "b", "c").orderBy("a", "b")) == [
        (1, "Alpha", 10.5),
        (2, "beta", None),
        (2, "beta2", 20.0),
    ]
    assert len(local_df.dropDuplicates(["k"]).collect()) == 2
    u1 = spark.createDataFrame([(1, "x")], ["id", "a"])
    u2 = spark.createDataFrame([(2, 99)], ["id", "b"])
    assert tuples(u1.unionByName(u2, allowMissingColumns=True).orderBy("id")) == [(1, "x", None), (2, None, 99)]
    assert tuples(local_df.na.fill({"v": 0.0}).orderBy("k", "s")) == [
        (1, "Alpha", 10.5),
        (2, "beta", 0.0),
        (2, "beta2", 20.0),
    ]
    assert len(local_df.na.drop(subset=["v"]).collect()) == 2
    wide = spark.createDataFrame([(1, 10, 20)], ["id", "q1", "q2"])
    assert tuples(wide.unpivot(["id"], ["q1", "q2"], "q", "val").orderBy("q")) == [(1, "q1", 10), (1, "q2", 20)]
    assert tuples(spark.range(0, 3).withColumn("rid", F.monotonically_increasing_id())) == [(0, 0), (1, 1), (2, 2)]
    pred_rows = tuples(
        local_df.filter(
            F.col("k").isin(1, 2) & F.col("k").between(1, 2) & F.col("s").ilike("alp%") & F.col("k").eqNullSafe(1)
        )
    )
    assert pred_rows == [(1, "Alpha", 10.5)]
    arr_df = spark.range(1).select(F.explode(F.array(F.lit(10), F.lit(20))).alias("item"))
    assert tuples(arr_df) == [(10,), (20,)]
    assert tuples(spark.sql("SELECT customer_id FROM orders WHERE customer_id = :cid", args={"cid": 2})) == [(2,)]
    assert spark.catalog.tableExists("orders")
    assert spark.catalog.tableExists("spark_catalog.default.orders")
    assert spark.catalog.databaseExists("default")
    assert spark.catalog.databaseExists("spark_catalog.default")
    assert any(t.name == "orders" for t in spark.catalog.listTables("default"))
    assert any(t.name == "orders" for t in spark.catalog.listTables("spark_catalog.default"))
    assert any(c.name == "customer_id" for c in spark.catalog.listColumns("orders"))
    assert any(c.name == "customer_id" for c in spark.catalog.listColumns("spark_catalog.default.orders"))
    # M5: listDatabases never leaks local paths and ReDoS pattern returns fast.
    for db in spark.catalog.listDatabases():
        assert not db.locationUri.startswith("/")
    assert spark.catalog.listDatabases("*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b") == []

    # C1 & M1: negative SQL parameters (-(-5)), block comments, binary, timestamp, non-finite float/double, typed NULL.
    from datetime import datetime, timezone
    from decimal import Decimal as PyDecimal

    assert tuples(spark.sql("SELECT -:x AS pos", args={"x": -5})) == [(5,)]
    assert tuples(spark.sql("SELECT -:x AS pos", args={"x": PyDecimal("-2.50")})) == [(PyDecimal("2.50"),)]
    assert tuples(spark.sql("SELECT :b AS bin", args={"b": b"\xde\xad"})) == [(bytearray(b"\xde\xad"),)]
    ts_param = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    ts_res = tuples(spark.sql("SELECT :t AS ts", args={"t": ts_param}))[0][0]
    assert isinstance(ts_res, datetime) and ts_res.year == 2026
    nan_res = tuples(spark.sql("SELECT :x AS v", args={"x": float("nan")}))[0][0]
    assert math.isnan(float(str(nan_res)))
    assert tuples(spark.sql("SELECT :x AS v", args={"x": None})) == [(None,)]

    # H2: LocalRelation with both data and DDL/JSON schema (renaming & casting + timestamp_ltz + decimal(10)).
    ddl_df = spark.createDataFrame([(1, 2), (3, 4)], "a INT, b DOUBLE")
    assert ddl_df.schema.names == ["a", "b"]
    assert tuples(ddl_df.orderBy("a")) == [(1, 2.0), (3, 4.0)]

    # H3: ShowString vertical, truncate=2 (1..3), and formatted types (binary, decimal, array).
    show_df = spark.createDataFrame(
        [(1, "abcdef", PyDecimal("12.34"), b"\xde\xad", [10, 20])],
        "id INT, s STRING, d DECIMAL(10,2), b BINARY, arr ARRAY<INT>",
    )
    show_fn = getattr(show_df, "_show_string")
    horiz = str(show_fn(n=5, truncate=2, vertical=False))
    assert "| ab|" in horiz and "abcdef" not in horiz
    vert = str(show_fn(n=5, truncate=0, vertical=True))
    assert "-RECORD 0-" in vert and "12.34" in vert and "[DE AD]" in vert and "[10, 20]" in vert

    # H7: unionByName(allowMissingColumns=True) with nested types, and unpivot with mixed numeric types + balanced tree.
    n1 = spark.createDataFrame([(1, [10, 20])], "id INT, arr ARRAY<INT>")
    n2 = spark.createDataFrame([(2, "hi")], "id INT, txt STRING")
    un = n1.unionByName(n2, allowMissingColumns=True).orderBy("id").collect()
    assert [(r.id, r.arr, r.txt) for r in un] == [(1, [10, 20], None), (2, None, "hi")]
    mixed_wide = spark.createDataFrame([(1, 10, 2.5)], "id INT, c1 INT, c2 DOUBLE")
    assert tuples(mixed_wide.unpivot(["id"], ["c1", "c2"], "k", "val").orderBy("k")) == [
        (1, "c1", 10.0),
        (1, "c2", 2.5),
    ]
    # H7: unpivot variable/value name collision with ID column fails closed.
    try:
        mixed_wide.unpivot(["id"], ["c1", "c2"], "id", "val").collect()
        raise AssertionError("Connect unexpectedly allowed unpivot variable column colliding with ID column")
    except Exception as err:
        assert "INVALID_ARGUMENT" in str(err) or "collide" in str(err).lower(), err
    # H5: window OrderSpec with unspecified null ordering defaults to NULLS FIRST for ASC, NULLS LAST for DESC.
    null_win_df = spark.createDataFrame([(1, None), (1, 10), (1, 20)], "g INT, v INT")
    w_asc = ConnectWindow.partitionBy("g").orderBy("v")
    assert tuples(null_win_df.select("v", F.row_number().over(w_asc).alias("rn")).orderBy("rn")) == [
        (None, 1),
        (10, 2),
        (20, 3),
    ]
    w_desc = ConnectWindow.partitionBy("g").orderBy(F.col("v").desc())
    assert tuples(null_win_df.select("v", F.row_number().over(w_desc).alias("rn")).orderBy("rn")) == [
        (20, 1),
        (10, 2),
        (None, 3),
    ]

    # M2 & M3: single-output generator in withColumn, compound monotonically_increasing_id(), and explode + mono_id.
    ex_wc = spark.range(1).withColumn("x", F.explode(F.array(F.lit(10), F.lit(20)))).select("x")
    assert tuples(ex_wc) == [(10,), (20,)]
    assert tuples(spark.range(0, 3).select((F.monotonically_increasing_id() + 100).alias("m"))) == [
        (100,),
        (101,),
        (102,),
    ]
    ex_mid = spark.range(0, 2).select(
        F.explode(F.array(F.lit("a"), F.lit("b"))).alias("e"),
        F.monotonically_increasing_id().alias("mid"),
    )
    assert tuples(ex_mid) == [("a", 0), ("b", 1), ("a", 2), ("b", 3)]

    # M4: NAFill consistent type matching across dict sizes & NADrop subset deduplication.
    na_df = spark.createDataFrame([(1, None, "x"), (None, 2.0, None)], "k BIGINT, v DOUBLE, s STRING")
    assert tuples(na_df.na.fill({"k": "ignored_mismatch", "s": "ok"}).orderBy(F.col("k").asc_nulls_last())) == [
        (1, None, "x"),
        (None, 2.0, "ok"),
    ]
    assert na_df.na.drop(thresh=2, subset=["k", "k"]).collect() == []

    return {
        "grouped": totals,
        "left_join": left_rows,
        "plan_id_self_join": True,
        "qualified_star": True,
        "right_join": True,
        "full_and_cross_joins": True,
        "sql_ctes_and_join_on": True,
        "window_and_distinct_median_set_aggs": True,
        "existence_joins": True,
        "conditional_scalars": True,
        "derived_table": True,
        "union_and_distinct": True,
        "simultaneous_projection": True,
        "temp_views": True,
        "iceberg_v3_and_time_travel": iceberg_verified,
        "iceberg_dml_fail_closed_and_writable": iceberg_dml_verified,
        "connect_parity_wave": True,
    }


def command_descendants(roots: Iterable[int]) -> Iterator[str]:
    """Sample descendants of the launched client and server via Linux procfs."""
    children: dict[int, list[int]] = {}
    commands = {}
    for process in Path("/proc").glob("[0-9]*"):
        try:
            pid = int(process.name)
            parent = int((process / "stat").read_text().rsplit(")", 1)[1].split()[1])
            executable = (process / "exe").readlink().name
        except (OSError, ValueError, IndexError):
            continue
        children.setdefault(parent, []).append(pid)
        commands[pid] = executable
    pending = list(roots)
    while pending:
        pid = pending.pop()
        pending.extend(children.get(pid, ()))
        if pid in commands:
            yield commands[pid]


def await_port(server: subprocess.Popen[bytes], stdout: Path) -> int:
    deadline = monotonic() + 15
    while monotonic() < deadline:
        for line in stdout.read_text().splitlines():
            if line.startswith("REPARK_CONNECT_PORT="):
                port = int(line.removeprefix("REPARK_CONNECT_PORT="))
                assert 0 < port < 65536
                return port
        if server.poll() is not None:
            raise RuntimeError(f"Connect endpoint exited before listening; see {stdout.parent}")
        sleep(0.05)
    raise TimeoutError(f"Connect endpoint did not announce its port; see {stdout.parent}")


def terminate(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def verify_endpoint(output: Path, dotnet: Path, server_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    output.mkdir(parents=True)
    parquet = output / "orders.parquet"
    pq.write_table(
        pa.table(
            {
                "customer_id": pa.array([1, 1, 1, 2, None, 3, 4], pa.int64()),
                "amount": pa.array([2, 2, -4, 5, 8, None, 9007199254740993], pa.int64()),
            }
        ),
        parquet,
    )
    customers = output / "customers.parquet"
    pq.write_table(
        pa.table(
            {
                "customer_id": pa.array([1, 1, 2, 5, None], pa.int64()),
                "label": pa.array(["a", "b", "c", "d", "null"], pa.string()),
            }
        ),
        customers,
    )
    env = os.environ.copy()
    for key in (
        "PYTHONPATH",
        "PYSPARK_GATEWAY_PORT",
        "PYSPARK_GATEWAY_SECRET",
        "SPARK_REMOTE",
        "SPARK_CONNECT_MODE_ENABLED",
    ):
        env.pop(key, None)
    overflow = output / "oversized.parquet"
    pq.write_table(pa.table({"x": ["x" * (8 << 20)]}), overflow)
    slow = output / "slow.parquet"
    slow_schema = pa.schema([("customer_id", pa.int64()), ("x", pa.string())])
    with pq.ParquetWriter(slow, slow_schema) as writer:
        batch = pa.record_batch({"customer_id": [1] * 2048, "x": ["x" * 1024] * 2048}, schema=slow_schema)
        for _ in range(32):
            writer.write_batch(batch)

    from repark_dotnet.iceberg import NativeCatalog
    from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

    iceberg_root = output / "iceberg_cat"
    catalog = NativeCatalog.local(iceberg_root, write_namespaces=("sales",))
    catalog.create_namespace("sales")
    events_schema = pa.schema([("id", pa.int64()), ("region", pa.string()), ("amount", pa.int64())])
    catalog.create_table(("sales", "events"), schema=events_schema, format_version=3)
    with NativeSparkSession.builder.create() as native_spark:
        native_spark.register_catalog("lake", catalog)
        native_spark.createDataFrame(
            [(1, "east", 10), (2, "west", 20)], "id BIGINT, region STRING, amount BIGINT"
        ).writeTo("lake.sales.events").append()
        snap1 = catalog.inspect(("sales", "events"))["snapshot_id"]
        native_spark.createDataFrame(
            [(3, "east", 30), (4, "west", 40)], "id BIGINT, region STRING, amount BIGINT"
        ).writeTo("lake.sales.events").append()
    head2 = catalog.inspect(("sales", "events"))
    catalog.delete_where(
        ("sales", "events"),
        "id = 2",
        expected_table_uuid=head2["uuid"],
        expected_snapshot_id=head2["snapshot_id"],
    )
    iceberg_rw_root = output / "iceberg_rw_cat"
    rw_catalog = NativeCatalog.local(iceberg_rw_root, write_namespaces=("sales",))
    rw_catalog.create_namespace("sales")
    rw_catalog.create_table(("sales", "events"), schema=events_schema, format_version=3)
    with NativeSparkSession.builder.create() as native_spark:
        native_spark.register_catalog("lake_rw", rw_catalog)
        native_spark.sql(
            "CREATE TABLE lake_rw.sales.part_events (id BIGINT, region STRING, amount BIGINT) "
            "USING iceberg PARTITIONED BY (region) TBLPROPERTIES ('format-version'='3')"
        )
        native_spark.createDataFrame(
            [(1, "east", 10), (3, "east", 30), (4, "west", 40)], "id BIGINT, region STRING, amount BIGINT"
        ).writeTo("lake_rw.sales.events").append()
        native_spark.createDataFrame([(1, "east", 10)], "id BIGINT, region STRING, amount BIGINT").writeTo(
            "lake_rw.sales.part_events"
        ).append()

    env["REPARK_CONNECT_ICEBERG_SNAP1"] = str(snap1)

    env["REPARK_CONNECT_TOKEN"] = secrets.token_hex(24)
    env["REPARK_CONNECT_OTHER_TOKEN"] = secrets.token_hex(24)
    stdout = output / "server.stdout.log"
    with stdout.open("w") as out, (output / "server.stderr.log").open("w") as err:
        server_env = env.copy()
        tokens = [server_env.pop("REPARK_CONNECT_TOKEN"), server_env.pop("REPARK_CONNECT_OTHER_TOKEN")]
        server_env["REPARK_CONNECT_TOKENS"] = ",".join(tokens)
        # M6 & Phase 2: verify Connect server CLI rejects invalid option ranges, orphan --iceberg-cache-bytes,
        # non-loopback plaintext --listen without --tls-cert, and invalid --token-policy.
        bad_policy = output / "bad-policy.json"
        bad_policy.write_text(json.dumps({"0": {"catalogs": ["lake"], "writable": ["lake"]}}))
        for bad_args in (
            ["--port", "-1"],
            ["--port", "70000"],
            ["--batch-size", "0"],
            ["--max-memory-bytes", "0"],
            ["--iceberg-cache-bytes", "1024"],
            ["--listen", "0.0.0.0", "--port", "0"],
            ["--iceberg-catalog", f"lake={iceberg_root}", "--token-policy", str(bad_policy)],
        ):
            bad_proc = subprocess.run(
                [str(dotnet), str(server_path), *bad_args],
                env=server_env,
                cwd=output,
                capture_output=True,
                timeout=15,
            )
            assert bad_proc.returncode != 0, f"Connect server unexpectedly accepted {bad_args}"
        server = subprocess.Popen(
            [
                str(dotnet),
                str(server_path),
                "--port",
                "0",
                "--table",
                f"orders={parquet}",
                "--table",
                f"customers={customers}",
                "--table",
                f"oversized={overflow}",
                "--table",
                f"slow={slow}",
                "--iceberg-catalog",
                f"lake={iceberg_root}",
                "--iceberg-catalog",
                f"lake_rw={iceberg_rw_root}",
                "--iceberg-writable",
                "lake_rw",
            ],
            stdout=out,
            stderr=err,
            env=server_env,
            cwd=output,
        )
        try:
            env["REPARK_CONNECT_TEST_PORT"] = str(await_port(server, stdout))
            with (
                (output / "client.stdout.log").open("w") as client_out,
                (output / "client.stderr.log").open("w") as client_err,
            ):
                client = subprocess.Popen(
                    [sys.executable, "-I", str(Path(__file__).resolve()), "--client", str(output)],
                    stdout=client_out,
                    stderr=client_err,
                    env=env,
                    cwd=output,
                )
                try:
                    deadline = monotonic() + 90
                    executables: set[str] = set()
                    while client.poll() is None and monotonic() < deadline:
                        executables.update(command_descendants((server.pid, client.pid)))
                        sleep(0.15)
                    if client.poll() is None:
                        raise TimeoutError(f"Connect oracle timed out; see {output / 'client.stderr.log'}")
                    if client.returncode != 0:
                        raise RuntimeError(
                            f"Connect oracle exited {client.returncode}; see {output / 'client.stderr.log'}"
                        )
                    assert "java" not in executables, f"Connect process tree started a JVM: {executables}"
                    evidence = output / "verification.json"
                    report = json.loads(evidence.read_text())
                    report["sampled_process_executables"] = sorted(executables)
                    report["server_sha256"] = sha256(server_path.read_bytes()).hexdigest()
                    report["fixture_sha256"] = sha256(parquet.read_bytes()).hexdigest()
                    report["customers_fixture_sha256"] = sha256(customers.read_bytes()).hexdigest()
                    evidence.write_text(json.dumps(report, indent=2) + "\n")
                finally:
                    terminate(client)
        finally:
            terminate(server)

    # Phase 2: verify TLS transport + fail-closed per-token RBAC policy.
    verify_tls_and_rbac(output, dotnet, server_path, parquet, iceberg_rw_root, env)
    print(output / "verification.json")


def verify_tls_and_rbac(
    output: Path,
    dotnet: Path,
    server_path: Path,
    parquet: Path,
    iceberg_rw_root: Path,
    base_env: dict[str, str],
) -> None:
    import grpc
    from pyspark.sql.connect import proto as p
    from pyspark.sql.connect.proto import base_pb2_grpc

    cert_path = output / "connect.crt"
    key_path = output / "connect.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "1",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    policy_path = output / "token-policy.json"
    policy_path.write_text(
        json.dumps(
            {
                "0": {"tables": ["orders"], "catalogs": ["lake_rw"], "writable": ["lake_rw"]},
                "1": {"tables": ["orders"], "catalogs": ["lake_rw"], "writable": []},
                "2": {"tables": ["orders"], "catalogs": []},
            }
        )
    )
    t_admin, t_reader, t_limited = secrets.token_hex(24), secrets.token_hex(24), secrets.token_hex(24)
    tls_env = base_env.copy()
    tls_env.pop("REPARK_CONNECT_TOKEN", None)
    tls_env.pop("REPARK_CONNECT_OTHER_TOKEN", None)
    tls_env["REPARK_CONNECT_TOKENS"] = f"{t_admin},{t_reader},{t_limited}"
    stdout = output / "tls-server.stdout.log"
    with stdout.open("w") as out, (output / "tls-server.stderr.log").open("w") as err:
        server = subprocess.Popen(
            [
                str(dotnet),
                str(server_path),
                "--listen",
                "127.0.0.1",
                "--port",
                "0",
                "--tls-cert",
                str(cert_path),
                "--tls-key",
                str(key_path),
                "--token-policy",
                str(policy_path),
                "--table",
                f"orders={parquet}",
                "--iceberg-catalog",
                f"lake_rw={iceberg_rw_root}",
                "--iceberg-writable",
                "lake_rw",
            ],
            stdout=out,
            stderr=err,
            env=tls_env,
            cwd=output,
        )
        try:
            port = await_port(server, stdout)
            creds = grpc.ssl_channel_credentials(root_certificates=cert_path.read_bytes())
            with grpc.secure_channel(f"127.0.0.1:{port}", creds) as channel:
                stub = base_pb2_grpc.SparkConnectServiceStub(channel)

                def meta(tok: str) -> _Metadata:
                    return (("authorization", f"Bearer {tok}"),)

                def exec_sql(tok: str, query: str) -> list[p.ExecutePlanResponse]:
                    sid = str(uuid4())
                    try:
                        return list(
                            stub.ExecutePlan(
                                p.ExecutePlanRequest(
                                    session_id=sid,
                                    plan=p.Plan(
                                        command=p.Command(
                                            sql_command=p.SqlCommand(input=p.Relation(sql=p.SQL(query=query)))
                                        )
                                    ),
                                ),
                                timeout=10,
                                metadata=meta(tok),
                            )
                        )
                    finally:
                        stub.ReleaseSession(p.ReleaseSessionRequest(session_id=sid), timeout=5, metadata=meta(tok))

                def read_tbl(tok: str, name: str) -> list[p.ExecutePlanResponse]:
                    sid = str(uuid4())
                    try:
                        return list(
                            stub.ExecutePlan(
                                p.ExecutePlanRequest(
                                    session_id=sid,
                                    plan=p.Plan(
                                        root=p.Relation(
                                            read=p.Read(named_table=p.Read.NamedTable(unparsed_identifier=name))
                                        )
                                    ),
                                ),
                                timeout=10,
                                metadata=meta(tok),
                            )
                        )
                    finally:
                        stub.ReleaseSession(p.ReleaseSessionRequest(session_id=sid), timeout=5, metadata=meta(tok))

                # Admin can read and write lake_rw over TLS.
                assert read_tbl(t_admin, "lake_rw.sales.events")[-1].HasField("result_complete")
                assert exec_sql(
                    t_admin, "INSERT INTO lake_rw.sales.events SELECT 99 AS id, 'tls' AS region, 99 AS amount"
                )[-1].HasField("result_complete")
                # Reader can read lake_rw over TLS, but write is denied fail-closed.
                assert read_tbl(t_reader, "lake_rw.sales.events")[-1].HasField("result_complete")
                expect_status(
                    grpc.StatusCode.PERMISSION_DENIED,
                    lambda: exec_sql(t_reader, "DELETE FROM lake_rw.sales.events WHERE id = 99"),
                )
                expect_status(
                    grpc.StatusCode.PERMISSION_DENIED,
                    lambda: exec_sql(t_reader, "ALTER TABLE lake_rw.sales.events SET TBLPROPERTIES ('k' = 'v')"),
                )
                # Limited token can read orders, cannot access lake_rw at all.
                assert read_tbl(t_limited, "orders")[-1].HasField("result_complete")
                expect_status(
                    grpc.StatusCode.NOT_FOUND,
                    lambda: read_tbl(t_limited, "lake_rw.sales.events"),
                )
        finally:
            terminate(server)
    evidence = output / "verification.json"
    report = json.loads(evidence.read_text())
    report["tls_and_token_rbac"] = True
    evidence.write_text(json.dumps(report, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dotnet", type=Path)
    parser.add_argument("--server", type=Path)
    parser.add_argument("--client", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("output", type=Path, nargs="?")
    args = parser.parse_args()
    if args.client is not None:
        run_client(args.client)
    elif args.output is not None and args.dotnet is not None and args.server is not None:
        verify_endpoint(args.output.resolve(), args.dotnet.resolve(strict=True), args.server.resolve(strict=True))
    else:
        parser.error("Specify an output directory, --dotnet and --server")


if __name__ == "__main__":
    main()
