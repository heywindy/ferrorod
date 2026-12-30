"""Writes src/generated/shape.blood: which fields of a request hold messages, plan ids, or things that change from run to run.
usage: shape.py > src/generated/shape.blood   (needs pyspark-client)"""
from pyspark.sql.connect.proto import base_pb2 as b

DROP = {("ExecutePlanRequest", n) for n in ("session_id", "client_observed_server_side_session_id", "user_context", "client_type", "request_options", "operation_id", "tags")}
DROP |= {("AnalyzePlanRequest", n) for n in ("session_id", "client_observed_server_side_session_id", "user_context", "client_type")}
DROP |= {("ConfigRequest", n) for n in ("session_id", "client_observed_server_side_session_id", "user_context", "client_type")}
DROP |= {("RelationCommon", "source_info"), ("RelationCommon", "origin"), ("ExpressionCommon", "origin")}
order, arms, todo = {}, [], [b.ExecutePlanRequest.DESCRIPTOR, b.AnalyzePlanRequest.DESCRIPTOR, b.ConfigRequest.DESCRIPTOR]
for d in todo: order[d.full_name] = len(order)
for d in todo:
    for f in d.fields:
        at = order[d.full_name] * 4096 + f.number
        if (d.name, f.name) in DROP: arms.append((at, "Drop", f"{d.name}.{f.name}"))
        elif f.name == "plan_id" or f.name == "plan_ids": arms.append((at, "PlanId", f"{d.name}.{f.name}"))
        elif f.message_type and f.message_type.full_name.startswith("spark.connect"):
            m = f.message_type
            if m.full_name not in order: order[m.full_name] = len(order); todo.append(m)
            arms.append((at, f"Inside({order[m.full_name]})", f"{d.name}.{f.name}"))
print("/// Made by tools/shape.py from the protocol of Spark Connect. Do not edit.\nnamespace ferrorod\n")
print("pub enum Part { Plain, Drop, PlanId, Inside(u64) }\n")
print("pub const EXECUTE: u64 = 0\npub const ANALYZE: u64 = 1\npub const CONFIG: u64 = 2\n")
print("/// What field `field` of message `kind` is.\npub fn part_of(kind: u64, field: u64) -> Part {\n    match kind * 4096 + field {")
for at, what, name in sorted(arms): print(f"        {at} => .{what},")
print("        _ => .Plain,\n    }\n}")
for m in (b.ExecutePlanResponse, b.AnalyzePlanResponse, b.ConfigResponse, b.ExecutePlanRequest, b.AnalyzePlanRequest):
    print("//", m.DESCRIPTOR.name, {f.name: f.number for f in m.DESCRIPTOR.fields if "id" in f.name or f.name in ("metrics", "plan", "result_complete", "request_options")})
