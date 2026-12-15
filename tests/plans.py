"""Builds the plans a client would not send, over `main.items`."""

import copy
import json
from typing import Any

from test_security import SCAN, read_rel
from test_write_catalog import write_plan

Json = dict[str, Any]
COLUMNS = ["id", "name", "price", "cat"]


def a(kind: str) -> Json:
    return {kind: {"nullability": "NULLABILITY_NULLABLE"}}


def field(i: int) -> Json:
    return {"selection": {"directReference": {"structField": {"field": i}}, "rootReference": {}}}


def literal(kind: str, value: object) -> Json:
    return {"literal": {kind: str(value) if kind == "i64" else value}}


def cast(expression: Json, kind: str) -> Json:
    return {"cast": {"type": a(kind), "input": expression, "failureBehavior": "FAILURE_BEHAVIOR_THROW_EXCEPTION"}}


class Functions:
    """The functions a plan declares; calling one declares it."""

    def __init__(self) -> None:
        self.names: list[str] = []

    def anchor(self, name: str) -> int:
        if name not in self.names:
            self.names.append(name)
        return self.names.index(name) + 1

    def call(self, name: str, returns: str, *arguments: Json) -> Json:
        return {
            "scalarFunction": {
                "functionReference": self.anchor(name),
                "outputType": a(returns),
                "arguments": [{"value": argument} for argument in arguments],
            }
        }

    def declare(self, plan: Json) -> Json:
        plan["extensionUris"] = [{"extensionUriAnchor": 1, "uri": "https://example.com/functions.yaml"}]
        plan["extensions"] = [
            {"extensionFunction": {"extensionUriReference": 1, "functionAnchor": i + 1, "name": name}}
            for i, name in enumerate(self.names)
        ]
        return plan


def items(catalog: str, table: str = "items") -> Json:
    """Every column of every row."""
    read = copy.deepcopy(read_rel(SCAN))
    read["namedTable"]["names"] = [catalog, "main", table]
    del read["projection"]
    return {"read": read}


def where(relation: Json, condition: Json) -> Json:
    return {"filter": {"input": relation, "condition": condition}}


def select(relation: Json, width: int, *expressions: Json) -> Json:
    """`expressions` over a relation of `width` columns."""
    emit = {"emit": {"outputMapping": list(range(width, width + len(expressions)))}}
    return {"project": {"common": emit, "input": relation, "expressions": list(expressions)}}


def aggregate(relation: Json, anchor: int, returns: str, argument: Json) -> Json:
    measure = {
        "functionReference": anchor,
        "outputType": a(returns),
        "phase": "AGGREGATION_PHASE_INITIAL_TO_RESULT",
        "invocation": "AGGREGATION_INVOCATION_ALL",
        "arguments": [{"value": argument}],
    }
    return {"aggregate": {"input": relation, "groupings": [], "measures": [{"measure": measure}]}}


def query(relation: Json, width: int, functions: Functions | None = None) -> Json:
    plan = copy.deepcopy(SCAN)
    root = plan["relations"][0]["root"]
    root["input"]["extensionSingle"]["input"] = relation
    root["names"] = [f"c{i}" for i in range(width)]
    return (functions or Functions()).declare(plan)


def change(verb: str, functions: Functions, **detail: object) -> str:
    """An UPDATE or DELETE of `main.items`, with `detail` in place of the captured one's."""
    plan = json.loads(write_plan(verb, ""))
    [write] = plan["relations"][0]["root"]["input"]["extensionSingle"]["input"].values()
    write["detail"].update(detail)
    return json.dumps(functions.declare(plan))
