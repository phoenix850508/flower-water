from collections.abc import Callable
from typing import Any, cast

from reactivex import Observable, operators as ops
from flower_water.actions.sensors import SensorAction, SensorResAction


def of_res(
    req_id: int,
) -> Callable[[Observable[SensorAction]], Observable[SensorResAction]]:
    def is_res(a: Any) -> bool:
        return a.get("req_type") == "RES" and a.get("req_id") == req_id

    def operator(source: Observable[SensorAction]) -> Observable[SensorResAction]:
        return cast(
            Observable[SensorResAction],
            source.pipe(ops.filter(is_res), ops.first()),
        )

    return operator
