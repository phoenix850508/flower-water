from collections.abc import Callable
from typing import cast

from gpiozero import MCP3008

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc
from flower_water.actions.sensors import SensorAction, moisture_reading
from flower_water.type.moisture import MoistureRequest
from reactivex import Observable, operators as ops

DRY_MV = 2800  # 空氣中的讀值
WET_MV = 1300  # 水中的讀值


class MoistureManager:

    def __init__(
        self,
        dispatch: DispatchFunc,
        send: SendFunc,
        actions: Observable[SensorAction],
    ):
        self.dispatch = dispatch
        self.send = send
        self.actions = actions

    def start(self) -> None:
        self._on_response(self._get_moisture_value)

    def _get_moisture_value(self, req: MoistureRequest) -> float:
        moisture_chan: int = req["plant_id"]
        mv = 3300 * MCP3008(moisture_chan).value
        return self.to_percent(mv)

    def to_percent(self, mv: float) -> float:
        pct = (DRY_MV - mv) / (DRY_MV - WET_MV) * 100
        return max(0.0, min(100.0, pct))

    def _on_response(self, read_moisture: Callable[[MoistureRequest], float]):
        self.actions.pipe(
            _of_moisture_request(),
            ops.map(
                lambda req: self.dispatch(
                    moisture_reading(
                        {
                            "req_id": req["req_id"],
                            "req_type": "RES",
                            "plant_id": req["plant_id"],
                            "moisture": read_moisture(req),
                        }
                    )
                )
            ),
        ).subscribe()


def _of_moisture_request() -> (
    Callable[[Observable[SensorAction]], Observable[MoistureRequest]]
):
    def is_moisture_request(req_action: SensorAction) -> bool:
        return (
            req_action.get("type") == "REQUEST_MOISTURE"
            and req_action.get("req_type") == "REQ"
        )

    def operator(
        source: Observable[SensorAction],
    ) -> Observable[MoistureRequest]:
        return cast(
            Observable[MoistureRequest],
            source.pipe(ops.filter(is_moisture_request)),
        )

    return operator
