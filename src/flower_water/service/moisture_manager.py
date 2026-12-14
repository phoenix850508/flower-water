from collections.abc import Callable
import logging
from typing import cast

from gpiozero import MCP3008
from statistics import median
import time

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc
from flower_water.actions.sensors import SensorAction, moisture_reading
from flower_water.type.moisture import MoistureRequest
from reactivex import Observable, operators as ops

DRY_MV = 2336  # 空氣中的讀值
WET_MV = 1227  # 水中的讀值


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

    def _get_moisture_value(self, req: MoistureRequest, samples: int = 10) -> float:
        channel: int = req["plant_id"]
        return self.to_percent(self._read_mv(channel, samples))

    def _read_mv(self, channel: int, samples: int = 10) -> float:
        vals = []
        with MCP3008(channel=channel, max_voltage=3.3) as adc:
            for _ in range(samples):
                vals.append(adc.voltage * 1000)
                time.sleep(0.01)
        return median(vals)

    def to_percent(self, mv: float) -> float:
        pct = (DRY_MV - mv) / (DRY_MV - WET_MV) * 100
        return max(0.0, min(100.0, pct))

    def _on_response(self, read_moisture: Callable[[MoistureRequest], float]):
        def respond(req: MoistureRequest) -> None:
            # 例外一旦傳進 RxPY，整條訂閱會永久中斷，所以要在這裡接住
            try:
                self.dispatch(
                    moisture_reading(
                        {
                            "req_id": req["req_id"],
                            "req_type": "RES",
                            "plant_id": req["plant_id"],
                            "moisture": read_moisture(req),
                        }
                    )
                )
            except Exception:
                logging.exception("讀取濕度感測器失敗: %r", req)

        self.actions.pipe(_of_moisture_request()).subscribe(on_next=respond)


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
