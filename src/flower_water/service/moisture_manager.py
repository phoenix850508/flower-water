from collections.abc import Callable
import gc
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
        self._adcs: dict[int, MCP3008] = {}

    def start(self) -> None:
        self._on_response(self._get_moisture_value)

    def _get_moisture_value(self, req: MoistureRequest, samples: int = 10) -> float:
        channel: int = req["plant_id"]
        return self.to_percent(self._read_mv(channel, samples))

    def _read_mv(self, channel: int, samples: int = 10) -> float:
        adc = self._get_adc(channel)
        vals = []
        for _ in range(samples):
            vals.append(adc.voltage * 1000)
            time.sleep(0.01)
        return median(vals)

    def _get_adc(self, channel: int) -> MCP3008:
        # 每個 channel 只建立一次、重複使用，不要每次讀取都 with MCP3008(...)：
        # MCP3008 共用的 SPI 物件有循環參照，close 後只能等 GC 回收，回收時它的 __del__ 會去拿
        # gpiozero 的 _res_lock（不可重入）。如果 GC 剛好在 reserve_pins / release_pins
        # 已經持有這把鎖時觸發，主執行緒（也就是 event loop）就會永久死鎖。
        adc = self._adcs.get(channel)
        if adc is None:
            adc = self._adcs[channel] = MCP3008(channel=channel, max_voltage=3.3)
        return adc

    def close(self) -> None:
        for adc in self._adcs.values():
            adc.close()
        self._adcs.clear()
        # close 後共用的 SPI 物件變成循環垃圾，趁現在沒持有 gpiozero 的鎖時回收掉，
        # 不要留到結束時 gpiozero 的 atexit 清理（會持有 _res_lock）才被回收而卡住
        gc.collect()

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
