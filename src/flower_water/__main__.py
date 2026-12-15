import asyncio
import datetime as dt
import logging
import os
import time
import uuid

from reactivex.subject import Subject

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc, create_queue
from flower_water.actions.sensors import SensorAction, moisture_request, gpio_output
from flower_water.rabbitmq.rabbit_client import RabbitMQ
from flower_water.rabbitmq.rabbit_queue import RabbitQueue
from flower_water.service.gpio_manager import GpioManager
from flower_water.service.moisture_manager import MoistureManager

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost/")
POLL_INTERVAL = 60 * 60 * 1
WATER_COOLDOWN = 60 * 60 * 24
WATER_START = dt.time(7, 30)  # 只在系統時間 WATER_START ~ WATER_END 之間澆水
WATER_END = dt.time(10, 30)
DRY_THRESHOLD_PERCENT = 35  # 濕度低於這個 % 就澆水
plant_id_map_gpio_pin = {"0": 17, "1": 18, "2": 27}

# plant_id_map_gpio_pin = {"0": 17, "1": 18, "2": 27, "3": 22, "4": 23}

# gpio pin -> 上次澆水的時間；用 time.monotonic()，不受系統校時影響
_last_watered: dict[int, float] = {}

logging.basicConfig(
    filename="moisture_sensor.log",
    filemode="a",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)


async def main() -> None:
    subject: Subject[SensorAction] = Subject()
    get_dispatcher, get_action, get_sender = create_queue(subject)

    moisture = MoistureManager(
        dispatch=get_dispatcher(["READ_MOISTURE"]),
        send=get_sender([]),
        actions=get_action(["REQUEST_MOISTURE"]),
    )
    gpio = GpioManager(
        dispatch=get_dispatcher(["READ_GPIO_INPUT"]),
        send=get_sender([]),
        actions=get_action(["REQUEST_GPIO_INPUT", "GPIO_OUTPUT"]),
    )

    rb_client = RabbitMQ(RABBITMQ_URL)
    rabbit_queue = RabbitQueue(
        rb_client=rb_client,
        actions=get_action(),
        dispatch=get_dispatcher(["GPIO_OUTPUT"]),
        send=get_sender(["REQUEST_MOISTURE", "REQUEST_GPIO_INPUT"]),
        req_routes={
            "moisture.req": "REQUEST_MOISTURE",
            "gpio.req": "REQUEST_GPIO_INPUT",
        },
        output_routes={
            "gpio.output": "GPIO_OUTPUT",
        },
    )

    # managers 要先訂閱 subject，RabbitQueue 收到 request 時才有人回應
    moisture.start()
    gpio.start()

    try:
        # log 只寫進檔案，所以另外 print 讓使用者在終端機看到啟動狀態
        print("flower-water 啟動中，正在連線 RabbitMQ...", flush=True)
        await rabbit_queue.start()
        logging.info("flower-water started")
        print(
            f"flower-water 已啟動：監測 {len(plant_id_map_gpio_pin)} 盆植物，"
            f"每 {POLL_INTERVAL} 秒檢查一次，濕度低於 {DRY_THRESHOLD_PERCENT}% 自動澆水，"
            f"只在 {WATER_START:%H:%M} ~ {WATER_END:%H:%M} 澆，"
            f"澆過後 {WATER_COOLDOWN} 秒內不再澆"
            "（按 Ctrl+C 結束）",
            flush=True,
        )
        # 定時輪詢會一直跑，同時也讓 main() 不會結束（取代原本的 asyncio.Future()）
        await asyncio.gather(
            *(
                poll_moisture(
                    get_sender(["REQUEST_MOISTURE"]),
                    get_dispatcher(["GPIO_OUTPUT"]),
                    plant_id=int(plant_id),
                )
                for plant_id in plant_id_map_gpio_pin
            )
        )
    finally:
        # moisture.close() 是同步的（含 gc.collect），放最前面：就算後面的 await 被第二次 Ctrl+C 打斷，
        # MCP3008 的 SPI 物件也已經回收，不會在結束時卡住
        moisture.close()
        await gpio.close()
        await rb_client.close()


async def poll_moisture(send: SendFunc, dispatch: DispatchFunc, plant_id: int) -> None:
    while True:
        req = moisture_request(
            {
                "req_id": uuid.uuid4().hex,
                "req_type": "REQ",
                "plant_id": plant_id,
            }
        )
        try:
            logging.info("moisture request: %s", req)
            res = await send(req)
            logging.info("moisture: %s", res)
            if "moisture" in res:
                plat_id_str = str(plant_id)
                water_when_dry(
                    dispatch, res["moisture"], plant_id_map_gpio_pin[plat_id_str]
                )
        except Exception:
            logging.exception("讀取濕度失敗: %r", req)
        await asyncio.sleep(POLL_INTERVAL)


def water_when_dry(
    dispatch: DispatchFunc, moisture_value: float, gpio_pin: int
) -> None:
    if moisture_value < DRY_THRESHOLD_PERCENT and can_water_now(gpio_pin):
        watering = gpio_output({"gpio_pin": gpio_pin, "output": "HIGH"})
        logging.info("土壤太乾 (%.1f%%)，開始澆水", moisture_value)
        dispatch(watering)
        _last_watered[gpio_pin] = time.monotonic()


def can_water_now(gpio_pin: int) -> bool:
    """現在在澆水時段內，而且這個泵在 WATER_COOLDOWN 內沒澆過水，才可以澆。"""
    if not WATER_START <= dt.datetime.now().time() <= WATER_END:
        logging.info("PIN %d 不在澆水時段，略過澆水", gpio_pin)
        return False

    last_watered = _last_watered.get(gpio_pin)
    if last_watered is None:
        return True

    elapsed = time.monotonic() - last_watered
    if elapsed < WATER_COOLDOWN:
        logging.info("PIN %d 在 %.1f 小時前澆過水，略過澆水", gpio_pin, elapsed / 3600)
        return False
    return True


def run() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    run()
