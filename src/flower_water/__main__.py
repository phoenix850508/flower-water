import asyncio
import logging
import os
import uuid

from reactivex.subject import Subject

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc, create_queue
from flower_water.actions.sensors import SensorAction, moisture_request, gpio_output
from flower_water.rabbitmq.rabbit_client import RabbitMQ
from flower_water.rabbitmq.rabbit_queue import RabbitQueue
from flower_water.service.gpio_manager import GpioManager
from flower_water.service.moisture_manager import MoistureManager

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost/")
POLL_INTERVAL = 10  # 秒
PUMP_GPIO_PIN = 17  # 繼電器接的腳位，依實際接線修改
DRY_THRESHOLD_PERCENT = 35  # 濕度低於這個 % 就澆水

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
        await rabbit_queue.start()
        logging.info("flower-water started")
        # 定時輪詢會一直跑，同時也讓 main() 不會結束（取代原本的 asyncio.Future()）
        await poll_moisture(
            get_sender(["REQUEST_MOISTURE"]),
            get_dispatcher(["GPIO_OUTPUT"]),
            plant_id=0,
        )
    finally:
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
            res = await send(req)
            logging.info("moisture: %s", res)
            if "moisture" in res:
                water_when_dry(dispatch, res["moisture"], PUMP_GPIO_PIN)
        except Exception:
            logging.exception("讀取濕度失敗: %r", req)
        await asyncio.sleep(POLL_INTERVAL)


def water_when_dry(dispatch: DispatchFunc, moisture_value: float, gpio_pin: int) -> None:
    if moisture_value < DRY_THRESHOLD_PERCENT:
        watering = gpio_output({"gpio_pin": gpio_pin, "output": "HIGH"})
        logging.info("土壤太乾 (%.1f%%)，開始澆水", moisture_value)
        dispatch(watering)


def run() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    run()
