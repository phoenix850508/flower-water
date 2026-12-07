import asyncio
import logging
from typing import Any, cast
from reactivex import Observable
from flower_water.action_queue.create_queue import DispatchFunc, SendFunc
from flower_water.actions.sensors import (
    ActionType,
    SensorAction,
    SensorReqAction,
    create_action,
    response_error,
)
from flower_water.rabbitmq.rabbit_client import RabbitMQ

REQ_EX = "REQ_EX"
RES_EX = "RES_EX"
OUTPUT_EX = "OUTPUT_EX"
# HEARTBEAT_EX = "HEARTBEAT_EX"


class RabbitQueue:
    def __init__(
        self,
        rb_client: RabbitMQ,
        actions: Observable[SensorAction],
        dispatch: DispatchFunc,
        send: SendFunc,
        req_routes: dict[str, ActionType],
        output_routes: dict[str, ActionType],
    ):
        self.rb_client = rb_client
        self.actions = actions
        self.dispatch = dispatch
        self.send = send
        self.req_routes = req_routes
        self.output_routes = output_routes

        self.request_binding = [(REQ_EX, key) for key in req_routes]
        self.output_binding = [(OUTPUT_EX, key) for key in output_routes]
        # self.heartbeat_publish = [(HEARTBEAT_EX, "heartbeat")]

    async def start(self):
        await self.rb_client.connect()
        await self.rb_client.subscribe(self.request_binding, self._on_req)
        await self.rb_client.subscribe(self.output_binding, self._on_output)

        # self.heartbeat_task = asyncio.create_task(self._on_heartbeat())

    async def _on_req(self, payload: Any, routing_key: str):
        res_publish = [(RES_EX, routing_key)]
        try:
            req = cast(SensorReqAction, create_action(self.req_routes[routing_key], payload))
            res = await self.send(req)
            await self.rb_client.publish(res_publish, res)
        except Exception as e:
            logging.exception("請求處理失敗: %s %r", routing_key, payload)
            await self.rb_client.publish(res_publish, response_error(payload, e))

    async def _on_output(self, payload: Any, routing_key: str):
        ack_publish = [(RES_EX, routing_key)]
        try:
            action = create_action(self.output_routes[routing_key], payload)
            self.dispatch(action)
            await self.rb_client.publish(ack_publish, action)
        except Exception as e:
            logging.exception("輸出指令處理失敗: %s %r", routing_key, payload)
            await self.rb_client.publish(ack_publish, response_error(payload, e))

        # async def _on_heartbeat(self):
        #     while True:
        #         try:
        #             await self.rb_client.publish(self.heartbeat_publish, {"alive": True})
        #         except Exception:
        #             logging.exception("心跳發送失敗")
        #         await asyncio.sleep(1)  # 每秒發送一次心跳
