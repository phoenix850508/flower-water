from xml.etree.ElementPath import ops

from reactivex.subject import Subject
from typing import Any, Awaitable, Callable
from actions.sensors import sensor_action_type

type DispatchFunc = Callable[[sensor_action_type], Awaitable[None]]
type GetActionFunc = Callable[[], Awaitable[sensor_action_type]]


def create_queue():
    subject = Subject()

    def dispatch(action: sensor_action_type) -> DispatchFunc:
        return subject.on_next(action)

    def get_action() -> GetActionFunc:
        return subject.pipe(ops.first()).to_future()
