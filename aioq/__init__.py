"""Asyncio task queues.

A task is a typed ``async`` function.  It's defined without a broker, and the app decides
at startup what carries it::

    router = aioq.Router(aioq.Queue('emails'))

    @router.task()
    async def send_welcome_email(user_id: str) -> None: ...

    await client.send(send_welcome_email.bind(user.id))
"""

from ._attempt import Attempt
from ._attempt import current_attempt
from ._client import Client
from ._errors import AioqError
from ._errors import ArgumentsError
from ._errors import BrokerError
from ._errors import DirectCallError
from ._errors import GiveUp
from ._errors import InvalidTokenError
from ._errors import NewerFormatError
from ._errors import SendError
from ._errors import TooManyDeliveriesError
from ._errors import UnknownQueueError
from ._errors import UnknownTaskError
from ._errors import UnreadableMessageError
from ._errors import UnsupportedError
from ._message import Message
from ._message import load_message
from ._push import PushFormat
from ._queue import Queue
from ._registry import Delivery
from ._registry import Failure
from ._registry import FailureHandler
from ._registry import Handler
from ._registry import Outcome
from ._registry import Registry
from ._registry import is_settled
from ._registry import log_failure
from ._router import Router
from ._sender import Dispatch
from ._sender import Limits
from ._sender import Sender
from ._signals import stop_on_signals
from ._task import TaskCall
from ._task import TaskFunc
from ._task import TaskSpec
from ._task import allow_direct_calls
from ._task import set_direct_calls_allowed

__all__ = [
    'AioqError',
    'ArgumentsError',
    'Attempt',
    'BrokerError',
    'Client',
    'Delivery',
    'DirectCallError',
    'Dispatch',
    'Failure',
    'FailureHandler',
    'GiveUp',
    'Handler',
    'InvalidTokenError',
    'Limits',
    'Message',
    'NewerFormatError',
    'Outcome',
    'PushFormat',
    'Queue',
    'Registry',
    'Router',
    'SendError',
    'Sender',
    'TaskCall',
    'TaskFunc',
    'TaskSpec',
    'TooManyDeliveriesError',
    'UnknownQueueError',
    'UnknownTaskError',
    'UnreadableMessageError',
    'UnsupportedError',
    'allow_direct_calls',
    'current_attempt',
    'is_settled',
    'load_message',
    'log_failure',
    'set_direct_calls_allowed',
    'stop_on_signals',
]
