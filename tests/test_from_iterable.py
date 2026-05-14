import asyncio
import pytest

import aioreactive as rx
from aioreactive.notification import OnCompleted, OnError, OnNext
from aioreactive.testing import AsyncTestObserver, VirtualTimeEventLoop

class EventLoopPolicy(asyncio.DefaultEventLoopPolicy):
    def get_event_loop(self) -> asyncio.AbstractEventLoop:
       return VirtualTimeEventLoop()

@pytest.fixture(scope="module")  # type: ignore
def event_loop_policy():
    return EventLoopPolicy()


@pytest.mark.asyncio(loop_scope="module")
async def test_from_iterable_happy():
    xs = rx.from_iterable([1, 2, 3])

    obv: AsyncTestObserver[int] = AsyncTestObserver()
    await rx.run(xs, obv)
    assert obv.values == [
        (0, OnNext(1)),
        (0, OnNext(2)),
        (0, OnNext(3)),
        (0, OnCompleted()),
    ]


@pytest.mark.asyncio(loop_scope="module")
async def test_from_iterable_observer_throws():
    xs = rx.from_iterable([1, 2, 3])
    error = Exception("error")

    async def asend(value: int) -> None:
        raise error

    obv: AsyncTestObserver[int] = AsyncTestObserver(asend)
    await xs.subscribe_async(obv)
    with pytest.raises(Exception):
        await obv

    assert obv.values == [(0, OnNext(1)), (0, OnError(error))]


@pytest.mark.asyncio(loop_scope="module")
async def test_run_empty_raises_stop_async_iteration():
    """rx.run on an empty observable should raise StopAsyncIteration, not CancelledError."""
    with pytest.raises(StopAsyncIteration) as exc_info:
        await rx.run(rx.empty())
    assert "completed without emitting" in str(exc_info.value)