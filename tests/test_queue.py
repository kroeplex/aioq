import aioq


def test_Queue__is_its_name() -> None:
    assert aioq.Queue('emails') == aioq.Queue('emails')
    assert {aioq.Queue('emails'): 1}[aioq.Queue('emails')] == 1
    assert aioq.Queue('emails') != aioq.Queue('images')
