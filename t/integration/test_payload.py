"""Task arguments offloaded to the payload store (#7911)."""
import pytest

from celery import chain, uuid
from celery.app.payload import PAYLOAD_REF_HEADER
from celery.exceptions import PayloadNotFoundError
from celery.signals import before_task_publish
from t.integration.conftest import flaky
from t.integration.tasks import get_redis_connection, identity, redis_echo, retry_with_args

TIMEOUT = 60
THRESHOLD = 1000
BIG = 'x' * 50_000
OTHER_BIG = 'y' * 50_000


@pytest.fixture(autouse=True)
def redis_backend(app):
    if not app.conf.result_backend.startswith('redis'):
        pytest.skip('Requires redis result backend.')
    return app.backend


@pytest.fixture
def published():
    """Messages published during the test, as sent to the broker."""
    messages = []

    def on_publish(sender, body, exchange, routing_key, headers, properties, **kwargs):
        messages.append({
            'body': body,
            'exchange': exchange,
            'routing_key': routing_key,
            'headers': dict(headers),
            **properties,
        })

    before_task_publish.connect(on_publish, weak=False)
    yield messages
    before_task_publish.disconnect(on_publish)


def payload_ref(message):
    return message['headers'].get(PAYLOAD_REF_HEADER)


class test_offloaded_arguments:

    @flaky
    @pytest.mark.parametrize('compression', [None, 'gzip'])
    def test_task_runs_with_offloaded_args(self, manager, redis_backend, published, compression):
        result = identity.apply_async(
            (BIG,), payload_offload_threshold=THRESHOLD, compression=compression)
        assert result.get(timeout=TIMEOUT) == BIG

        message, = published
        assert message['body'][:2] == ((), {})
        # Kept after the task succeeded, in case the message is delivered
        # again, but not forever.
        ttl = redis_backend.client.ttl(payload_ref(message)['key'])
        assert 0 < ttl <= redis_backend.expires

    @flaky
    def test_small_args_stay_in_the_message(self, manager, published):
        result = identity.apply_async(('small',), payload_offload_threshold=THRESHOLD)
        assert result.get(timeout=TIMEOUT) == 'small'

        message, = published
        assert message['body'][0] == ('small',)
        assert payload_ref(message) is None

    @flaky
    def test_message_delivered_twice_runs_twice(self, app, manager, published):
        redis_key = f'payload-echo-{uuid()}'
        connection = get_redis_connection()
        try:
            result = redis_echo.apply_async(
                (BIG, redis_key), payload_offload_threshold=THRESHOLD)
            result.get(timeout=TIMEOUT)

            message, = published
            assert payload_ref(message)
            with app.producer_or_acquire() as producer:
                producer.publish(serializer='json', **message)

            def both_ran():
                assert connection.lrange(redis_key, 0, -1) == [BIG.encode()] * 2

            manager.wait_for(both_ran, AssertionError, 'the second delivery to run')
            assert result.successful()
        finally:
            connection.delete(redis_key)

    @flaky
    def test_missing_payload_fails_the_task(self, manager, redis_backend, published):
        # The countdown leaves time to delete the payload before it's read.
        result = identity.apply_async(
            (BIG,), payload_offload_threshold=THRESHOLD, countdown=3)
        message, = published
        assert redis_backend.client.delete(payload_ref(message)['key']) == 1

        with pytest.raises(PayloadNotFoundError):
            result.get(timeout=TIMEOUT)
        assert result.failed()
        # The worker still runs tasks.
        assert identity.delay('alive').get(timeout=TIMEOUT) == 'alive'

    @flaky
    @pytest.mark.parametrize('new_args', [[], ['small'], [OTHER_BIG]],
                             ids=['empty', 'small', 'big'])
    def test_retry_runs_with_its_own_args(self, manager, published, new_args):
        # The threshold comes from the task here, so it applies to the
        # message sent by the retry too.
        result = retry_with_args.delay(BIG, retry_args=new_args)
        assert result.get(timeout=TIMEOUT) == new_args
        assert payload_ref(published[0])

    @flaky
    def test_chain_with_offloaded_args(self, manager, published):
        step = identity.s().set(payload_offload_threshold=THRESHOLD)
        result = chain(step.clone((BIG,)), step.clone())()
        assert result.get(timeout=TIMEOUT) == BIG
        assert payload_ref(published[0])
