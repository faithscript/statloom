"""core/api/publisher.py: how the API tells the queue that a job exists.

Navigation:
  JobPublisher   protocol: publish(job_id)
  PublishFailed  a publish that did not succeed (carries no payload)

Only the job id travels: state lives in Postgres, never in the message. The Kafka
implementation is core/api/kafka_publisher.py (Component 7). Most API tests use the recording fake
in tests/fakes.py.
"""
from typing import Protocol


class PublishFailed(Exception):
    """Delivery was NOT CONFIRMED. It does not prove the message was not stored: a lost acknowledgement
    or a timeout can leave it in the broker, so callers must never assume a failed publish left no
    message. The job stays `queued` (see Q1)."""


class JobPublisher(Protocol):
    def publish(self, job_id: str) -> None:
        """Publish `job_id`; raise PublishFailed if it was not acknowledged."""
