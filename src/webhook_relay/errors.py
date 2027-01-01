"""Errors that services raise on purpose. Their messages are safe to show and to log."""


class WebhookRelayError(Exception):
    """Base class, so that entry points can handle all expected errors in one place."""


class NotFoundError(WebhookRelayError):
    """The resource does not exist, or belongs to another customer."""


class DatabaseUnavailableError(WebhookRelayError):
    """Postgres cannot be reached, dropped the connection or did not answer in time.

    If this happens during a commit, the change may or may not be stored.
    """


class InvalidNameError(WebhookRelayError):
    """A customer name is empty, too long or not printable."""


class InvalidUrlError(WebhookRelayError):
    """An endpoint URL is not acceptable. The message never repeats the URL."""


class EndpointLimitError(WebhookRelayError):
    """The customer already has the maximum number of active endpoints."""


class EndpointDisabledError(WebhookRelayError):
    """Deliveries of a disabled endpoint cannot be replayed."""


class DeliveryNotFailedError(WebhookRelayError):
    """Only failed deliveries can be replayed."""


class InvalidPayloadError(WebhookRelayError):
    """An event payload is not strict JSON. The message never repeats any of it."""


class IdempotencyKeyReusedError(WebhookRelayError):
    """The customer already used this idempotency key for an event with other bytes."""


class SecretDecryptionError(WebhookRelayError):
    """A stored signing secret cannot be decrypted."""


class UnknownEncryptionKeyError(SecretDecryptionError):
    """A stored signing secret was encrypted with a key that is not configured."""
