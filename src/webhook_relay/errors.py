"""Errors that services raise on purpose. Their messages are safe to show and to log."""


class WebhookRelayError(Exception):
    """Base class, so that entry points can handle all expected errors in one place."""


class NotFoundError(WebhookRelayError):
    """The resource does not exist, or belongs to another customer."""


class InvalidNameError(WebhookRelayError):
    """A customer name is empty, too long or not printable."""
