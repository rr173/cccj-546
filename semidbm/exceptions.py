class DBMError(Exception):
    pass


class DBMLoadError(DBMError):
    pass


class DBMChecksumError(DBMError):
    pass


class ReviewError(DBMError):
    """Base error for problems related to range reviews."""


class ReviewConflict(ReviewError):
    """A reviewed range was modified after the review was opened.

    Raised when a release is requested for a review whose range saw a
    successful insert, overwrite, or delete after the review was opened.
    """


class DeliveryError(DBMError, ValueError):
    """Base class for batch revision and change delivery problems.

    It also derives from :class:`ValueError` so callers catching the
    standard argument-error exception still see bad delivery requests.
    """


class BatchError(DeliveryError):
    """A batch revision was invalid or could not be committed atomically."""


class SubscriberError(DeliveryError):
    """A named downstream subscriber is unknown or cannot be used."""


class AckError(DeliveryError):
    """An acknowledgement position is invalid (for example in the future)."""


class ExpiryError(DBMError, ValueError):
    """Base error for expiry registration and watermark problems.

    It also derives from :class:`ValueError` so callers catching the
    standard argument-error exception still see bad expiry requests.
    """


class WatermarkError(ExpiryError):
    """A requested cleanup watermark is not strictly above the current one."""


class HoldError(DBMError):
    """Base error for investigation hold (evidence preservation) problems."""


class HoldClosed(HoldError):
    """An investigation hold has been closed and can no longer be used."""


class TransactionError(DBMError):
    """A read transaction is invalid (for example already closed)."""
