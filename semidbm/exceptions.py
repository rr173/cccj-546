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
