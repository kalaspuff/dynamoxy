"""Errors of the application's services. Their messages hold no personal values."""


class AppError(Exception):
    """Base class of the application's errors."""


class AccountIdTakenError(AppError):
    """The account id is in use, or was used by an account that was erased."""


class SubdomainTakenError(AppError):
    """Another account has the subdomain."""


class BillingEmailTakenError(AppError):
    """Another account has the billing e-mail."""


class AccountNotFoundError(AppError):
    """There is no such account."""


class AccountNotActiveError(AppError):
    """The account is being erased, is gone or never existed."""


class MemberIdTakenError(AppError):
    """The account has another member with this id."""


class MemberNotFoundError(AppError):
    """The account has no such member."""


class EmailTakenError(AppError):
    """Another member has the e-mail."""


class BadgeNumberTakenError(AppError):
    """Another member has the badge number."""


class ApiKeyTakenError(AppError):
    """A key with this hash exists already."""
