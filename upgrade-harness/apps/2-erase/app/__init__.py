"""Accounts of a workspace product, their members and API keys, and account erasure."""

from app.erasure import ErasureFailure, ErasureReport, erase_account, get_erasure_report
from app.errors import (
    AccountIdTakenError,
    AccountNotActiveError,
    AccountNotFoundError,
    ApiKeyTakenError,
    AppError,
    BadgeNumberTakenError,
    BillingEmailTakenError,
    EmailTakenError,
    MemberIdTakenError,
    MemberNotFoundError,
    SubdomainTakenError,
)
from app.models import MODELS, Account, AccountStatus, ApiKey, Member
from app.services import add_member, change_member_email, create_api_key, look_up_api_key, sign_up

__all__ = [
    "MODELS",
    "Account",
    "AccountIdTakenError",
    "AccountNotActiveError",
    "AccountNotFoundError",
    "AccountStatus",
    "ApiKey",
    "ApiKeyTakenError",
    "AppError",
    "BadgeNumberTakenError",
    "BillingEmailTakenError",
    "EmailTakenError",
    "ErasureFailure",
    "ErasureReport",
    "Member",
    "MemberIdTakenError",
    "MemberNotFoundError",
    "SubdomainTakenError",
    "add_member",
    "change_member_email",
    "create_api_key",
    "erase_account",
    "get_erasure_report",
    "look_up_api_key",
    "sign_up",
]
