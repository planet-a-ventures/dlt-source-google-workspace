"""A source loading entities from Google Workspace"""

import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any, Dict, Iterable, List, Optional, Sequence
import dlt
from dlt.common.typing import TDataItem
from dlt.sources import DltResource
from googleapiclient.errors import HttpError
from .api_client import get_calendar_service, get_directory_service, get_gmail_service

logger = logging.getLogger(__name__)

# Per-user Calendar API errors that mean "this account simply has no calendar to
# read" rather than "the whole integration is broken". We skip the user and move
# on, mirroring the old Pipedream org-calendar-source behaviour, instead of
# letting one un-provisioned account fail the entire extract:
#   - notACalendarUser (403): user isn't signed up for / licensed for Calendar
#     (shared mailboxes, service/no-license accounts, etc.)
#   - notFound (404): primary calendar doesn't exist for this user
_CALENDAR_SKIP_REASONS = {"notACalendarUser", "notFound"}


def _http_error_reason(err: HttpError) -> Optional[str]:
    """Best-effort extraction of Google's machine-readable error `reason`."""
    try:
        payload = json.loads(err.content.decode("utf-8"))
        errors = payload.get("error", {}).get("errors") or []
        if errors:
            return errors[0].get("reason")
        return payload.get("error", {}).get("status")
    except Exception:
        return None


class Table(StrEnum):
    USERS = "users"
    CALENDAR_EVENTS = "calendar_events"
    GMAIL_MESSAGES = "gmail_messages"


# Event types mirrored from the org-calendar-source Pipedream component so the
# two capture the same set of calendar entries. A tuple (not a list) on purpose:
# dlt turns the transformer signature into a dataclass config spec, and a mutable
# default (list) is rejected with "mutable default ... is not allowed".
CALENDAR_EVENT_TYPES = (
    "default",
    "focusTime",
    "outOfOffice",
    "workingLocation",
)

# How far back / forward to poll on every run, in days. Wide and overlapping on
# purpose: each run re-upserts (merge on composite id) whatever falls in the
# window, so a generous window is what lets reschedules/cancellations of
# already-captured events get reflected without needing true incremental cursor
# tracking.
#
# Both are plain function args on the `calendar_events` transformer below, which
# means dlt's config injection can override them per-run WITHOUT a code change or
# a new release — e.g. to backfill the last month once, run with
#   SOURCES__GOOGLE_WORKSPACE__CALENDAR_EVENTS__LOOKBACK_DAYS=31
# set in the environment, then let the normal (small-window) schedule resume.
CALENDAR_LOOKBACK_DAYS = 7
CALENDAR_LOOKAHEAD_DAYS = 90


# TODO: Workaround for the fact that when `add_limit` is used, the yielded entities
# become dicts instead of first-class entities
def __get_id(obj):
    if isinstance(obj, dict):
        return obj.get("id")
    return getattr(obj, "id", None)


def use_id(entity: Dict[str, Any], **kwargs) -> dict:
    return entity | {"_dlt_id": __get_id(entity)}


@dlt.resource(
    selected=False,
    parallelized=True,
    write_disposition="merge",
    merge_key="id",
)
def users(domain: str) -> Iterable[TDataItem]:
    directory_service = get_directory_service()

    next_page_token = None
    while True:
        results = (
            directory_service.users()
            .list(domain=domain, maxResults=500, pageToken=next_page_token)
            .execute()
        )
        yield results.get("users", [])
        next_page_token = results.get("nextPageToken", None)
        if next_page_token is None:
            break


@dlt.transformer(
    max_table_nesting=1,
    parallelized=True,
)
async def user_details(users: List[Any]):
    for user in users:
        yield dlt.mark.with_hints(
            item=use_id({key: user[key] for key in user if key not in ["kind"]}),
            hints=dlt.mark.make_hints(
                table_name=Table.USERS.value,
                primary_key="id",
                merge_key="id",
                write_disposition="merge",
            ),
            # needs to be a variant due to https://github.com/dlt-hub/dlt/pull/2109
            create_table_variant=True,
        )


def use_composite_id(entity: Dict[str, Any], owner_id: str) -> dict:
    # Event ids are only unique *within* a single calendar — the same meeting
    # shows up with the same event id on every attendee's calendar — so the
    # dedupe/merge key has to be scoped per calendar owner, same as
    # org-calendar-source's `${entry.id}__${user.id}` emit id.
    return entity | {"_dlt_id": f"{entity.get('id')}__{owner_id}"}


@dlt.transformer(
    max_table_nesting=1,
    parallelized=True,
)
async def calendar_events(
    users: List[Any],
    event_types: Sequence[str] = CALENDAR_EVENT_TYPES,
    lookback_days: int = CALENDAR_LOOKBACK_DAYS,
    lookahead_days: int = CALENDAR_LOOKAHEAD_DAYS,
):
    # `lookback_days` / `lookahead_days` are dlt-injectable: override via config
    # or env (SOURCES__GOOGLE_WORKSPACE__CALENDAR_EVENTS__LOOKBACK_DAYS=...) for
    # one-off backfills without touching code.
    now = datetime.now(timezone.utc)
    time_min = now - timedelta(days=lookback_days)
    time_max = now + timedelta(days=lookahead_days)

    for user in users:
        primary_email = user.get("primaryEmail")
        org_unit_path = user.get("orgUnitPath")
        owner_id = user.get("id") or primary_email

        if not primary_email or org_unit_path != "/":
            continue

        calendar_service = get_calendar_service(primary_email)

        page_token = None
        while True:
            try:
                results = (
                    calendar_service.events()
                    .list(
                        calendarId="primary",
                        singleEvents=True,
                        orderBy="startTime",
                        eventTypes=list(event_types),
                        timeMin=time_min.isoformat(),
                        timeMax=time_max.isoformat(),
                        maxResults=2500,
                        pageToken=page_token,
                    )
                    .execute()
                )
            except HttpError as err:
                reason = _http_error_reason(err)
                if err.resp.status in (403, 404) and reason in _CALENDAR_SKIP_REASONS:
                    # This account has no readable calendar — skip it, don't fail
                    # the whole run. Any other 403/404 (e.g. delegation misconfig)
                    # still raises so real problems stay loud.
                    logger.warning(
                        "Skipping calendar for %s: %s", primary_email, reason
                    )
                    break
                raise

            for entry in results.get("items", []):
                yield dlt.mark.with_hints(
                    item=use_composite_id(entry, owner_id)
                    | {
                        "calendar_owner_id": user.get("id"),
                        "calendar_owner_email": primary_email,
                    },
                    hints=dlt.mark.make_hints(
                        table_name=Table.CALENDAR_EVENTS.value,
                        primary_key="_dlt_id",
                        merge_key="_dlt_id",
                        write_disposition="merge",
                    ),
                    # needs to be a variant due to https://github.com/dlt-hub/dlt/pull/2109
                    create_table_variant=True,
                )

            page_token = results.get("nextPageToken")
            if not page_token:
                break


def _gmail_header(headers: List[Dict[str, str]], name: str) -> Optional[str]:
    name_lower = name.lower()
    for header in headers or []:
        if header.get("name", "").lower() == name_lower:
            return header.get("value")
    return None


def _decode_gmail_body_data(data: str) -> str:
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)).decode(
        "utf-8", errors="replace"
    )


def _extract_gmail_body(payload: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """Walk a Gmail message payload's MIME tree for the text/plain and
    text/html bodies (recurses into `parts` for multipart messages)."""
    body: Dict[str, Optional[str]] = {"text": None, "html": None}

    def _walk(part: Dict[str, Any]) -> None:
        mime_type = part.get("mimeType", "")
        data = (part.get("body") or {}).get("data")
        if data:
            if mime_type == "text/plain" and body["text"] is None:
                body["text"] = _decode_gmail_body_data(data)
            elif mime_type == "text/html" and body["html"] is None:
                body["html"] = _decode_gmail_body_data(data)
        for child in part.get("parts") or []:
            _walk(child)

    _walk(payload)
    return body


def _resolve_gmail_label_ids(gmail_service, label_names: Sequence[str]) -> List[str]:
    """Resolve human-readable label names to their IDs for this mailbox.

    Custom label IDs are mailbox-specific even for an identically-named label,
    so this must be re-resolved per mailbox (can't cache across users). System
    labels (INBOX, IMPORTANT, ...) already have id == name, so this also just
    works for those without any special-casing.
    """
    available = (
        gmail_service.users().labels().list(userId="me").execute().get("labels", [])
    )
    by_name = {label["name"].lower(): label["id"] for label in available}

    label_ids = []
    for name in label_names:
        label_id = by_name.get(name.lower())
        if label_id is None:
            logger.warning("Gmail label %r not found for this mailbox — skipping", name)
            continue
        label_ids.append(label_id)
    return label_ids


def _shape_gmail_message(
    message: Dict[str, Any], mailbox_owner_email: str
) -> Dict[str, Any]:
    payload = message.get("payload") or {}
    headers = payload.get("headers") or []
    body = _extract_gmail_body(payload)

    return {
        "id": message["id"],
        "thread_id": message.get("threadId"),
        "mailbox_owner_email": mailbox_owner_email,
        "from_email": _gmail_header(headers, "From"),
        "to_emails": _gmail_header(headers, "To"),
        "cc_emails": _gmail_header(headers, "Cc"),
        "subject": _gmail_header(headers, "Subject"),
        "sent_at": _gmail_header(headers, "Date"),
        "internal_date": message.get("internalDate"),
        "label_ids": message.get("labelIds") or [],
        "snippet": message.get("snippet"),
        "body_text": body["text"],
        "body_html": body["html"],
    }


@dlt.resource(
    parallelized=True,
    write_disposition="merge",
    primary_key="id",
    merge_key="id",
)
def gmail_messages() -> Iterable[TDataItem]:
    """One row per Gmail message carrying at least one configured label, for
    each mailbox in `gmail_mailboxes`.

    Unlike `users`/`calendar_events`, this does NOT iterate every domain user
    — `gmail_mailboxes` is a fixed, explicitly-configured list, impersonated
    via the same domain-wide-delegation service account. Read-only
    (gmail.readonly) scope only — never modifies, sends, labels, or deletes
    mail.

    Label-scoped at the API call itself (`labelIds` on `messages.list`), not
    pulled-then-filtered client-side — mailboxes can be large, so this only
    ever fetches the messages the configured label(s) already narrow down to.
    A message matching more than one configured label is only fetched once
    (`seen_message_ids`), not once per matching label.

    `mailboxes`/`label_names` are looked up here as plain local variables,
    NOT as function parameter defaults — `dlt.config[...]` resolves eagerly
    wherever it's written, and as a parameter default that happens at
    module-IMPORT time, handing `@dlt.resource` a real (mutable) list to
    reflect into a `dataclasses.dataclass` field default. Python dataclasses
    reject mutable field defaults outright (`ValueError: mutable default
    <class 'list'> for field ... is not allowed`) — resolving inside the
    function body sidesteps this entirely.
    """
    mailboxes: Sequence[str] = dlt.config["gmail_mailboxes"]
    label_names: Sequence[str] = dlt.config["gmail_label_names"]

    for mailbox in mailboxes:
        gmail_service = get_gmail_service(mailbox)
        label_ids = _resolve_gmail_label_ids(gmail_service, label_names)
        if not label_ids:
            logger.warning(
                "No matching Gmail labels %s for %s — skipping mailbox",
                label_names,
                mailbox,
            )
            continue

        seen_message_ids: set = set()
        for label_id in label_ids:
            page_token = None
            while True:
                results = (
                    gmail_service.users()
                    .messages()
                    .list(
                        userId="me",
                        labelIds=[label_id],
                        maxResults=500,
                        pageToken=page_token,
                    )
                    .execute()
                )

                for ref in results.get("messages", []):
                    if ref["id"] in seen_message_ids:
                        continue
                    seen_message_ids.add(ref["id"])

                    message = (
                        gmail_service.users()
                        .messages()
                        .get(userId="me", id=ref["id"], format="full")
                        .execute()
                    )
                    yield _shape_gmail_message(message, mailbox_owner_email=mailbox)

                page_token = results.get("nextPageToken")
                if not page_token:
                    break


@dlt.source(name="google_workspace")
def source(domain: str, limit=-1) -> Sequence[DltResource]:
    my_users = users(domain=domain)
    if limit > 0:
        my_users = my_users.add_limit(limit)

    return (my_users | user_details()), (my_users | calendar_events()), gmail_messages()


__all__ = ["source"]
