"""Alert digest mails for HCL WA job alerts.

Each run sends one mail listing every alert still to mail, as a table. A
digest larger than `max_rows_per_mail` rows or `max_mail_kb` is split into
parts ("part 1/2").

A sender has send(message) and reports a failure with one of:

MailUnavailable  The mail server could not be used: unreachable, login
                 refused, or a temporary (4xx) error. Not the alerts' fault,
                 so the attempt is not counted and they are tried again on the
                 next run.
MailRejected     The server refused this mail itself: a permanent (5xx) error
                 such as a bad recipient or a mail that is too big. Counted
                 towards max_attempts.

Any other exception is treated as MailUnavailable: when it is unclear why a
send failed, the alerts are kept rather than given up on.

The transport (SMTP relay, Microsoft Graph) is not decided yet; `log` writes
the mail to the pipeline log instead of sending it.
"""
import fnmatch
import html
import logging
from dataclasses import dataclass, field
from .alerts import JOB_ERROR, JOB_LONG_RUNNING
from .load import CET, IST


class MailUnavailable(Exception):
    """The mail server could not be used; the attempt does not count."""


class MailRejected(Exception):
    """The mail server refused the mail; the attempt counts."""


@dataclass
class Message:
    subject: str
    html: str
    text: str
    to: list
    cc: list
    sender: str
    alert_keys: list = field(default_factory=list)


class LogSender:
    """Writes the mail to the log instead of sending it."""

    def __init__(self, logger:logging.Logger):
        self.logger = logger

    def send(self, message:Message):
        self.logger.info(
            f"[email transport=log] To: {', '.join(message.to) or '-'} | Cc: {', '.join(message.cc) or '-'} "
            f"| Subject: {message.subject}\n{message.text}"
        )


SENDERS = {"log": LogSender}


def make_sender(transport:str, logger:logging.Logger):
    if transport not in SENDERS:
        raise ValueError(f"Unknown email transport {transport!r}; one of {sorted(SENDERS)}")
    return SENDERS[transport](logger)


# --- exclusions ---------------------------------------------------------------

EXCLUDE_FIELDS = ("job_stream_workstation", "job_stream_name", "job_name", "workstation", "folder")


def is_excluded(alert:dict, rules:list)->bool:
    """True when every field of any rule matches the alert (wildcards, case ignored)."""
    for rule in rules:
        if rule and all(fnmatch.fnmatchcase(str(alert.get(f) or "").upper(), str(pattern).upper())
                        for f, pattern in rule.items()):
            return True
    return False


# --- digest -------------------------------------------------------------------

TYPE_LABELS = {JOB_ERROR: "Error", JOB_LONG_RUNNING: "Long running"}

HEADERS = ["Alert", "Job", "Job no.", "Folder", "Status", "RC", "Started (CET / IST)",
           "Runtime (min)", "Threshold (min)", "Avg runtime (min)", "Details", "First detected (CET / IST)"]

CELL = "border:1px solid #c8c8c8;padding:4px 6px;vertical-align:top;font-size:12px"
HEAD = CELL + ";background:#f0f0f0;text-align:left"


def _when(value)->str:
    if value is None:
        return ""
    try:
        cet, ist = value.astimezone(CET), value.astimezone(IST)
    except (AttributeError, ValueError):
        return str(value)
    return f"{cet:%Y-%m-%d %H:%M} / {ist:%H:%M}"


def _num(value)->str:
    if value is None:
        return ""
    try:
        return f"{float(value):g}"
    except (TypeError, ValueError):
        return str(value)


def _cells(alert:dict)->list:
    job = f"{alert.get('job_stream_workstation') or ''}#{alert.get('job_stream_name') or ''}.{alert.get('job_name') or ''}"
    status = alert.get("internal_status") or alert.get("common_status") or ""
    return [
        TYPE_LABELS.get(alert["alert_type"], alert["alert_type"]),
        job,
        _num(alert.get("job_number")),
        alert.get("folder") or "",
        status,
        _num(alert.get("return_code")) if alert["alert_type"] == JOB_ERROR else "",
        _when(alert.get("actual_start_time")),
        _num(alert.get("runtime_minutes")),
        _num(alert.get("threshold_minutes")),
        _num(alert.get("average_runtime_minutes")),
        alert.get("alert_message") or "",
        _when(alert.get("first_detected_at")),
    ]


def _html_row(alert:dict)->str:
    color = "#b00020" if alert["alert_type"] == JOB_ERROR else "#9a6700"
    cells = _cells(alert)
    first = f'<td style="{CELL};color:{color};font-weight:bold">{html.escape(cells[0])}</td>'
    rest = "".join(f'<td style="{CELL}">{html.escape(c)}</td>' for c in cells[1:])
    return f"<tr>{first}{rest}</tr>"


def _text_row(alert:dict)->str:
    c = _cells(alert)
    return f"- {c[0]}: {c[1]} (job {c[2]}, {c[3]}) {c[10]}; started {c[6]}"


def _subject(environment, alerts, part, parts):
    errors = sum(a["alert_type"] == JOB_ERROR for a in alerts)
    long_running = len(alerts) - errors
    counts = ", ".join(x for x in (
        f"{errors} error{'s' * (errors != 1)}" if errors else "",
        f"{long_running} long running" if long_running else "",
    ) if x)
    suffix = f" (part {part}/{parts})" if parts > 1 else ""
    prefix = f"[{environment}] " if environment else ""
    return f"{prefix}HWA job alerts: {counts}{suffix}"


def _body(alerts, rows_html, environment, dwc_url, part, parts):
    intro = (f"{len(alerts)} new HCL Workload Automation job alert{'s' * (len(alerts) != 1)}"
             + (f" ({environment})" if environment else "")
             + (f", part {part} of {parts}" if parts > 1 else "") + ".")
    link = (f'<p style="font-size:13px">Open the <a href="{html.escape(dwc_url, quote=True)}">'
            f"Dynamic Workload Console</a>.</p>" if dwc_url else "")
    head = "".join(f'<th style="{HEAD}">{html.escape(h)}</th>' for h in HEADERS)
    return (
        '<html><body style="font-family:Segoe UI,Arial,sans-serif">'
        f'<p style="font-size:13px">{html.escape(intro)}</p>{link}'
        f'<table style="border-collapse:collapse">'
        f"<thead><tr>{head}</tr></thead><tbody>{''.join(rows_html)}</tbody></table>"
        '<p style="font-size:11px;color:#666">Each alert is mailed once per job run. '
        "Sent by the BACC HCL_JOB_ALERTS pipeline.</p></body></html>"
    )


def _text(alerts, environment, dwc_url, part, parts):
    lines = [f"{len(alerts)} new HCL Workload Automation job alerts"
             + (f" ({environment})" if environment else "")
             + (f", part {part} of {parts}" if parts > 1 else "") + ":", ""]
    lines += [_text_row(a) for a in alerts]
    if dwc_url:
        lines += ["", f"Dynamic Workload Console: {dwc_url}"]
    return "\n".join(lines)


def _order(alert):
    return (alert["alert_type"] != JOB_ERROR, str(alert.get("first_detected_at") or ""), alert["alert_key"])


def build_messages(alerts:list, *, environment:str, dwc_url:str, sender:str, to:list, cc:list,
                   max_rows_per_mail:int, max_mail_kb:float)->list:
    """The digest mail(s) for `alerts`: errors first, then by first detection."""
    alerts = sorted(alerts, key=_order)
    max_bytes = max_mail_kb * 1024
    overhead = len(_body([], [], environment, dwc_url, 1, 1).encode())

    parts, current, size = [], [], overhead
    for alert in alerts:
        row = _html_row(alert)
        # HTML and text body both go into the mail; the text row is the smaller.
        row_size = 2 * len(row.encode())
        if current and (len(current) >= max_rows_per_mail or size + row_size > max_bytes):
            parts.append(current)
            current, size = [], overhead
        current.append((alert, row))
        size += row_size
    if current:
        parts.append(current)

    messages = []
    for i, part in enumerate(parts, start=1):
        part_alerts = [a for a, _ in part]
        messages.append(Message(
            subject=_subject(environment, part_alerts, i, len(parts)),
            html=_body(part_alerts, [r for _, r in part], environment, dwc_url, i, len(parts)),
            text=_text(part_alerts, environment, dwc_url, i, len(parts)),
            to=list(to), cc=list(cc), sender=sender,
            alert_keys=[a["alert_key"] for a in part_alerts],
        ))
    return messages
