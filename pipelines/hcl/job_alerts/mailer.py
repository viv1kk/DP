"""Alert mails for HCL WA job alerts: one mail per alert.

Each alert (one alert type on one job run) gets its own mail, with the
alert's details as a table and a link to the Dynamic Workload Console.

A sender has send(message) and reports a failure with one of:

MailUnavailable  The mail server could not be used: unreachable, login
                 refused, or a temporary (4xx) error. Not the alert's fault,
                 so the attempt is not counted and it is tried again on the
                 next run.
MailRejected     The server refused this mail itself: a permanent (5xx) error
                 such as a bad recipient. Counted towards max_attempts.

Any other exception is treated as MailUnavailable: when it is unclear why a
send failed, the alert is kept rather than given up on.

The transport (SMTP relay, Microsoft Graph) is not decided yet; `log` writes
the mail to the pipeline log instead of sending it.
"""
import fnmatch
import html
import logging
from dataclasses import dataclass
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
    alert_key: str = ""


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


# --- mail ---------------------------------------------------------------------

TYPE_LABELS = {JOB_ERROR: "error", JOB_LONG_RUNNING: "long running"}

CELL = "border:1px solid #c8c8c8;padding:4px 8px;vertical-align:top;font-size:13px"
LABEL = CELL + ";background:#f0f0f0;font-weight:bold;white-space:nowrap"


def _when(value)->str:
    if value is None:
        return ""
    try:
        cet, ist = value.astimezone(CET), value.astimezone(IST)
    except (AttributeError, ValueError):
        return str(value)
    return f"{cet:%Y-%m-%d %H:%M} CET / {ist:%Y-%m-%d %H:%M} IST"


def _num(value)->str:
    if value is None:
        return ""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    # Whole numbers (job numbers, return codes) in full; others to 0.1.
    return str(int(number)) if number.is_integer() else f"{number:.1f}"


def _job(alert:dict)->str:
    return (f"{alert.get('job_stream_workstation') or ''}#{alert.get('job_stream_name') or ''}"
            f".{alert.get('job_name') or ''}")


def _fields(alert:dict)->list:
    """(label, value) rows of the mail; empty values are left out."""
    error = alert["alert_type"] == JOB_ERROR
    status = " / ".join(x for x in (alert.get("common_status"), alert.get("internal_status")) if x)
    rows = [
        ("Alert", TYPE_LABELS.get(alert["alert_type"], alert["alert_type"]).capitalize()),
        ("Details", alert.get("alert_message") or ""),
        ("Job", _job(alert)),
        ("Job number", _num(alert.get("job_number"))),
        ("Workstation", alert.get("workstation") or ""),
        ("Folder", alert.get("folder") or ""),
        ("Status", status),
        ("Return code", _num(alert.get("return_code")) if error else ""),
        ("Scheduled", _when(alert.get("sched_time"))),
        ("Started", _when(alert.get("actual_start_time"))),
        ("Ended", _when(alert.get("actual_end_time")) if error else ""),
        ("Runtime (min)", _num(alert.get("runtime_minutes"))),
        ("Threshold (min)", _num(alert.get("threshold_minutes"))),
        ("Interval (min)", _num(alert.get("interval_minutes"))),
        ("Average runtime (min)", _num(alert.get("average_runtime_minutes"))),
        ("First detected", _when(alert.get("first_detected_at"))),
    ]
    return [(label, value) for label, value in rows if value]


def build_message(alert:dict, *, environment:str, dwc_url:str, sender:str, to:list, cc:list)->Message:
    """The mail for one alert."""
    prefix = f"[{environment}] " if environment else ""
    label = TYPE_LABELS.get(alert["alert_type"], alert["alert_type"])
    subject = (f"{prefix}HWA job {label}: {_job(alert)} (job {_num(alert.get('job_number'))})"
               f" - {alert.get('alert_message') or ''}").rstrip(" -")

    fields = _fields(alert)
    rows = "".join(f'<tr><td style="{LABEL}">{html.escape(k)}</td><td style="{CELL}">{html.escape(v)}</td></tr>'
                   for k, v in fields)
    color = "#b00020" if alert["alert_type"] == JOB_ERROR else "#9a6700"
    link = (f'<p style="font-size:13px">Open the <a href="{html.escape(dwc_url, quote=True)}">'
            f"Dynamic Workload Console</a>.</p>" if dwc_url else "")
    body = (
        '<html><body style="font-family:Segoe UI,Arial,sans-serif">'
        f'<p style="font-size:14px;color:{color};font-weight:bold">HCL Workload Automation job {html.escape(label)}'
        f'{html.escape(f" ({environment})" if environment else "")}</p>'
        f'<table style="border-collapse:collapse">{rows}</table>{link}'
        '<p style="font-size:11px;color:#666">Each alert is mailed once per job run. '
        "Sent by the BACC HCL_JOB_ALERTS pipeline.</p></body></html>"
    )
    text = "\n".join([f"HCL Workload Automation job {label}" + (f" ({environment})" if environment else ""), ""]
                     + [f"{k}: {v}" for k, v in fields]
                     + (["", f"Dynamic Workload Console: {dwc_url}"] if dwc_url else []))

    return Message(subject=subject, html=body, text=text, to=list(to), cc=list(cc), sender=sender,
                   alert_key=alert["alert_key"])


def mail_order(alert:dict):
    """Errors first, then oldest first."""
    return (alert["alert_type"] != JOB_ERROR, str(alert.get("first_detected_at") or ""), alert["alert_key"])
