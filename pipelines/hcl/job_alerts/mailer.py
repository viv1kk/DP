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

Transports: `smtp` sends through an anonymous (IP-based) SMTP relay, with no
login; `log` writes the mail to the pipeline log instead of sending it.
"""
import fnmatch
import html
import logging
import smtplib
from dataclasses import dataclass
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from pathlib import Path
import pandas as pd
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


def _smtp_failure(code, text, what:str)->Exception:
    """MailRejected for a permanent (5xx) reply, MailUnavailable otherwise."""
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    detail = f"{what}: {code} {text}".strip()
    return MailRejected(detail) if isinstance(code, int) and 500 <= code < 600 else MailUnavailable(detail)


class SmtpSender:
    """Sends through an anonymous (IP-based) SMTP relay: no login.

    One connection per mail, so a dropped connection costs one alert at most
    and nothing is held open between runs. Nothing is sent from __init__:
    building the sender with mail disabled never touches the relay.
    """

    def __init__(self, logger:logging.Logger, *, host:str, port:int=25, timeout:float=30,
                 starttls:bool=False):
        if not host:
            raise ValueError("email.smtp.host is empty")
        self.logger = logger
        self.host, self.port, self.timeout, self.starttls = host, int(port), float(timeout), bool(starttls)

    def _mime(self, message:Message)->EmailMessage:
        mime = EmailMessage()
        mime["Subject"] = message.subject
        mime["From"] = message.sender
        mime["To"] = ", ".join(message.to)
        if message.cc:
            mime["Cc"] = ", ".join(message.cc)
        mime["Date"] = formatdate(localtime=True)
        mime["Message-ID"] = make_msgid(domain=message.sender.rpartition("@")[2] or None)
        mime.set_content(message.text)
        mime.add_alternative(message.html, subtype="html")
        return mime

    def send(self, message:Message):
        mime = self._mime(message)
        try:
            with smtplib.SMTP(self.host, self.port, timeout=self.timeout) as server:
                if self.starttls:
                    server.starttls()
                # send_message takes the envelope recipients from To and Cc.
                refused = server.send_message(mime)
        except smtplib.SMTPRecipientsRefused as e:
            # Every recipient refused: rejected only if all refusals are permanent.
            codes = [code for code, _ in e.recipients.values()]
            detail = "; ".join(f"{rcpt}: {code} {text.decode('utf-8', 'replace') if isinstance(text, bytes) else text}"
                               for rcpt, (code, text) in e.recipients.items())
            if codes and all(500 <= code < 600 for code in codes):
                raise MailRejected(f"recipients refused: {detail}") from e
            raise MailUnavailable(f"recipients refused: {detail}") from e
        except smtplib.SMTPSenderRefused as e:
            raise _smtp_failure(e.smtp_code, e.smtp_error, f"sender {e.sender} refused") from e
        except smtplib.SMTPResponseException as e:
            # SMTPDataError, SMTPConnectError, SMTPHeloError and the like.
            raise _smtp_failure(e.smtp_code, e.smtp_error, type(e).__name__) from e
        except (smtplib.SMTPException, OSError) as e:
            # Server disconnected, unreachable, timeout, DNS failure.
            raise MailUnavailable(f"{type(e).__name__}: {e}") from e

        if refused:
            # Some recipients took the mail and some did not: count it as sent
            # (resending would duplicate it for the others) and say who missed it.
            self.logger.warning(f"Mail '{message.subject}' not delivered to: "
                                + "; ".join(f"{r}: {c} {t}" for r, (c, t) in refused.items()))


SENDERS = {"log": LogSender, "smtp": SmtpSender}


def make_sender(transport:str, logger:logging.Logger, smtp:dict|None=None):
    if transport == "smtp":
        return SmtpSender(logger, **(smtp or {}))
    if transport not in SENDERS:
        raise ValueError(f"Unknown email transport {transport!r}; one of {sorted(SENDERS)}")
    return SENDERS[transport](logger)


# --- exclusions ---------------------------------------------------------------

EXCLUDE_FIELDS = ("job_stream_workstation", "job_stream_name", "job_name", "workstation", "folder")


EXCLUDE_ENCODING = "utf-8-sig"      # Excel's "CSV UTF-8" writes a BOM


def read_exclusions(path)->list:
    """Rules from the exclusion CSV: one rule per row, blank cells left out.

    Columns: the EXCLUDE_FIELDS, plus any others (e.g. comment), which are
    ignored. A row with every pattern blank is skipped, not "exclude all".
    """
    df = pd.read_csv(path, encoding=EXCLUDE_ENCODING, dtype=str, keep_default_na=False)
    df.columns = [str(c).strip() for c in df.columns]
    missing = [f for f in EXCLUDE_FIELDS if f not in df.columns]
    if missing:
        raise ValueError(f"missing column(s) {missing}; expected {list(EXCLUDE_FIELDS)}")
    rules = []
    for row in df[list(EXCLUDE_FIELDS)].to_dict("records"):
        rule = {f: v.strip() for f, v in row.items() if v and v.strip()}
        if rule:
            rules.append(rule)
    return rules


class ExclusionList:
    """The exclusion CSV, re-read when it changes (it is replaced through the
    maintenance API). A file that cannot be read keeps the last good rules."""

    def __init__(self, path, logger:logging.Logger):
        self.path = Path(path)
        self.logger = logger
        self._stamp = None
        self._rules = []

    def rules(self)->list:
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            if self._stamp != "missing":
                self.logger.warning(f"Exclusion file {self.path} not found: no alerts excluded from mail")
            self._stamp, self._rules = "missing", []
            return self._rules

        stamp = (stat.st_mtime_ns, stat.st_size)
        if stamp != self._stamp:
            try:
                rules = read_exclusions(self.path)
            except Exception as e:
                # Remember the stamp so a bad file is reported once, not every run.
                self._stamp = stamp
                self.logger.error(f"Could not read exclusion file {self.path}, keeping the "
                                  f"{len(self._rules)} rules loaded before: {e}")
                return self._rules
            self._stamp, self._rules = stamp, rules
            self.logger.info(f"Loaded {len(rules)} mail exclusion rules from {self.path.name}")
        return self._rules


def is_excluded(alert:dict, rules:list)->bool:
    """True when every field of any rule matches the alert (wildcards, case ignored)."""
    for rule in rules:
        if rule and all(fnmatch.fnmatchcase(str(alert.get(f) or "").upper(), str(pattern).upper())
                        for f, pattern in rule.items()):
            return True
    return False


# --- mail ---------------------------------------------------------------------

TYPE_LABELS = {JOB_ERROR: "JOB ERROR", JOB_LONG_RUNNING: "JOB LONG RUNNING"}
COLORS = {JOB_ERROR: "#b00020", JOB_LONG_RUNNING: "#9a6700"}

CELL = "border:1px solid #c8c8c8;padding:4px 8px;vertical-align:top;font-size:13px"
LABEL = CELL + ";background:#f0f0f0;font-weight:bold;white-space:nowrap;width:180px"
SECTION = "padding:10px 0 4px 0;font-size:13px;font-weight:bold;color:#333"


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


def _label(alert:dict)->str:
    return TYPE_LABELS.get(alert["alert_type"], alert["alert_type"])


def _tag(alert:dict, environment:str)->str:
    """Fixed, searchable header: [HWA ALERT][QA][JOB ERROR]."""
    return f"[HWA ALERT]{f'[{environment}]' if environment else ''}[{_label(alert)}]"


def _sections(alert:dict)->list:
    """(section, [(label, value)]) of the mail. Every alert field is listed;
    a value that is not known shows as "-"."""
    get = lambda key: alert.get(key)
    text = lambda key: str(get(key) or "") or "-"
    when = lambda key: _when(get(key)) or "-"
    num = lambda key: _num(get(key)) or "-"
    runs = _num(get("average_runs"))
    average = num("average_runtime_minutes") + (f" (last {runs} runs)" if runs and runs != "0" else "")
    return [
        ("Affected", [
            ("Job", _job(alert)),
            ("Job name", text("job_name")),
            ("Job stream", text("job_stream_name")),
            ("Job stream workstation", text("job_stream_workstation")),
            ("Workstation", text("workstation")),
            ("Folder", text("folder")),
        ]),
        ("Alert", [
            ("Alert type", _label(alert)),
            ("Reason", text("alert_message")),
            ("Status", text("common_status")),
            ("Internal status", text("internal_status")),
            ("Return code", num("return_code")),
        ]),
        ("Run", [
            ("Job number", num("job_number")),
            ("Scheduled", when("sched_time")),
            ("Started", when("actual_start_time")),
            ("Ended", when("actual_end_time")),
            ("Runtime (min)", num("runtime_minutes")),
            ("Threshold (min)", num("threshold_minutes")
                + (f" (based on {get('threshold_basis')})" if get("threshold_minutes") and get("threshold_basis") else "")),
            ("Interval (min)", num("interval_minutes")
                + (f" (from {get('interval_source')})" if get("interval_minutes") and get("interval_source") else "")),
            ("Average runtime (min)", average),
        ]),
        ("Reference", [
            ("First detected", when("first_detected_at")),
            ("Alert key", text("alert_key")),
            ("Job ID", text("job_id")),
        ]),
    ]


def build_message(alert:dict, *, environment:str, dwc_url:str, sender:str, to:list, cc:list)->Message:
    """The mail for one alert.

    Subject and first line start with the same fixed tag, e.g.
    "[HWA ALERT][PROD][JOB ERROR] WS#STREAM.JOB (job 1234)", so mails can be
    searched or filtered on the tag, the alert type, the environment or the job.
    """
    tag = _tag(alert, environment)
    headline = f"{_job(alert)} (job {_num(alert.get('job_number')) or '-'})"
    reason = alert.get("alert_message") or ""
    subject = f"{tag} {headline}" + (f" - {reason}" if reason else "")
    sections = _sections(alert)
    color = COLORS.get(alert["alert_type"], "#333")
    esc = html.escape

    tables = "".join(
        f'<div style="{SECTION}">{esc(title)}</div><table style="border-collapse:collapse;width:100%;max-width:760px">'
        + "".join(f'<tr><td style="{LABEL}">{esc(k)}</td><td style="{CELL}">{esc(v)}</td></tr>' for k, v in rows)
        + "</table>"
        for title, rows in sections)
    link = (f'<p style="font-size:13px">Dynamic Workload Console: <a href="{esc(dwc_url, quote=True)}">'
            f"{esc(dwc_url)}</a></p>" if dwc_url else "")
    body = (
        '<html><body style="font-family:Segoe UI,Arial,sans-serif;color:#222">'
        f'<div style="border-left:6px solid {color};background:#f7f7f7;padding:8px 12px;max-width:748px">'
        f'<div style="font-size:15px;font-weight:bold;color:{color}">{esc(tag)}</div>'
        f'<div style="font-size:14px;font-weight:bold;margin-top:4px">{esc(headline)}</div>'
        + (f'<div style="font-size:13px;margin-top:2px">{esc(reason)}</div>' if reason else "")
        + f"</div>{tables}{link}"
        '<p style="font-size:11px;color:#666">One mail per alert per job run. '
        "Sent by the BACC HCL_JOB_ALERTS pipeline.</p></body></html>"
    )

    lines = [tag, headline] + ([reason] if reason else [])
    for title, rows in sections:
        lines += ["", f"--- {title} ---"] + [f"{k}: {v}" for k, v in rows]
    if dwc_url:
        lines += ["", f"Dynamic Workload Console: {dwc_url}"]
    lines += ["", "One mail per alert per job run. Sent by the BACC HCL_JOB_ALERTS pipeline."]

    return Message(subject=subject, html=body, text="\n".join(lines), to=list(to), cc=list(cc),
                   sender=sender, alert_key=alert["alert_key"])


def mail_order(alert:dict):
    """Errors first, then oldest first."""
    return (alert["alert_type"] != JOB_ERROR, str(alert.get("first_detected_at") or ""), alert["alert_key"])
