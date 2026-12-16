import re

SECRET_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"(?i)([?&](?:token|session|code)=)[^&\s\"]+"),
    re.compile(r"sk-[A-Za-z0-9_\-]{6,}"),
    re.compile(r"tp-[A-Za-z0-9_\-]{6,}"),
    re.compile(r"(?i)(Bearer)\s+[A-Za-z0-9._\-=/+]{6,}"),
    re.compile(r"(?i)(--token)(?:=|\s+)[^\s]+"),
    re.compile(r"(?i)(--api-key)(?:=|\s+)[^\s]+"),
    re.compile(r"(?i)(authorization)(=|:)\s*[^\s]+"),
    re.compile(r"(?i)(cookie)(=|:)\s*[^\s]+"),
    re.compile(r"(?i)(password|passwd|secret)(=|:)[^\s]+"),
    re.compile(r"github_pat_[A-Za-z0-9_\-]{6,}", re.IGNORECASE),
    re.compile(r"gh[pousr]_[A-Za-z0-9_\-]{6,}", re.IGNORECASE),
    re.compile(r"glpat-[A-Za-z0-9_\-]{6,}", re.IGNORECASE),
    re.compile(r"(?i)(https://)[^/@\s]+@"),
]


def redact_text(value: str) -> str:
    result = value
    result = SECRET_PATTERNS[0].sub(r"\1***REDACTED***", result)
    result = SECRET_PATTERNS[1].sub("sk-***REDACTED***", result)
    result = SECRET_PATTERNS[2].sub("tp-***REDACTED***", result)
    result = SECRET_PATTERNS[3].sub(r"\1 ***REDACTED***", result)
    result = SECRET_PATTERNS[4].sub(r"\1 ***REDACTED***", result)
    result = SECRET_PATTERNS[5].sub(r"\1 ***REDACTED***", result)
    result = SECRET_PATTERNS[6].sub(r"\1\2 ***REDACTED***", result)
    result = SECRET_PATTERNS[7].sub(r"\1\2 ***REDACTED***", result)
    result = SECRET_PATTERNS[8].sub(r"\1=***REDACTED***", result)
    result = SECRET_PATTERNS[9].sub("github_pat_***REDACTED***", result)
    result = SECRET_PATTERNS[10].sub("gh*_***REDACTED***", result)
    result = SECRET_PATTERNS[11].sub("glpat-***REDACTED***", result)
    result = SECRET_PATTERNS[12].sub(r"\1***REDACTED***@", result)
    return result
