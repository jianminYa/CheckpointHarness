"""Standalone HTML snapshot. All untrusted values are emitted only as escaped text."""

from datetime import datetime, timezone
from html import escape
from pathlib import Path

from .redactor import redact_text
from .tasks import home, jobs, patch, trace

LABELS = {
    "worker.checkpoint_saved": "Checkpoint saved",
    "worker.resume_failed": "Session interrupted",
    "worker.checkpoint_restored": "Checkpoint restored",
    "worker.finished": "Turn finished",
    "worker.run_rolled_back": "Turn rolled back",
    "worker.recovery_checked": "Recovery checked",
    "review.test_started": "Independent tests started",
    "review.test_finished": "Independent tests finished",
    "review.reconciled": "Receipt checked",
    "task.failed": "Task failed",
    "task.accepted": "Change accepted",
    "task.empty": "No patch returned",
}


def esc(value):
    return escape(redact_text(str(value)))


def badge(value):
    tone = (
        "good"
        if value in {"accepted", "verified"}
        else "info"
        if value in {"ready", "queued", "running", "verifying"}
        else "warn"
    )
    return f'<span class="badge {tone}">{esc(value.replace("_", " ").capitalize())}</span>'


def stamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%H:%M:%S")


def timeline(events):
    lines = []
    for e in events:
        kind = e["event"]
        if kind not in LABELS:
            continue
        tone = ""
        label = LABELS[kind]
        if kind == "worker.finished":
            label = (
                "Turn completed"
                if e.get("status") == "completed"
                else f"Turn {e.get('status', 'finished')}"
            )
            tone = "good" if e.get("status") == "completed" else "warn"
        elif kind == "review.test_finished":
            passed = e.get("exit_code") == 0
            label = "Independent tests passed" if passed else "Independent tests failed"
            tone = "good" if passed else "warn"
        elif kind in {"worker.resume_failed", "task.failed", "task.empty"}:
            tone = "warn"
        elif kind in {"worker.checkpoint_restored", "task.accepted"}:
            tone = "good"
        detail = " · ".join([f"Turn {e['turn']}"] if e.get("turn") else [])
        if e.get("tree"):
            detail += f" · {e['tree'][:10]}"
        if kind == "worker.resume_failed":
            detail += " · restoring files"
        if e.get("model") == "fresh_exec_with_context":
            detail += " · fresh session"
        lines.append(
            f'<li class="{tone}"><time>{stamp(e["timestamp"])}</time><b>{esc(label)}</b><small>{esc(detail.strip(" ·"))}</small></li>'
        )
    return "".join(lines) or "<li>Waiting for events</li>"


def changes(root):
    try:
        raw = patch(root).decode(errors="replace")
    except (OSError, ValueError):
        return '<div class="empty">No complete patch in this snapshot.</div>'
    output = []
    for line in raw[:100000].splitlines():
        style = (
            "meta"
            if line.startswith(("--- ", "+++ ", "@@", "diff ", "index "))
            else "plus"
            if line.startswith("+")
            else "minus"
            if line.startswith("-")
            else ""
        )
        output.append(f'<span class="{style}">{esc(line)}</span>')
    if len(raw) > 100000:
        output.append("<span>… truncated · use diff for the full change</span>")
    return "<pre>" + "".join(output) + "</pre>"


def panel(data, index):
    root = home() / data["id"]
    events = trace(root)
    source = data["source"]
    reviewed = data.get("tree", "")
    files = data["files"]
    file_names = ", ".join(files[:4]) + (" …" if len(files) > 4 else "")
    state = data["status"]
    note = esc(data.get("error", ""))
    if state == "verified":
        note = "Review the patch above. Acceptance requires confirmation in the terminal."
    if state == "interrupted":
        note = "Worker stopped. Check the last recorded operation before taking action."
    if state == "accepted":
        note = "Delivered locally · " + esc(data["commit"][:10])
    stats = [
        ("Turns", data["turn"]),
        ("Changed files", len(files)),
        ("Restores", sum(e["event"] == "worker.checkpoint_restored" for e in events)),
        ("Tested tree", reviewed[:10] or "—"),
    ]
    stats = "".join(f"<div><small>{k}</small><strong>{esc(v)}</strong></div>" for k, v in stats)
    short_id = data["id"][:8]
    title = "Unit pricing and negative quantities" if data["demo"] else data["title"]
    nav = f'''<button data-tab="{index}" aria-pressed="{str(index == 0).lower()}">{badge(state)}
    <code>{esc(short_id)}</code><b>{esc(title)}</b><small>{esc(Path(source["path"]).name)} / {esc(source["branch"])}</small></button>'''
    strategy = esc(data.get("strategy", "").replace("_", " "))
    verification = esc(data.get("script", "")) if reviewed else ""
    body = f"""<article id="job{index}" {"" if index == 0 else "hidden"}>
    <div class="crumb">{esc(Path(source["path"]).name)} &nbsp; / &nbsp; {esc(source["branch"])} &nbsp; / &nbsp; {esc(source["head"][:10])}</div>
    <h1>{esc(title)} {badge(state)}</h1>
    <div class="stats">{stats}</div>
    <div class="columns"><section><h2>Execution trace <small>UTC</small></h2>
    <ol>{timeline(events)}</ol></section>
    <div><section><h2>Cumulative patch</h2><div class="file">{esc(file_names or "No files")}</div>{changes(root)}</section>
    <section class="review"><h2>Review</h2>
    <dl><dt>Last session</dt><dd>{strategy or "—"}</dd><dt>Test script</dt><dd>{verification or "—"}</dd></dl>
    <p>{note}</p></section></div></div></article>"""
    return nav, body


def render(output):
    panels = [panel(d, i) for i, d in enumerate(jobs())]
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d · %H:%M UTC")
    style = Path(__file__).with_name("dashboard.css").read_text(encoding="utf-8")
    logo = '<svg width="28" height="28" viewBox="0 0 28 28" fill="none" aria-hidden="true"><rect width="28" height="28" rx="7" fill="#57ddba"/><path d="M8 8v12m0-7 5 5 8-9" stroke="#102a32" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/></svg>'
    nav = "".join(n for n, _ in panels)
    body = (
        "".join(b for _, b in panels)
        or "<p>No saved tasks. Try <code>checkpoint-harness submit --demo</code>.</p>"
    )
    page = f"""<!doctype html><html lang="en"><meta charset="utf-8">
    <meta name="viewport" content="width=device-width,initial-scale=1">
    <meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'">
    <title>CheckpointHarness · Review</title><style>{style}</style>
    <header>{logo}CheckpointHarness <span>Local snapshot &nbsp; / &nbsp; {now}</span></header>
    <main><aside><h2>Tasks <small>{len(panels)}</small></h2>
    <input type="search" placeholder="Filter tasks" aria-label="Filter tasks">{nav}</aside><div class="content">{body}</div></main>"""
    page += """<script>
    const tabs = [...document.querySelectorAll('button')];
    tabs.forEach(t=>t.onclick=()=>{
      tabs.forEach(b=>b.setAttribute('aria-pressed',b===t));
      document.querySelectorAll('article').forEach(a=>a.hidden=a.id!=='job'+t.dataset.tab);
    });
    document.querySelector('input').oninput=e=>{
      tabs.forEach(t=>t.hidden=!t.textContent.toLowerCase().includes(e.target.value.toLowerCase()));
    };
    </script></html>"""
    with output.open("x", encoding="utf-8") as stream:
        stream.write(page)
