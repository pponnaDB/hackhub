"""HackHub (HackHub): search Databricks hackathon projects, reach the builders on Slack,
find hacks to merge, and see what happened after the hackathon.

Data: Unity Catalog schema HACKHUB_SCHEMA (built by hackhub/pipeline/hackhub_pipeline).
Q&A: the HackHub Genie Agent (HACKHUB_GENIE_SPACE_ID). All SQL is parameterized.
"""
import hashlib
import html
import json
import os
import re
import pandas as pd
import streamlit as st
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import GenieFeedbackRating
from databricks.sdk.service.sql import StatementParameterListItem

SCHEMA = os.environ.get("HACKHUB_SCHEMA", "main.hackhub")
WAREHOUSE = os.environ["HACKHUB_WAREHOUSE_ID"]
SPACE = os.environ["HACKHUB_GENIE_SPACE_ID"]
DASHBOARD = os.environ.get("HACKHUB_DASHBOARD_ID", "")
HACKATHON_CHANNEL = os.environ.get("HACKHUB_SLACK_CHANNEL_URL", "https://slack.com")
BUG_REPORT_URL = os.environ.get("HACKHUB_BUG_REPORT_URL", HACKATHON_CHANNEL)
WIKI_URL = os.environ.get("HACKHUB_WIKI_URL", "")
OWNER = os.environ.get("HACKHUB_OWNER", "the HackHub team")
_h = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
WORKSPACE_URL = _h if _h.startswith("http") else f"https://{_h}"

# The top-right menu (app.yaml sets client.toolbarMode=minimal) shows only the theme switch and these HackHub links,
# instead of Streamlit's Print / Record screen.
st.set_page_config(page_title="HackHub", page_icon=":material/hub:", layout="wide", menu_items={
    "Get help": HACKATHON_CHANNEL,
    "Report a bug": BUG_REPORT_URL,
    "About": (
        "**HackHub** (HackHub): every Databricks hackathon since 2017 in one place.\n\n"
        f"* [Impact dashboard]({WORKSPACE_URL}/dashboardsv3/{DASHBOARD}/published)\n"
        f"* [Hackathon wiki]({WIKI_URL})\n"
        f"* [#hackathon on Slack]({HACKATHON_CHANNEL})\n"
        "* Add or fix your hack: the hackathon project list sheet and the team sign-up sheet (loaded every quarter)\n\n"
        "Sources: project list sheet, team sign-up sheet, Confluence wikis and winners decks. "
        "AI summaries and themes are generated, so check the wiki before relying on them. "
        f"Owner: {OWNER}.")})
# Video-site look. Search results grid: as many ~320px-wide tiles per row as the screen fits (1 on phones, 3-4 on laptops, 5+ on wide monitors).
st.markdown("""<style>
html, body, [data-testid="stAppViewContainer"] {font-family: Roboto, "Helvetica Neue", Arial, sans-serif;}
/* leave room for the top bar (menu button) so it never covers the HackHub title */
.block-container {padding-top: 3.4rem;}
[data-testid="stHeader"] {background: transparent;}
.hh-top {display: flex; align-items: center; gap: .55rem; margin-bottom: .2rem;}
.hh-logo {background: #FF3621; color: #fff; border-radius: 8px; width: 34px; height: 24px; display: flex;
          align-items: center; justify-content: center; font-size: 12px;}
.hh-brand {font-size: 1.4rem; font-weight: 700; letter-spacing: -.6px;}
.hh-tag {opacity: .65; font-size: .9rem; margin-left: .4rem;}
.stTabs [data-baseweb="tab"] {font-weight: 600;}
.st-key-hack_grid {display: grid !important; grid-template-columns: repeat(auto-fill, minmax(min(100%, 320px), 1fr));
                   gap: 1.6rem 1rem; align-items: start;}
.st-key-hack_grid > div {width: auto !important; min-width: 0; gap: .45rem !important;}
.yt-thumb {position: relative; width: 100%; aspect-ratio: 16 / 9; border-radius: 12px; overflow: hidden; background: #0f0f0f;}
.yt-thumb iframe {position: absolute; inset: 0; width: 100%; height: 100%; border: 0;}
.yt-ph {position: absolute; inset: 0; display: flex; flex-direction: column; justify-content: flex-end; padding: 14px;
        color: #fff !important; text-decoration: none !important;}
.yt-ph .ph-title {font-weight: 700; font-size: 1.05rem; line-height: 1.25; display: -webkit-box; -webkit-line-clamp: 3;
                  -webkit-box-orient: vertical; overflow: hidden; text-shadow: 0 1px 3px rgba(0,0,0,.35);}
.yt-ph .ph-note {font-size: .75rem; opacity: .85; margin-top: 6px;}
.yt-play {position: absolute; top: 42%; left: 50%; transform: translate(-50%, -50%); width: 58px; height: 40px;
          background: rgba(255, 0, 0, .92); border-radius: 12px; display: flex; align-items: center; justify-content: center;
          font-size: 18px; color: #fff;}
.yt-badge {position: absolute; right: 8px; bottom: 8px; background: rgba(0,0,0,.8); color: #fff; font-size: .72rem;
           font-weight: 600; padding: 1px 6px; border-radius: 4px;}
.yt-award {position: absolute; left: 8px; top: 8px; z-index: 2; pointer-events: none; background: #ffd54f; color: #3e2723;
           font-size: .72rem; font-weight: 700; padding: 2px 8px; border-radius: 4px; max-width: 85%;
           white-space: nowrap; overflow: hidden; text-overflow: ellipsis;}
.yt-meta {display: flex; gap: 12px; margin-top: 10px;}
.yt-avatar {flex: 0 0 36px; height: 36px; border-radius: 50%; color: #fff; font-weight: 600; font-size: .82rem;
            display: flex; align-items: center; justify-content: center;}
.yt-text {min-width: 0;}
.yt-title {font-weight: 600; font-size: 1rem; line-height: 1.35; display: -webkit-box; -webkit-line-clamp: 2;
           -webkit-box-orient: vertical; overflow: hidden;}
.yt-sub {opacity: .68; font-size: .85rem; line-height: 1.4; margin-top: 2px; overflow: hidden; text-overflow: ellipsis;
         white-space: nowrap;}
.yt-sub a {color: inherit !important; text-decoration: none;}
.yt-sub a:hover {text-decoration: underline;}
.yt-count {opacity: .65; font-size: .9rem;}
.yt-note {font-size: .82rem; line-height: 1.35; margin-top: 4px; opacity: .85; display: -webkit-box; -webkit-line-clamp: 3;
           -webkit-box-orient: vertical; overflow: hidden;}
/* every tile page (search, merge advisor, impact) uses the same fluid grid */
.st-key-merge_grid, .st-key-win_grid, .st-key-sm_grid, [class*="st-key-grid_"] {display: grid !important;
    grid-template-columns: repeat(auto-fill, minmax(min(100%, 320px), 1fr)); gap: 1.6rem 1rem; align-items: start;}
.st-key-merge_grid > div, .st-key-win_grid > div, .st-key-sm_grid > div, [class*="st-key-grid_"] > div {width: auto !important; min-width: 0; gap: .45rem !important;}
.hh-h {display: flex; align-items: center; font-weight: 700; font-size: 1.15rem; margin: .8rem 0 .2rem;}
/* info icon: tooltip on hover, and on click/tap (focus) */
.hh-info {position: relative; display: inline-flex; align-items: center; justify-content: center; width: 18px; height: 18px;
          border-radius: 50%; border: 1.5px solid currentColor; opacity: .6; font: italic 700 11px Georgia, serif;
          cursor: help; margin-left: .45rem; outline: none; flex: 0 0 auto;}
.hh-info:hover, .hh-info:focus {opacity: 1;}
.hh-tip {visibility: hidden; opacity: 0; position: absolute; top: 135%; left: -6px; z-index: 1000010; width: max-content;
         max-width: min(340px, 80vw); background: #212121; color: #fff; font: 400 .82rem/1.4 Roboto, Arial, sans-serif;
         padding: 8px 10px; border-radius: 8px; box-shadow: 0 4px 14px rgba(0,0,0,.25); transition: opacity .15s;}
.hh-info:hover .hh-tip, .hh-info:focus .hh-tip {visibility: visible; opacity: 1;}
/* Ask HackHub: launcher in the top bar, chat panel floating over the page */
.st-key-chat_launcher {position: fixed; top: .55rem; right: 3.7rem; z-index: 999991; width: auto !important;}
.st-key-chat_launcher button {border-radius: 18px; background: #FF3621; color: #fff; border: 0; padding: .2rem .95rem;}
.st-key-chat_launcher button:hover {background: #e02e1a; color: #fff;}
.st-key-chat_panel {position: fixed; top: 3.3rem; right: 1rem; width: min(440px, calc(100vw - 2rem));
                    max-height: calc(100vh - 4.3rem); overflow-y: auto; z-index: 999992; border-radius: 14px;
                    box-shadow: 0 12px 32px rgba(0,0,0,.28); padding: 12px 14px 10px;}
</style>""", unsafe_allow_html=True)
w = WorkspaceClient()
HOST = w.config.host.rstrip("/")


@st.cache_data(ttl=600, show_spinner=False)
def sql(statement: str, params: tuple = ()) -> pd.DataFrame:
    """Run a parameterized statement on the warehouse. params = ((name, value), ...)."""
    r = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE, statement=statement, wait_timeout="50s",
        parameters=[StatementParameterListItem(name=n, value=v) for n, v in params])
    if r.status.state.value != "SUCCEEDED":
        raise RuntimeError(r.status.error.message if r.status.error else r.status.state.value)
    cols = [c.name for c in r.manifest.schema.columns]
    return pd.DataFrame((r.result.data_array or []) if r.result else [], columns=cols)


def quarters() -> list:
    return sql(f"SELECT DISTINCT quarter FROM {SCHEMA}.v_hack_catalog ORDER BY quarter DESC")["quarter"].tolist()


def slack_links(project_id: str) -> str:
    b = sql(f"SELECT builder_name, slack_url, slack_user_id FROM {SCHEMA}.v_hack_builders WHERE project_id = :pid ORDER BY builder_name",
            (("pid", project_id),))
    if b.empty:
        return f"Team not listed on the wiki. Ask in [#hackathon]({HACKATHON_CHANNEL})."
    return " · ".join(f"[{r.builder_name}]({r.slack_url})" + ("" if r.slack_user_id else " (via #hackathon)") for r in b.itertuples())


def video_embed(raw):
    """Pitch video cell -> (embeddable player URL or None, URL to open, host label). The sheet holds Drive files and folders,
    Google Slides/Vids, Loom, YouTube, go/ links and wiki pages; only files from Drive, Slides, Loom and YouTube can play in the tile."""
    m = re.search(r"https?://\S+", raw or "")
    if not m:
        return None, None, None
    url = m.group(0).rstrip(").,;")
    if (d := re.search(r"(?:drive|docs)\.google\.com/(?:file/d/|open\?id=|uc\?(?:export=\w+&)?id=)([\w-]{10,})", url)):
        return f"https://drive.google.com/file/d/{d[1]}/preview", url, "Drive"
    if (d := re.search(r"docs\.google\.com/presentation/d/([\w-]{10,})", url)):
        return f"https://docs.google.com/presentation/d/{d[1]}/embed", url, "Slides"
    if (d := re.search(r"loom\.com/share/([0-9a-f]{16,})", url)):
        return f"https://www.loom.com/embed/{d[1]}", url, "Loom"
    if (d := re.search(r"(?:youtu\.be/|youtube\.com/(?:watch\?v=|embed/|shorts/))([\w-]{11})", url)):
        return f"https://www.youtube.com/embed/{d[1]}", url, "YouTube"
    host = re.sub(r"^www\.", "", re.sub(r"^https?://([^/]+).*", r"\1", url))
    label = {"drive.google.com": "Drive folder", "docs.google.com": "Google", "your-company.atlassian.net": "wiki"}.get(host, host)
    return None, url, label


AVATAR_COLORS = ["#c2185b", "#7b1fa2", "#303f9f", "#0288d1", "#00796b", "#388e3c", "#f57c00", "#5d4037", "#455a64", "#d32f2f"]
THUMB_GRADIENTS = [("#1e3c72", "#2a5298"), ("#8e2de2", "#4a00e0"), ("#ff512f", "#dd2476"), ("#11998e", "#38ef7d"),
                   ("#fc4a1a", "#f7b733"), ("#373b44", "#4286f4"), ("#614385", "#516395"), ("#e53935", "#e35d5b")]


def _pick(seq, key):
    return seq[int(hashlib.md5((key or "").encode()).hexdigest(), 16) % len(seq)]


def _safe_url(u):
    return html.escape(u, quote=True) if u and re.match(r"https?://", u) else None


def info_icon(text):
    """Small (i) icon that shows text on hover, or on click/tap."""
    t = html.escape(text)
    return f'<span class="hh-info" tabindex="0" role="button" aria-label="{t}">i<span class="hh-tip">{t}</span></span>'


SIGNAL_LABELS = {"shipped": "Shipped", "adoption": "Adoption", "reuse": "Picked up by another team", "field_demand": "Field demand",
                 "internal_usage": "Internal usage", "awareness": "Awareness", "award": "Award",
                 "continued": "Continued by the same team", "idea_reused": "Idea picked up again"}


@st.cache_data(ttl=600, show_spinner=False)
def evidence_by_hack() -> dict:
    """All impact evidence rows (hack_impact_evidence), grouped by project_id."""
    ev = sql(f"""SELECT project_id, origin, outside_hackathon, confirmed, signal_type, source, description, metric, value,
                        evidence_url, observed_at FROM {SCHEMA}.hack_impact_evidence WHERE project_id IS NOT NULL
                 ORDER BY outside_hackathon DESC, confirmed DESC, observed_at DESC NULLS LAST, signal_type""")
    return {pid: g.to_dict("records") for pid, g in ev.groupby("project_id")}


def evidence_popover(rows):
    """Evidence button for a tile: outside-hackathon evidence first (confirmed, then unverified), then hackathon signals."""
    def line(e):
        txt = f"**{SIGNAL_LABELS.get(e['signal_type'], e['signal_type'])}** ({e['source']})"
        if e["description"]:
            txt += f": {e['description']}"
        if e["metric"] and e["metric"] not in ("award", "similarity") and e["value"] is not None:
            txt += f" · {e['metric'].replace('_', ' ')}: {float(e['value']):g}"
        if e["observed_at"]:
            txt += f" · {e['observed_at']}"
        if (u := _safe_url(e["evidence_url"])):
            txt += f" · [link]({e['evidence_url']})"
        return "* " + txt
    out = [e for e in rows if e["outside_hackathon"] == "true"]
    conf, unconf = [e for e in out if e["confirmed"] == "true"], [e for e in out if e["confirmed"] != "true"]
    hack = [e for e in rows if e["outside_hackathon"] != "true"]
    with st.popover(f"Evidence ({len(rows)})" if rows else "Evidence"):
        st.markdown("**Outside the hackathon**")
        if conf:
            st.markdown("\n".join(line(e) for e in conf))
        if unconf:
            st.caption("Not verified yet")
            st.markdown("\n".join(line(e) for e in unconf))
        if not out:
            st.caption("None recorded yet. Organizers and hack owners add evidence (shipped, accounts, teams) to raw/evidence.")
        st.markdown("**In the hackathon**")
        st.markdown("\n".join(line(e) for e in hack) if hack else "No awards or later hacks yet.")


def hack_card(r, i=0, note=None, evidence=None):
    """One tile: player (or a placeholder thumbnail), avatar with the team's initials, title, team, quarter and theme.
    note: optional extra line (e.g. what happened next). evidence: impact evidence rows -> adds an Evidence button."""
    emb, open_url, label = video_embed(r.video_url)
    title = html.escape(r.title or "")
    team = (r.team or "").strip()
    first = re.split(r",", team)[0].strip() if team else ""
    initials = html.escape("".join(p[0] for p in first.split()[:2]).upper() or "#")
    award = f'<div class="yt-award">&#127942; {html.escape(r.awards)}</div>' if r.awards else ""
    if emb:
        thumb = (f'<div class="yt-thumb">{award}<iframe src="{html.escape(emb, quote=True)}" loading="lazy" '
                 f'allow="autoplay; encrypted-media; fullscreen; picture-in-picture" allowfullscreen '
                 f'referrerpolicy="strict-origin-when-cross-origin" title="{title}"></iframe></div>')
    else:
        g1, g2 = _pick(THUMB_GRADIENTS, r.theme)
        href = _safe_url(open_url)
        ph_note = f"Watch on {html.escape(label)} &#8599;" if href else "No pitch video yet"
        play = '<div class="yt-play">&#9654;</div>' if href else ""
        tag = f'a href="{href}" target="_blank" rel="noopener"' if href else "div"
        end = "a" if href else "div"
        thumb = (f'<div class="yt-thumb" style="background: linear-gradient(135deg, {g1}, {g2});">{award}{play}'
                 f'<{tag} class="yt-ph"><div class="ph-title">{title}</div><div class="ph-note">{ph_note}</div></{end}>'
                 f'<div class="yt-badge">{html.escape(r.quarter)}</div></div>')
    links = []
    if (u := _safe_url(r.wiki_url)):
        links.append(f'<a href="{u}" target="_blank" rel="noopener">Wiki</a>')
    if emb and (u := _safe_url(open_url)):
        links.append(f'<a href="{u}" target="_blank" rel="noopener">Open video</a>')
    sub2 = " &middot; ".join([html.escape(r.quarter), html.escape(r.theme or r.category or "")] + links)
    st.markdown(
        f'{thumb}<div class="yt-meta"><div class="yt-avatar" style="background:{_pick(AVATAR_COLORS, first or r.title)}">{initials}</div>'
        f'<div class="yt-text"><div class="yt-title" title="{title}">{title}</div>'
        f'<div class="yt-sub" title="{html.escape(team)}">{html.escape(team) or "Team not listed"}</div>'
        f'<div class="yt-sub">{sub2}</div>'
        + (f'<div class="yt-note" title="{html.escape(note)}">{html.escape(note)}</div>' if note else "")
        + '</div></div>', unsafe_allow_html=True)
    cols = st.columns(3 if evidence is not None else 2)
    c1, c2 = cols[0], cols[1]
    if evidence is not None:
        with cols[2]:
            evidence_popover(evidence)
    with c1.popover("Details"):
        st.markdown(f"**{r.title}**")
        st.caption(f"{r.quarter} · {r.category} · Theme: {r.theme}")
        st.write(r.summary)
        if r.follow_on:
            st.success(f"What happened next: {r.follow_on}")
        st.markdown("Builders on Slack: " + slack_links(r.project_id))
    with c2.popover("Similar" if evidence is not None else "Similar hacks"):
        sim = sql(f"""
            SELECT CASE WHEN project_a = :pid THEN title_b ELSE title_a END AS hack,
                   CASE WHEN project_a = :pid THEN quarter_b ELSE quarter_a END AS quarter,
                   round(similarity, 2) AS similarity
            FROM {SCHEMA}.hack_similar_pairs WHERE :pid IN (project_a, project_b)
            ORDER BY similarity DESC LIMIT 5""", (("pid", r.project_id),))
        if sim.empty:
            st.write("No close match (similarity >= 0.76).")
        else:
            st.markdown("\n".join(f"* {s.hack} ({s.quarter}, {s.similarity})" for s in sim.itertuples()))


TAGLINE = ("Every Databricks hackathon since 2017: watch the pitches, reach the builders, "
           "merge overlapping ideas, see what shipped.")
st.markdown(f'<div class="hh-top"><div class="hh-logo">&#9654;</div><div class="hh-brand">HackHub</div>{info_icon(TAGLINE)}</div>',
            unsafe_allow_html=True)


# ---------- Ask HackHub: chat panel over the page, opened from the button in the top bar ----------
ss = st.session_state
for k, v in {"chat": [], "conv": None, "chat_open": False, "pending": None}.items():
    ss.setdefault(k, v)
_dark = getattr(st.context, "theme", None) is not None and st.context.theme.type == "dark"
_bg, _bd = ("#1f2026", "rgba(255,255,255,.14)") if _dark else ("#ffffff", "rgba(0,0,0,.12)")
st.markdown(f"<style>.st-key-chat_panel {{background: {_bg}; border: 1px solid {_bd};}}</style>", unsafe_allow_html=True)


def _toggle_chat():
    ss.chat_open = not ss.chat_open


def _new_chat():
    ss.chat, ss.conv, ss.pending = [], None, None


def _suggest(q):
    ss.pending = q


def run_sql(statement: str, params: tuple = ()):
    """Uncached statement for writes."""
    r = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE, statement=statement, wait_timeout="30s",
        parameters=[StatementParameterListItem(name=n, value=v) for n, v in params])
    if r.status.state.value != "SUCCEEDED":
        raise RuntimeError(r.status.error.message if r.status.error else r.status.state.value)


def send_feedback(i):
    """Thumbs up/down (+ optional comment): sent to the Genie space as message feedback and logged in ask_feedback."""
    m = ss.chat[i]
    rating = {1: "POSITIVE", 0: "NEGATIVE"}.get(ss.get(f"fb_{i}"), "NONE")
    comment = (ss.get(f"fbc_{i}") or "").strip()
    m["rating"], m["fb_error"] = rating, None
    if comment:
        m["comment_sent"] = True
    try:
        w.genie.send_message_feedback(SPACE, m["conversation_id"], m["message_id"], GenieFeedbackRating(rating),
                                      comment=comment or None)
    except Exception as e:
        m["fb_error"] = f"Genie feedback not saved: {e}"
    try:
        run_sql(f"INSERT INTO {SCHEMA}.ask_feedback VALUES (current_timestamp(), :u, :c, :m, :q, :a, :r, :t)",
                (("u", st.context.headers.get("X-Forwarded-Email", "")), ("c", m["conversation_id"]), ("m", m["message_id"]),
                 ("q", m.get("question", "")), ("a", m["text"][:4000]), ("r", rating), ("t", comment)))
    except Exception as e:
        m["fb_error"] = f"Feedback log not saved: {e}"


def ask_genie(prompt):
    ss.chat.append({"role": "user", "text": prompt})
    try:
        msg = (w.genie.create_message_and_wait(SPACE, ss.conv, prompt) if ss.conv
               else w.genie.start_conversation_and_wait(SPACE, prompt))
        ss.conv = msg.conversation_id
        text, table, sugg = [], None, []
        for a in msg.attachments or []:
            if a.text and a.text.content:
                text.append(a.text.content)
            if a.query:
                if a.query.description:
                    text.append(a.query.description)
                res = w.genie.get_message_attachment_query_result(SPACE, msg.conversation_id, msg.id, a.attachment_id)
                sr = res.statement_response
                if sr and sr.result and sr.manifest:
                    table = pd.DataFrame(sr.result.data_array or [], columns=[c.name for c in sr.manifest.schema.columns])
            if a.suggested_questions and a.suggested_questions.questions:
                sugg += list(a.suggested_questions.questions)
        ss.chat.append({"role": "assistant", "question": prompt, "table": table, "suggest": sugg[:3],
                        "conversation_id": msg.conversation_id, "message_id": msg.id,
                        "text": "\n\n".join(text) or "I couldn't find that in the hackathon data. Can you tell me a bit more about what you're looking for?"})
    except Exception as e:  # surface the error instead of hiding it
        ss.chat.append({"role": "assistant", "text": f"Sorry, I couldn't answer that ({e}). Could you rephrase it?"})


with st.container(key="chat_launcher"):
    st.button("Close" if ss.chat_open else "Ask HackHub", icon=":material/close:" if ss.chat_open else ":material/forum:",
              on_click=_toggle_chat, key="chat_toggle")
if ss.chat_open:
    with st.container(key="chat_panel"):
        h1, h2 = st.columns([3, 1], vertical_alignment="center")
        h1.markdown('<div class="hh-h" style="margin:0">Ask HackHub'
                    + info_icon("Answers come from the HackHub Genie Agent over the HackHub tables. "
                                "Use the thumbs to tell us whether an answer was right.") + "</div>", unsafe_allow_html=True)
        h2.button("New chat", on_click=_new_chat, key="chat_new")
        if not ss.chat:
            with st.chat_message("assistant"):
                st.markdown("Hi! I can help you explore every Databricks hackathon since 2017. "
                            "What are you working on, or what would you like to find?")
        for i, m in enumerate(ss.chat):
            with st.chat_message(m["role"]):
                st.markdown(m["text"])
                if m.get("table") is not None and len(m["table"]):
                    st.dataframe(m["table"].head(20), hide_index=True)
                if m["role"] == "assistant" and m.get("message_id"):
                    st.feedback("thumbs", key=f"fb_{i}", on_change=send_feedback, args=(i,))
                    if ss.get(f"fb_{i}") == 0 and not m.get("comment_sent"):
                        st.text_input("What was wrong? (optional)", key=f"fbc_{i}")
                        st.button("Send", key=f"fbs_{i}", on_click=send_feedback, args=(i,))
                    elif m.get("rating") in ("POSITIVE", "NEGATIVE"):
                        st.caption("Thanks, your feedback was recorded.")
                    if m.get("fb_error"):
                        st.caption(m["fb_error"])
                    if i == len(ss.chat) - 1:
                        for j, s in enumerate(m.get("suggest") or []):
                            st.button(s, key=f"sug_{i}_{j}", on_click=_suggest, args=(s,), icon=":material/subdirectory_arrow_right:")
        prompt = st.chat_input("Message HackHub", key="chat_in")
        if not prompt and ss.pending:
            prompt, ss.pending = ss.pending, None
        if prompt:
            with st.spinner("Thinking..."):
                ask_genie(prompt)
            st.rerun()

ALL_Q = "All quarters"


def _exclusive_all(key, all_label):
    """Keep 'All' exclusive in a multi-select: picking All clears the others; picking another option clears All."""
    cur, prev = list(ss.get(key) or []), ss.get(f"_{key}_prev", [])
    if all_label in cur and all_label not in prev:
        cur = [all_label]
    elif all_label in cur and len(cur) > 1:
        cur = [x for x in cur if x != all_label]
    ss[key] = ss[f"_{key}_prev"] = cur


def current_quarter(options):
    """The calendar quarter today (e.g. 2026-Q4) when it has data on this screen, else the latest quarter that does."""
    today = pd.Timestamp.today()
    q = f"{today.year}-Q{(today.month - 1) // 3 + 1}"
    return q if q in options else (options[0] if options else None)


def quarter_picker(key, options, container=st):
    """Multi-select quarter dropdown used on every screen: 'All quarters' + each quarter, current quarter selected on load.
    Returns the selected quarters, or None for all quarters (All quarters picked, or nothing picked)."""
    default = [current_quarter(options) or ALL_Q]
    ss.setdefault(f"_{key}_prev", default)
    sel = container.multiselect("Quarter", [ALL_Q] + options, default=default, key=key, placeholder=ALL_Q,
                                on_change=_exclusive_all, args=(key, ALL_Q), label_visibility="collapsed")
    return None if not sel or ALL_Q in sel else sel


search_tab, merge_tab, impact_tab = st.tabs(["Search hacks", "Merge advisor", "Impact dashboard"])

with search_tab:
    c1, c2, c3, c4 = st.columns([5, 2, 1, 1], vertical_alignment="center")
    q = c1.text_input("Search", placeholder="Search hacks, teams and themes, e.g. support cases, cost, Genie Code, DABs",
                      label_visibility="collapsed")
    qs = quarter_picker("search_q", quarters(), c2) or []
    winners_only = c3.toggle("Winners")
    video_only = c4.toggle("Has video")
    top_themes = sql(f"SELECT theme FROM {SCHEMA}.v_hack_catalog WHERE theme IS NOT NULL GROUP BY theme ORDER BY count(*) DESC LIMIT 14")["theme"].tolist()
    theme = st.pills("Theme", ["All"] + top_themes, default="All", label_visibility="collapsed", key="search_theme")
    where, params = ["1 = 1"], []
    if q:
        where.append("(title ILIKE :q OR summary ILIKE :q OR theme ILIKE :q OR team ILIKE :q OR array_join(keywords, ' ') ILIKE :q)")
        params.append(("q", f"%{q.strip()}%"))
    if qs:
        where.append("array_contains(split(:qs, ','), quarter)")
        params.append(("qs", ",".join(qs)))
    if winners_only:
        where.append("is_winner")
    if video_only:
        where.append("video_url RLIKE 'https?://'")
    if theme and theme != "All":
        where.append("theme = :theme")
        params.append(("theme", theme))
    # Show 24 tiles, then 24 more per click; start over when the filters change.
    sig = (q, tuple(qs), winners_only, video_only, theme)
    if st.session_state.get("search_sig") != sig:
        st.session_state.search_sig, st.session_state.page_size = sig, 24
    n = int(st.session_state.page_size)
    cond = " AND ".join(where)
    total = int(sql(f"SELECT count(*) AS n FROM {SCHEMA}.v_hack_catalog WHERE {cond}", tuple(params))["n"][0])
    df = sql(f"""SELECT project_id, quarter, title, category, theme, summary, team, wiki_url, video_url, awards, follow_on
                 FROM {SCHEMA}.v_hack_catalog WHERE {cond}
                 ORDER BY quarter DESC, is_winner DESC, video_url RLIKE 'https?://' DESC, title LIMIT {n}""", tuple(params))
    st.markdown(f'<div class="yt-count">{total:,} hacks</div>', unsafe_allow_html=True)
    with st.container(key="hack_grid"):
        for i, r in enumerate(df.itertuples()):
            with st.container(key=f"tile_{i}"):
                hack_card(r, i)
    if total > n:
        _, mid, _ = st.columns([2, 1, 2])
        if mid.button(f"Show more ({total - n:,} left)"):
            st.session_state.page_size = n + 24
            st.rerun()

# Impact tab labels (toggle buttons), in display order, with the info-icon text.
RECOGNITION = {
    "Outside impact": "Confirmed evidence from outside the hackathon: shipped, used by customer accounts or teams, picked up by "
                      "other teams, field demand. Added by organizers and hack owners (raw/evidence).",
    "Overall winner": "Top overall prizes: 1st, 2nd or 3rd place, or overall winner when the deck gave no place.",
    "Judges choice": "Picked by the judges.",
    "Popular vote": "Most votes from employees.",
    "Special award": "Category prizes, e.g. Most Minutes Saved for Customers, Make Databricks Simple, Best use of ML, Genie.",
    "Honorable mention": "Called out by the judges without a prize .",
    "Special mention": "Non-winners whose idea was continued or picked up in a later hackathon (impact score v1).",
}


def merge_card(r, rel, lookup):
    """Merge suggestion tile, same layout as a hack tile: cover with the combined name, then theme, quarter and the hacks."""
    hacks = json.loads(r.projects) if r.projects else []
    g1, g2 = _pick(THUMB_GRADIENTS, r.combined_name)
    name = html.escape(r.combined_name or "")
    joined = html.escape(" + ".join(hacks))
    st.markdown(
        f'<div class="yt-thumb" style="background: linear-gradient(135deg, {g1}, {g2});">'
        f'<div class="yt-award" style="background:#fff;color:#111">{rel}</div>'
        f'<div class="yt-ph"><div class="ph-title">{name}</div><div class="ph-note">{joined}</div></div>'
        f'<div class="yt-badge">{len(hacks)} hacks</div></div>'
        f'<div class="yt-meta"><div class="yt-avatar" style="background:{_pick(AVATAR_COLORS, r.theme)}">'
        f'{"&#8644;" if rel == "Overlap" else "&#10010;"}</div>'
        f'<div class="yt-text"><div class="yt-title" title="{name}">{name}</div>'
        f'<div class="yt-sub">{html.escape(r.theme or "")} &middot; {html.escape(r.quarter)}</div>'
        f'<div class="yt-note" title="{joined}">{joined}</div></div></div>', unsafe_allow_html=True)
    with st.popover("Merge plan"):
        st.markdown(f"**{r.combined_name}**")
        st.write(r.rationale)
        st.markdown("\n".join(f"1. {s.strip()}" for s in (r.merge_plan or "").split(" / ") if s.strip()))
        st.markdown("**Hacks**")
        for h in hacks:
            info = lookup.get(re.sub(r"[^a-z0-9]", "", h.lower()))
            wiki = f" ([wiki]({info['wiki_url']}))" if info is not None and info["wiki_url"] else ""
            team = f" by {info['team']}" if info is not None and info["team"] else ""
            st.markdown(f"* {h}{team}{wiki}")


with merge_tab:
    mc1, mc2 = st.columns([2, 3], vertical_alignment="center")
    mqs = quarter_picker("merge_q", sql(f"SELECT DISTINCT quarter FROM {SCHEMA}.hack_merge_recommendations ORDER BY quarter DESC")
                         ["quarter"].tolist(), mc1)
    rel = mc2.segmented_control("Show", ["Overlap", "Complement"], default="Overlap", key="merge_rel",
                                label_visibility="collapsed") or "Overlap"
    mqf, mqp = ("", ()) if mqs is None else (" AND array_contains(split(:qs, ','), quarter)", (("qs", ",".join(mqs)),))
    recs = sql(f"""SELECT quarter, theme, combined_name, projects, rationale, merge_plan FROM {SCHEMA}.hack_merge_recommendations
                  WHERE relation = :r{mqf} ORDER BY quarter DESC, theme, combined_name""", (("r", rel.lower()),) + mqp)
    mt = st.pills("Theme", ["All"] + sorted(recs["theme"].dropna().unique().tolist()), default="All",
                  key=f"merge_theme_{'-'.join(mqs or ['all'])}_{rel}", label_visibility="collapsed")
    if mt and mt != "All":
        recs = recs[recs["theme"] == mt]
    st.markdown(f'<div class="hh-h" style="font-size:.95rem;font-weight:400;margin:0"><span class="yt-count">{len(recs)} suggestions</span>'
                + info_icon("AI suggestions. Overlap = the hacks solve the same problem, merge into one. Complement = the hacks "
                            "are parts of one larger product. Talk to the builders before acting on them.") + "</div>",
                unsafe_allow_html=True)
    hl = sql(f"SELECT quarter, title, wiki_url, team FROM {SCHEMA}.v_hack_catalog WHERE 1 = 1{mqf}", mqp)
    lookup = {(row["quarter"], re.sub(r"[^a-z0-9]", "", row["title"].lower())): row for row in hl.to_dict("records")}
    with st.container(key="merge_grid"):
        for i, r in enumerate(recs.itertuples()):
            with st.container(key=f"merge_{i}"):
                merge_card(r, rel, {k[1]: v for k, v in lookup.items() if k[0] == r.quarter})

with impact_tab:
    st.markdown(f"[Open the HackHub Impact dashboard]({HOST}/dashboardsv3/{DASHBOARD}/published): quarter review, winners journey, "
                "and special mention for hacks that grew without a trophy.")
    wq = sql(f"SELECT DISTINCT quarter FROM {SCHEMA}.hack_winners ORDER BY quarter DESC")["quarter"].tolist()
    # One toggle button per recognition label (multi-select); each selected label is a shelf of tiles.
    labels = list(RECOGNITION)
    ss.setdefault("_impact_labels_prev", ["All"])
    picked = st.segmented_control("Show", ["All"] + labels, selection_mode="multi", default=["All"], key="impact_labels",
                                  on_change=_exclusive_all, args=("impact_labels", "All"), label_visibility="collapsed") or []
    show = labels if "All" in picked else [l for l in labels if l in picked]
    iqs = quarter_picker("impact_q", wq)
    qf, qp = ("", ()) if iqs is None else (" AND array_contains(split(:qs, ','), c.quarter)", (("qs", ",".join(iqs)),))
    if not show:
        st.info("Pick one or more labels to show.")
    else:
        rec = sql(f"""
            WITH a AS (
              SELECT project_id, award,
                     CASE WHEN award LIKE 'Overall winner%' THEN 'Overall winner'
                          WHEN award = 'Judges choice' THEN 'Judges choice'
                          WHEN award LIKE 'Popular vote%' THEN 'Popular vote'
                          WHEN award = 'Honorable mention' THEN 'Honorable mention'
                          ELSE 'Special award' END AS label
              FROM {SCHEMA}.hack_winners
              UNION ALL
              SELECT project_id, 'Special mention', 'Special mention' FROM {SCHEMA}.v_hack_catalog
              WHERE NOT coalesce(is_winner, false) AND follow_points > 0
                AND quarter IN (SELECT DISTINCT quarter FROM {SCHEMA}.hack_winners)  -- only quarters whose winners are loaded
              UNION ALL
              SELECT project_id, 'Outside impact', 'Outside impact' FROM {SCHEMA}.v_hack_impact_evidence WHERE outside_signals > 0
            )
            SELECT a.label, a.award AS label_award, c.project_id, c.quarter, c.title, c.category, c.theme, c.summary, c.team,
                   c.wiki_url, c.video_url, c.awards, c.follow_on, c.impact_score,
                   v.outside_signals, v.unconfirmed_signals, v.distinct_accounts, v.distinct_teams, v.outside_evidence
            FROM a JOIN {SCHEMA}.v_hack_catalog c USING (project_id)
            LEFT JOIN {SCHEMA}.v_hack_impact_evidence v USING (project_id)
            WHERE array_contains(split(:labels, '[|]'), a.label){qf}
            ORDER BY c.quarter DESC, c.impact_score DESC, c.title""", (("labels", "|".join(show)),) + qp)
        ev = evidence_by_hack()
        for label in [l for l in labels if l in show]:
            part = rec[rec["label"] == label]
            slug = re.sub(r"[^a-z]", "", label.lower())
            st.markdown(f'<div class="hh-h">{html.escape(label)} ({len(part)})' + info_icon(RECOGNITION[label]) + "</div>",
                        unsafe_allow_html=True)
            if part.empty:
                st.caption("No confirmed outside-hackathon evidence recorded yet. Organizers and hack owners add it as CSV rows in "
                           "raw/evidence (template: _template.csv); it shows here after the next pipeline run."
                           if label == "Outside impact" else "None in the selected quarters.")
                continue
            with st.container(key=f"grid_{slug}"):
                for i, r in enumerate(part.itertuples()):
                    with st.container(key=f"t_{slug}_{i}"):
                        rows = ev.get(r.project_id, [])
                        if label == "Outside impact":
                            reach = " · ".join(f"{float(x):g} {n}" for x, n in ((r.distinct_accounts, "accounts"), (r.distinct_teams, "teams")) if x)
                            hack_card(r, i, evidence=rows, note=(f"{reach} · " if reach else "") + (r.outside_evidence or ""))
                        elif label == "Special mention":
                            hack_card(r, i, evidence=rows, note=f"Impact score {r.impact_score}: {r.follow_on}")
                        else:
                            award = "" if r.label_award == label else f"{r.label_award} · "
                            outside = f" · Outside impact: {r.outside_signals} confirmed" if r.outside_signals not in (None, "0") else ""
                            hack_card(r, i, evidence=rows, note=f"{award}What happened next: {r.follow_on or 'not traced yet'}{outside}")
