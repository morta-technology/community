# -*- coding: utf-8 -*-
"""Builds the HTML shown in the pyRevit output window by the Morta buttons, and brings that window to the front.

Every function here returns an HTML string (or acts on the output window); nothing imports Revit, so the look can
be previewed in a browser outside Revit. IronPython 2.7 compatible; also valid Python 3 syntax.
"""

import os

MAX_LISTED = 200
ICON_PATH = os.path.join(os.path.dirname(__file__), "morta_mark.png")  # title-bar icon

# Colours per theme. The dark set matches pyRevit's dark windows (the hub, table and schedule pickers), so the
# results window no longer looks like a different application.
PALETTES = {
    "light": {
        "page": "#f3f4f6", "text": "#1f2733", "muted": "#6b7686", "card": "#ffffff", "soft": "#f6f8fb",
        "border": "#e3e7ee", "line": "#eef1f5", "accent": "#1d55b8", "accent_hover": "#17469a",
        "info_bg": "#e6effd", "info_fg": "#1d55b8", "good_bg": "#e2f5ea", "good_fg": "#14804a",
        "warn_bg": "#fdf0dc", "warn_fg": "#8a5a12", "bad_bg": "#fde7e5", "bad_fg": "#c0362c",
        "muted_bg": "#eef1f5", "blank": "#9aa4b2",
    },
    "dark": {
        "page": "#2e3440", "text": "#ecf0f1", "muted": "#95a5a6", "card": "#222933", "soft": "#39424f",
        "border": "#454f61", "line": "#39424f", "accent": "#1d55b8", "accent_hover": "#2a66d0",
        "info_bg": "rgba(110,168,255,0.18)", "info_fg": "#8fbaff", "good_bg": "rgba(46,169,107,0.20)",
        "good_fg": "#5fd39a", "warn_bg": "rgba(240,173,78,0.18)", "warn_fg": "#f0ad4e",
        "bad_bg": "rgba(255,107,97,0.18)", "bad_fg": "#ff6b61", "muted_bg": "#39424f", "blank": "#7f8c8d",
    },
}

STYLE_TEMPLATE = """
html, body { background: @page@ !important; color: @text@ !important; }
.morta { font-family: "Segoe UI", system-ui, sans-serif; font-size: 13px; color: @text@; line-height: 1.45;
         margin: 0 4px 14px 4px; }
.morta * { box-sizing: border-box; }
.morta .m-head { padding: 4px 0 12px 0; border-bottom: 1px solid @border@; display: flex;
                 align-items: center; justify-content: space-between; gap: 16px; }
.morta .m-logo { flex: none; width: 44px; height: 35px; }
.morta .m-title { font-size: 20px; font-weight: 600; letter-spacing: -0.01em; }
.morta .m-sub { color: @muted@; margin-top: 2px; }
.morta .m-stats { display: flex; flex-wrap: wrap; gap: 10px; }
.morta .m-stat { flex: 1 1 120px; max-width: 200px; background: @card@; border: 1px solid @border@;
                 border-radius: 10px; padding: 10px 14px; }
.morta .m-stat b { display: block; font-size: 22px; font-weight: 600; }
.morta .m-stat span { color: @muted@; font-size: 12px; }
.morta .m-stat.good b { color: @good_fg@; }
.morta .m-stat.warn b { color: @warn_fg@; }
.morta .m-stat.bad b { color: @bad_fg@; }
.morta .m-card { border: 1px solid @border@; border-radius: 10px; overflow: hidden; background: @card@; }
.morta .m-card-head { display: flex; align-items: center; justify-content: space-between; gap: 12px;
                      padding: 10px 14px; background: @soft@; border-bottom: 1px solid @border@; }
.morta .m-card-title { font-size: 14px; font-weight: 600; }
.morta .m-card-body { padding: 10px 14px; }
.morta .m-pill { display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 11.5px;
                 font-weight: 600; margin-left: 6px; white-space: nowrap; }
.morta .m-pill.info { background: @info_bg@; color: @info_fg@; }
.morta .m-pill.good { background: @good_bg@; color: @good_fg@; }
.morta .m-pill.warn { background: @warn_bg@; color: @warn_fg@; }
.morta .m-pill.bad { background: @bad_bg@; color: @bad_fg@; }
.morta .m-pill.muted { background: @muted_bg@; color: @muted@; }
.morta table { width: 100%; border-collapse: collapse; border: none; }
.morta th { text-align: left; font-size: 11.5px; font-weight: 600; color: @muted@ !important;
            background: @card@ !important; text-transform: uppercase; letter-spacing: 0.04em;
            padding: 8px 14px; border: none; border-bottom: 1px solid @border@; }
.morta td { padding: 8px 14px; border: none; border-bottom: 1px solid @line@; vertical-align: top; }
.morta tr, .morta tr:nth-child(odd) { background: transparent !important; }
.morta tr:last-child td { border-bottom: none; }
.morta .m-old { color: @bad_fg@; text-decoration: line-through; }
.morta .m-new { color: @good_fg@; font-weight: 600; }
.morta .m-blank { color: @blank@; font-style: italic; text-decoration: none; font-weight: 400; }
.morta .m-note { padding: 8px 14px; color: @muted@; font-size: 12px; border-top: 1px solid @line@; }
.morta .m-skips { margin: 0; padding: 8px 14px 10px 32px; color: @warn_fg@; background: @warn_bg@;
                  border-top: 1px solid @border@; font-size: 12px; }
.morta .m-banner { border-radius: 10px; padding: 12px 16px; font-size: 14px; font-weight: 600; }
.morta .m-banner.good { background: @good_bg@; color: @good_fg@; }
.morta .m-banner.warn { background: @warn_bg@; color: @warn_fg@; }
.morta .m-banner.bad { background: @bad_bg@; color: @bad_fg@; }
.morta .m-banner.muted { background: @muted_bg@; color: @muted@; }
.morta .m-banner small { display: block; font-weight: 400; font-size: 12.5px; margin-top: 2px; }
.morta a.m-button { display: inline-block; padding: 6px 16px; border-radius: 4px; background: @accent@;
                    color: #ffffff; text-decoration: none; font-weight: 600; font-size: 13px; }
.morta a.m-button:hover { background: @accent_hover@; }
.morta .m-error { color: @bad_fg@; white-space: pre-wrap; word-break: break-word; }
"""


def build_style(dark):
    """The report's CSS for Revit's dark (True) or light (False) theme."""
    style = STYLE_TEMPLATE
    for name, colour in PALETTES["dark" if dark else "light"].items():
        style = style.replace("@" + name + "@", colour)
    return style


# The Morta mark (three staggered bars), drawn inline so the report needs no image file.
LOGO_SVG = (
    u'<svg class="m-logo" viewBox="12 20 72 57" xmlns="http://www.w3.org/2000/svg">'
    u'<rect x="12" y="20" width="58" height="17" rx="3" fill="#3e76ec"/>'
    u'<rect x="20" y="40" width="64" height="17" rx="3" fill="#3e76ec"/>'
    u'<rect x="12" y="60" width="54" height="17" rx="3" fill="#3e76ec"/></svg>'
)


def escape(value):
    """Text made safe to place inside HTML."""
    text = u"{}".format(value)
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


def _wrap(inner_html):
    return u'<div class="morta">{}</div>'.format(inner_html)


def _value(value, css_class):
    """A cell value, with empty values shown as a greyed "blank"."""
    if value == "":
        return u'<span class="m-blank">blank</span>'
    return u'<span class="{}">{}</span>'.format(css_class, escape(value))


def pill(text, tone):
    """A small rounded label; tone is one of info, good, warn, bad, muted."""
    return u'<span class="m-pill {}">{}</span>'.format(tone, escape(text))


# ---------------------------------------------------------------- the output window


def start(output, title, subtitle, dark):
    """Styles the output window and prints the page header. Call once, before anything else is printed.

    dark: True to match Revit's dark theme, False for the light one.
    """
    output.add_style(build_style(dark))
    output.set_title(title)
    output.set_icon(ICON_PATH)
    output.print_html(
        _wrap(
            u'<div class="m-head"><div><div class="m-title">{}</div><div class="m-sub">{}</div></div>{}</div>'.format(
                escape(title), escape(subtitle), LOGO_SVG
            )
        )
    )


def bring_to_front(output):
    """Puts the output window in front of Revit.

    2026-11-27: the window opens as its own window, so any confirmation popup (owned by Revit) leaves it behind
    Revit's main window, where it looks like nothing was printed.
    """
    # from pyrevit.framework, which loads the Windows UI libraries first (a direct System.Windows import can fail)
    from pyrevit.framework import Windows

    window = output.window
    if window.WindowState == Windows.WindowState.Minimized:
        window.WindowState = Windows.WindowState.Normal
    window.Topmost = True
    window.Activate()
    window.Topmost = False


# ---------------------------------------------------------------- building blocks


def stats(items):
    """A row of number tiles. items: list of (value, label, tone) with tone '' / good / warn / bad."""
    tiles = u"".join(
        u'<div class="m-stat {}"><b>{}</b><span>{}</span></div>'.format(tone, escape(value), escape(label))
        for value, label, tone in items
    )
    return _wrap(u'<div class="m-stats">{}</div>'.format(tiles))


def banner(text, detail, tone):
    """A full-width result message; tone is one of good, warn, bad, muted."""
    detail_html = u"<small>{}</small>".format(escape(detail)) if detail else u""
    return _wrap(u'<div class="m-banner {}">{}{}</div>'.format(tone, escape(text), detail_html))


def _card(title, pills_html, body_html):
    return _wrap(
        u'<div class="m-card"><div class="m-card-head"><div class="m-card-title">{}</div><div>{}</div></div>{}'
        u"</div>".format(escape(title), pills_html, body_html)
    )


def _more_note(total):
    if total <= MAX_LISTED:
        return u""
    return u'<div class="m-note">Showing the first {} of {}.</div>'.format(MAX_LISTED, total)


# ---------------------------------------------------------------- Pull Changes


def differences_card(schedule_name, changes, problems):
    """One schedule's differences between Morta and the model.

    changes: list of dicts with "element_html" (already HTML), "column", "old", "new".
    problems: list of plain-text reasons a Morta edit is not being written.
    """
    pills_html = pill("{} to write".format(len(changes)), "info" if changes else "muted")
    if problems:
        pills_html += pill("{} skipped".format(len(problems)), "warn")
    if changes:
        rows = u"".join(
            u"<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                change["element_html"],
                escape(change["column"]),
                _value(change["old"], "m-old"),
                _value(change["new"], "m-new"),
            )
            for change in changes[:MAX_LISTED]
        )
        body = (
            u"<table><tr><th>Element</th><th>Field</th><th>In the model</th><th>In Morta</th></tr>{}</table>{}"
        ).format(rows, _more_note(len(changes)))
    else:
        body = u'<div class="m-card-body">The model already matches Morta.</div>'
    if problems:
        body += u'<ul class="m-skips">{}</ul>'.format(
            u"".join(u"<li>{}</li>".format(escape(problem)) for problem in problems[:MAX_LISTED])
        )
    return _card(schedule_name, pills_html, body)


def rejected_card(failed):
    """Values Revit refused. failed: list of dicts with "element_html", "column", "new" and optionally "error"."""
    rows = u"".join(
        u'<tr><td>{}</td><td>{}</td><td>{}</td><td class="m-error">{}</td></tr>'.format(
            change["element_html"],
            escape(change["column"]),
            _value(change["new"], "m-new"),
            escape(change["error"] if "error" in change else "Revit did not accept this value"),
        )
        for change in failed[:MAX_LISTED]
    )
    body = u"<table><tr><th>Element</th><th>Field</th><th>Value</th><th>Reason</th></tr>{}</table>{}".format(
        rows, _more_note(len(failed))
    )
    return _card("Rejected by Revit", pill(str(len(failed)), "bad"), body)


def failure_card(title, error_text):
    """A card for something that could not be read or sent at all."""
    body = u'<div class="m-card-body m-error">{}</div>'.format(escape(error_text))
    return _card(title, pill("Failed", "bad"), body)


# ---------------------------------------------------------------- Send Schedules


def sent_card(schedule_name, row_count, is_new_table, table_url, skipped_names):
    """One schedule that was sent: row count, whether its table is new, a link to it, and fields left out."""
    pills_html = pill("{} rows".format(row_count), "info")
    pills_html += pill("New table", "good") if is_new_table else pill("Table refreshed", "muted")
    body = u'<div class="m-card-body"><a class="m-button" href="{}">Open in Morta</a></div>'.format(
        escape(table_url)
    )
    if skipped_names:
        body += u'<div class="m-note">Not sent (calculated or non-parameter fields): {}</div>'.format(
            escape(", ".join(skipped_names))
        )
    return _card(schedule_name, pills_html, body)
