# -*- coding: utf-8 -*-
"""Pull values edited in a Morta table back into the model.

You pick the hub, then the table, then the schedule the table belongs to; nothing is remembered between runs.
Every difference between the table and the model is shown first, and the model is only written after you
confirm. All changes for one run are a single undoable Revit transaction.
"""
from pyrevit import coreutils, forms, revit, script

import dialogs
import pickers
import report
import schedule_link
from morta_client import MortaClient, MortaError, get_settings, save_settings

__title__ = "Update Schedule\nfrom Morta"
__doc__ = "Pick a hub, a table and a schedule, then write the values edited in Morta back to the model."


def pick_schedule(doc, table_name):
    """Returns the chosen ViewSchedule, or None when the user cancels. A schedule named like the table is starred."""
    by_label = {}
    for schedule in schedule_link.list_schedules(doc):
        label = ("* " if schedule.Name == table_name else "") + schedule.Name
        by_label[label] = schedule
    if not by_label:
        forms.alert("This model has no schedules.", exitscript=True)
    chosen = pickers.PickList.show(
        sorted(by_label.keys()),
        title="Schedule to update from '{}'  (* = same name)".format(table_name),
        multiselect=False,
        button_name="Compare",
    )
    return by_label[chosen] if chosen else None


def add_element_links(output, changes):
    """Gives each change an "element_html" link that selects the element in Revit when clicked."""
    for change in changes:
        link = output.linkify(change["revit_id"], title=str(change["element_id"]))
        change["element_html"] = coreutils.reverse_html(link)


def main():
    doc = revit.doc
    output = script.get_output()
    settings = get_settings()
    try:
        client = MortaClient(settings["api_url"], settings["api_token"])
        hub = pickers.pick_hub(client=client, last_hub_id=settings["last_hub_id"], title="Hub to update the schedule from")
        if not hub:
            return
        table = pickers.pick_table(
            tables=client.get_tables(hub["publicId"]),
            title="Table to update the schedule from in '{}'".format(hub["name"]),
            allow_new=False,
            button_name="Choose table",
        )
        if not table:
            return
        table = client.get_table(table["publicId"])
    except MortaError as error:
        forms.alert(str(error), exitscript=True)
    save_settings(last_hub_id=hub["publicId"])

    if schedule_link.KEY_COLUMN not in [column["name"] for column in table["columns"]]:
        forms.alert(
            "'{}' has no '{}' column, so its rows cannot be matched to elements. Pick a table that was created "
            "by Import Schedule to Morta.".format(table["name"], schedule_link.KEY_COLUMN),
            exitscript=True,
        )

    schedule = pick_schedule(doc, table["name"])
    if not schedule:
        return

    fields, _ = schedule_link.get_schedule_fields(schedule)
    try:
        morta_rows = client.get_rows(table["publicId"])
    except MortaError as error:
        forms.alert(str(error), exitscript=True)
    found, problems = schedule_link.find_changes(doc, fields, morta_rows)
    subtitle = "{}  >  {}  into schedule '{}'  -  {}".format(hub["name"], table["name"], schedule.Name, doc.Title)

    # 2026-11-27: the values are reviewed (and ticked or unticked) in one Morta window with its own
    # "Update model" button, instead of a report window plus a separate Yes/No popup.
    changes = dialogs.review_changes(subtitle=subtitle, changes=found, problems=problems) if found else []

    report.start(
        output=output, title="Update schedule from Morta", subtitle=subtitle, dark=pickers.is_dark_theme()
    )
    if changes is None:
        output.print_html(report.banner(text="Cancelled", detail="Nothing was written to the model.", tone="muted"))
        report.bring_to_front(output)
        return
    add_element_links(output, changes)
    output.print_html(
        report.stats(
            [
                (len(morta_rows), "rows in Morta", ""),
                (len(found), "values different", ""),
                (len(changes), "chosen to write", "good" if changes else ""),
                (len(problems), "skipped", "warn" if problems else ""),
            ]
        )
    )
    output.print_html(report.differences_card(schedule_name=schedule.Name, changes=changes, problems=problems))
    if not changes:
        output.print_html(report.banner(text="Nothing to update", detail="The model already matches Morta.", tone="muted"))
        report.bring_to_front(output)
        return

    failed = []
    with revit.Transaction("Pull schedule changes from Morta"):
        for change in changes:
            try:
                accepted = schedule_link.apply_change(change)
            except Exception as error:  # Revit raises many exception types for a value it will not take
                accepted = False
                change["error"] = str(error)
            if not accepted:
                failed.append(change)

    written = len(changes) - len(failed)
    if failed:
        output.print_html(
            report.banner(
                text="{} written, {} rejected by Revit".format(written, len(failed)),
                detail="Ctrl+Z in Revit undoes the whole update.",
                tone="warn",
            )
        )
        output.print_html(report.rejected_card(failed))
    else:
        output.print_html(
            report.banner(
                text="{} values written to the model".format(written),
                detail="Ctrl+Z in Revit undoes the whole update.",
                tone="good",
            )
        )
    report.bring_to_front(output)


main()
