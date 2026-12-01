# -*- coding: utf-8 -*-
"""Send schedules to Morta tables.

You pick the schedules, then the hub, then for each schedule either a new table or an existing one to refresh.
Nothing is remembered between runs, so the same schedule can be sent to any number of tables in any number of
hubs. Refreshing matches rows on the Revit UniqueId and overwrites the values held in Morta.
"""
from pyrevit import forms, revit, script

import dialogs
import pickers
import report
import schedule_link
from morta_client import MortaClient, MortaError, get_settings, save_settings

__title__ = "Import Schedule\nto Morta"
__doc__ = "Pick schedules, a hub, and a new or existing table for each one."


def pick_schedules(doc):
    """Returns the chosen ViewSchedules (empty list when the user cancels)."""
    by_name = dict((schedule.Name, schedule) for schedule in schedule_link.list_schedules(doc))
    if not by_name:
        forms.alert("This model has no schedules.", exitscript=True)
    chosen = pickers.PickList.show(
        sorted(by_name.keys()), title="Schedules to import into Morta", multiselect=True, button_name="Next: choose hub"
    )
    return [by_name[name] for name in chosen or []]


def send_schedule(doc, client, schedule, hub_id, target):
    """Creates the schedule's table, or refreshes the chosen one.

    target is pickers.NEW_TABLE_LABEL or an existing table dict. Returns (table, is_new, row_count, skipped_names).
    """
    fields, skipped_names = schedule_link.get_schedule_fields(schedule)
    rows = schedule_link.read_schedule_rows(doc, schedule, fields)
    column_names = list(schedule_link.RESERVED_COLUMNS) + [field["column"] for field in fields]
    if target == pickers.NEW_TABLE_LABEL:
        table = client.create_table(hub_id, schedule.Name, column_names)
        client.insert_rows(table["publicId"], rows)
        return table, True, len(rows), skipped_names
    table = client.get_table(target["publicId"])
    existing_names = set(column["name"] for column in table["columns"])
    if schedule_link.KEY_COLUMN not in existing_names:
        raise MortaError(
            "'{}' has no '{}' column, so it was not created by Import Schedule to Morta. Nothing was sent to it.".format(
                table["name"], schedule_link.KEY_COLUMN
            )
        )
    for column_name in column_names:
        if column_name not in existing_names:
            client.create_text_column(table["publicId"], column_name)
    client.upsert_rows(table["publicId"], schedule_link.KEY_COLUMN, rows)
    return table, False, len(rows), skipped_names


def main():
    doc = revit.doc
    output = script.get_output()
    settings = get_settings()

    schedules = pick_schedules(doc)
    if not schedules:
        return

    try:
        client = MortaClient(settings["api_url"], settings["api_token"])
        hub = pickers.pick_hub(client=client, last_hub_id=settings["last_hub_id"], title="Hub to import into")
        if not hub:
            return
        hub_tables = client.get_tables(hub["publicId"])
    except MortaError as error:
        forms.alert(str(error), exitscript=True)
    save_settings(last_hub_id=hub["publicId"])

    # 2026-11-27: one window with a line per schedule, instead of one near-identical window per schedule.
    targets = dialogs.choose_destinations(
        hub_name=hub["name"], schedule_names=[schedule.Name for schedule in schedules], tables=hub_tables
    )
    if targets is None:
        return

    refreshed = [target["name"] for target in targets if target != pickers.NEW_TABLE_LABEL]
    if refreshed and not dialogs.confirm(
        heading="Refresh {} existing tables?".format(len(refreshed)),
        message="These tables are overwritten with the values now in the model. Values edited in Morta that "
        "have not been brought into Revit yet are lost.",
        items=refreshed,
        confirm_text="Refresh tables",
    ):
        return

    report.start(
        output=output,
        title="Import schedules into Morta",
        subtitle="{}  -  {}".format(hub["name"], doc.Title),
        dark=pickers.is_dark_theme(),
    )
    sent_rows = 0
    failures = 0
    cards = []
    for schedule, target in zip(schedules, targets):
        try:
            table, is_new, row_count, skipped_names = send_schedule(doc, client, schedule, hub["publicId"], target)
        except MortaError as error:
            failures += 1
            cards.append(report.failure_card(title=schedule.Name, error_text=str(error)))
            continue
        sent_rows += row_count
        cards.append(
            report.sent_card(
                schedule_name="{}  >  {}".format(schedule.Name, table["name"]),
                row_count=row_count,
                is_new_table=is_new,
                table_url=client.table_url(settings["app_url"], hub["publicId"], table),
                skipped_names=skipped_names,
            )
        )
    output.print_html(
        report.stats(
            [
                (len(schedules) - failures, "schedules imported", "good" if failures < len(schedules) else ""),
                (sent_rows, "rows imported", ""),
                (failures, "failed", "bad" if failures else ""),
            ]
        )
    )
    for card in cards:
        output.print_html(card)
    report.bring_to_front(output)


main()
