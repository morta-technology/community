# -*- coding: utf-8 -*-
"""The Morta buttons' own windows, used instead of the plain Windows Yes/No popups.

review_changes: a list of the values about to be written to the model, each with a tick box.
confirm: a question with a named action button.

Both follow Revit's light or dark theme. IronPython 2.7 compatible; also valid Python 3 syntax.
"""
import os

from pyrevit import forms
from pyrevit.framework import Controls, Windows

import pickers

XAML_FOLDER = os.path.dirname(__file__)
BLANK_TEXT = "(blank)"


class ChangeRow(object):
    """One line of the review list. `checked` is bound to the row's tick box."""

    def __init__(self, change):
        self.change = change
        self.checked = True
        self.element = str(change["element_id"])
        self.field = change["column"]
        self.old_text = change["old"] if change["old"] != "" else BLANK_TEXT
        self.new_text = change["new"] if change["new"] != "" else BLANK_TEXT


class ReviewWindow(forms.WPFWindow):
    """Lists the changes; `selected` holds the ticked ones after Update model, or None when cancelled."""

    resolve_theme = True

    def __init__(self, subtitle, changes, problems):
        forms.WPFWindow.__init__(self, os.path.join(XAML_FOLDER, "ReviewWindow.xaml"))
        self.set_icon(pickers.ICON_PATH)
        self.selected = None
        self.rows = [ChangeRow(change) for change in changes]
        self.heading_text.Text = "Review {} values before they are written".format(len(self.rows))
        self.subtitle_text.Text = subtitle
        self.changes_list.ItemsSource = self.rows
        pickers.highlight(self.confirm_button)
        if problems:
            self.skipped_expander.Header = "{} edits in Morta will not be written (click to see why)".format(
                len(problems)
            )
            self.skipped_list.ItemsSource = problems
            self.show_element(self.skipped_expander)

    def _tick_every_row(self, checked):
        for row in self.rows:
            row.checked = checked
        self.changes_list.Items.Refresh()

    def tick_all_clicked(self, sender, args):
        self._tick_every_row(True)

    def untick_all_clicked(self, sender, args):
        self._tick_every_row(False)

    def confirm_clicked(self, sender, args):
        ticked = [row.change for row in self.rows if row.checked]
        if not ticked:
            self.hint_text.Text = "Tick at least one value, or press Cancel."
            return
        self.selected = ticked
        self.Close()

    def cancel_clicked(self, sender, args):
        self.Close()


def review_changes(subtitle, changes, problems):
    """Shows the review window. Returns the changes the user ticked, or None when they cancel."""
    window = ReviewWindow(subtitle=subtitle, changes=changes, problems=problems)
    window.show_dialog()
    return window.selected


class ConfirmWindow(forms.WPFWindow):
    """A question with one action button and Cancel; `confirmed` is True only after the action button."""

    resolve_theme = True

    def __init__(self, heading, message, items, confirm_text):
        forms.WPFWindow.__init__(self, os.path.join(XAML_FOLDER, "ConfirmWindow.xaml"))
        self.set_icon(pickers.ICON_PATH)
        self.confirmed = False
        self.heading_text.Text = heading
        self.message_text.Text = message
        self.confirm_button.Content = confirm_text
        pickers.highlight(self.confirm_button)
        if items:
            self.items_list.ItemsSource = items
            self.show_element(self.items_panel)

    def confirm_clicked(self, sender, args):
        self.confirmed = True
        self.Close()

    def cancel_clicked(self, sender, args):
        self.Close()


def confirm(heading, message, items, confirm_text):
    """Asks a yes/no question in a Morta window. items is a list of lines shown under the message (may be empty)."""
    window = ConfirmWindow(heading=heading, message=message, items=items, confirm_text=confirm_text)
    window.show_dialog()
    return window.confirmed


class DestinationsWindow(forms.WPFWindow):
    """One line per schedule with a drop-down of where it goes; `targets` is None when cancelled."""

    resolve_theme = True

    def __init__(self, hub_name, schedule_names, tables):
        forms.WPFWindow.__init__(self, os.path.join(XAML_FOLDER, "DestinationsWindow.xaml"))
        self.set_icon(pickers.ICON_PATH)
        self.targets = None
        self.subtitle_text.Text = "Hub: {}".format(hub_name)
        self.confirm_button.Content = "Import {} schedules".format(len(schedule_names))
        pickers.highlight(self.confirm_button)

        self.options = [pickers.NEW_TABLE_LABEL]
        self.option_targets = [pickers.NEW_TABLE_LABEL]
        for table in sorted(tables, key=lambda table: table["name"].lower()):
            self.options.append("{}   ({})".format(table["name"], table["publicId"][:8]))
            self.option_targets.append(table)

        self.combos = []
        for schedule_name in schedule_names:
            row = Controls.DockPanel()
            row.Margin = Windows.Thickness(0, 0, 0, 8)
            label = Controls.TextBlock()
            label.Text = schedule_name
            label.ToolTip = schedule_name
            label.Width = 250
            label.FontWeight = Windows.FontWeights.SemiBold
            label.VerticalAlignment = Windows.VerticalAlignment.Center
            label.TextTrimming = Windows.TextTrimming.CharacterEllipsis
            combo = Controls.ComboBox()
            combo.Height = 32
            for option in self.options:
                combo.Items.Add(option)
            combo.SelectedIndex = self._default_index(schedule_name)
            row.Children.Add(label)
            row.Children.Add(combo)
            self.rows_panel.Children.Add(row)
            self.combos.append(combo)

    def _default_index(self, schedule_name):
        """A table already named like the schedule is offered first; otherwise a new table."""
        wanted = schedule_name.strip().lower()
        for index in range(1, len(self.option_targets)):  # index 0 is "create a new table"
            if self.option_targets[index]["name"].strip().lower() == wanted:
                return index
        return 0

    def confirm_clicked(self, sender, args):
        self.targets = [self.option_targets[combo.SelectedIndex] for combo in self.combos]
        self.Close()

    def cancel_clicked(self, sender, args):
        self.Close()


def choose_destinations(hub_name, schedule_names, tables):
    """Asks where each schedule goes, all in one window.

    Returns one target per schedule, in order (pickers.NEW_TABLE_LABEL or a table dict), or None when cancelled.
    """
    window = DestinationsWindow(hub_name=hub_name, schedule_names=schedule_names, tables=tables)
    window.show_dialog()
    return window.targets
