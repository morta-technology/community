# -*- coding: utf-8 -*-
"""The pick-a-hub and pick-a-table dialogs shared by the Morta buttons.

IronPython 2.7 compatible; also valid Python 3 syntax.
"""
import os

from pyrevit import forms
from pyrevit.framework import Color, SolidColorBrush, Windows

NEW_TABLE_LABEL = "+  Create a new table"
MORTA_BLUE = Color.FromRgb(29, 85, 184)
WHITE = Color.FromRgb(255, 255, 255)
BUTTON_HEIGHT = 32  # the same in every Morta window
BUTTON_MIN_WIDTH = 150
ICON_PATH = os.path.join(os.path.dirname(__file__), "morta_mark.png")  # title-bar icon


def is_dark_theme():
    """True when Revit is using its dark theme (always False before Revit 2024, which has no themes)."""
    try:
        from Autodesk.Revit.UI import UITheme, UIThemeManager
    except ImportError:
        return False
    return UIThemeManager.CurrentTheme == UITheme.Dark


def highlight(button):
    """Styles a button as the window's main action: solid Morta blue, white bold text."""
    button.Background = SolidColorBrush(MORTA_BLUE)
    button.BorderBrush = SolidColorBrush(MORTA_BLUE)
    button.Foreground = SolidColorBrush(WHITE)
    button.FontWeight = Windows.FontWeights.SemiBold
    button.Height = BUTTON_HEIGHT
    button.MinWidth = BUTTON_MIN_WIDTH


class PickList(forms.SelectFromList):
    """pyRevit's pick list with its main button highlighted, so the next step stands out from Check/Uncheck."""

    def _setup(self, **kwargs):
        forms.SelectFromList._setup(self, **kwargs)
        self.set_icon(ICON_PATH)
        highlight(self.select_b)
        # pyRevit stretches this button across the window; sit it bottom right like the other Morta windows
        self.select_b.HorizontalAlignment = Windows.HorizontalAlignment.Right
        self.select_b.Padding = Windows.Thickness(16, 0, 16, 0)


def _short(public_id):
    return public_id[:8]


def pick_hub(client, last_hub_id, title):
    """Asks for a hub. Returns the hub dict, or None when the user cancels."""
    labels = {}
    for hub in client.get_hubs():
        label = "{}   ({})".format(hub["name"], _short(hub["publicId"]))
        if hub["publicId"] == last_hub_id:
            label = "* " + label
        labels[label] = hub
    if not labels:
        forms.alert("Your Morta token cannot see any hubs.", exitscript=True)
    chosen = PickList.show(
        sorted(labels.keys()), title=title + "  (* = last used)", multiselect=False, button_name="Choose hub"
    )
    return labels[chosen] if chosen else None


def pick_table(tables, title, allow_new, button_name):
    """Asks for one of the hub's tables.

    Returns the table dict, the string NEW_TABLE_LABEL when the user chose to create one (only offered when
    allow_new is True), or None when the user cancels.
    """
    labels = {}
    for table in tables:
        labels["{}   ({})".format(table["name"], _short(table["publicId"]))] = table
    options = sorted(labels.keys(), key=lambda label: label.lower())
    if allow_new:
        options.insert(0, NEW_TABLE_LABEL)
    if not options:
        forms.alert("This hub has no tables yet. Use Import Schedule to Morta first.", exitscript=True)
    chosen = PickList.show(options, title=title, multiselect=False, button_name=button_name)
    if not chosen:
        return None
    return NEW_TABLE_LABEL if chosen == NEW_TABLE_LABEL else labels[chosen]
