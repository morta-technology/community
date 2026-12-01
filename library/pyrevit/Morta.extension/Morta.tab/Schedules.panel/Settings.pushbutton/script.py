# -*- coding: utf-8 -*-
"""One window for the Morta API token and server addresses used by the Morta schedule buttons."""
from pyrevit import forms

# 2026-11-27: taken from pyrevit.framework, which loads the Windows UI libraries first; importing
# System.Windows.Media directly fails with "No module named Windows".
from pyrevit.framework import Color, SolidColorBrush

import pickers
from morta_client import MortaClient, MortaError, get_settings, save_settings

__title__ = "Settings"
__doc__ = "Set your Morta API token and server (for example https://api.ca.morta.io for Canada)."

GOOD_COLOUR = Color.FromRgb(46, 169, 107)
BAD_COLOUR = Color.FromRgb(224, 86, 75)


class SettingsWindow(forms.WPFWindow):
    """The settings form. "Test and save" only saves when Morta accepts the token."""

    resolve_theme = True  # follow Revit's light or dark theme

    def __init__(self):
        forms.WPFWindow.__init__(self, "SettingsWindow.xaml")
        self.set_icon(pickers.ICON_PATH)
        pickers.highlight(self.save_button)
        settings = get_settings()
        self.token_box.Password = settings["api_token"]
        self.api_url_box.Text = settings["api_url"]
        self.app_url_box.Text = settings["app_url"]

    def show_status(self, text, colour):
        self.status_text.Text = text
        self.status_text.Foreground = SolidColorBrush(colour)
        self.show_element(self.status_text)

    def save_clicked(self, sender, args):
        api_url = self.api_url_box.Text.strip()
        app_url = self.app_url_box.Text.strip()
        api_token = self.token_box.Password.strip()
        if not api_url or not app_url or not api_token:
            self.show_status("Fill in all three fields.", BAD_COLOUR)
            return
        try:
            hubs = MortaClient(api_url, api_token).get_hubs()
        except MortaError as error:
            self.show_status("Could not connect, settings not saved. {}".format(error), BAD_COLOUR)
            return
        save_settings(api_url=api_url, app_url=app_url, api_token=api_token)
        self.show_status("Connected and saved. This token can see {} hubs.".format(len(hubs)), GOOD_COLOUR)
        self.close_button.Content = "Close"

    def close_clicked(self, sender, args):
        self.Close()


SettingsWindow().show_dialog()
