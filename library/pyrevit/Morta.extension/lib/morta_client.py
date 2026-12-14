# -*- coding: utf-8 -*-
"""Small Morta API client for pyRevit.

Written for pyRevit's default IronPython 2.7 engine, so it uses .NET for HTTP (no `requests`), has no f-strings
and no type hints. It also stays valid Python 3 syntax so it can be compile-checked outside Revit.
"""
import json

import clr

# 2026-12-14: Revit 2025+ runs on .NET 8, where these System.Net types are split into separate assemblies that
# IronPython does not load by default ("Cannot import name SecurityProtocolType" on Revit 2026). On .NET Framework
# (Revit 2024 and older) they all live in System.dll, so a failed reference there is harmless.
for _assembly in ("System.Net.Primitives", "System.Net.ServicePoint", "System.Net.WebClient", "System.Net.Requests"):
    try:
        clr.AddReference(_assembly)
    except Exception:
        pass

from System.Net import SecurityProtocolType, ServicePointManager, WebClient, WebException
from System.Text import Encoding

from pyrevit import script

CONFIG_SECTION = "MortaScheduleLink"
DEFAULT_API_URL = "https://api.morta.io"
DEFAULT_APP_URL = "https://app.morta.io"
ROW_PAGE_SIZE = 1000
INSERT_BATCH_SIZE = 500
UPSERT_BATCH_SIZE = 200  # the upsert endpoint accepts 200 rows per call


class MortaError(Exception):
    """A Morta API call failed; the message carries the status and the response body."""


def get_settings():
    """Returns the saved settings as a dict: api_url, app_url, api_token ('' when not set), last_hub_id."""
    config = script.get_config(CONFIG_SECTION)
    return {
        "api_url": config.get_option("api_url", DEFAULT_API_URL),
        "app_url": config.get_option("app_url", DEFAULT_APP_URL),
        "api_token": config.get_option("api_token", ""),
        "last_hub_id": config.get_option("last_hub_id", ""),
    }


def save_settings(**values):
    """Saves the given settings (any of api_url, app_url, api_token, last_hub_id) to the pyRevit user config."""
    config = script.get_config(CONFIG_SECTION)
    for key, value in values.items():
        config.set_option(key, value)
    script.save_config()


class MortaClient(object):
    """Calls the Morta API with one user's API token."""

    def __init__(self, api_url, api_token):
        if not api_token:
            raise MortaError("No Morta API token saved. Run the Settings button first.")
        self.api_url = api_url.rstrip("/")
        self.api_token = api_token
        ServicePointManager.SecurityProtocol = ServicePointManager.SecurityProtocol | SecurityProtocolType.Tls12

    def _call(self, method, endpoint, body=None):
        client = WebClient()
        client.Encoding = Encoding.UTF8
        client.Headers.Add("Authorization", "Bearer " + self.api_token)
        client.Headers.Add("Accept", "application/json")
        url = self.api_url + endpoint
        try:
            if method == "GET":
                text = client.DownloadString(url)
            else:
                client.Headers.Add("Content-Type", "application/json")
                # 2026-11-26: ensure_ascii=False because IronPython 2.7's ASCII escaping fails on any accented
                # character (e.g. "é" in a Revit value); the WebClient then sends the text as UTF-8.
                text = client.UploadString(url, method, json.dumps(body, ensure_ascii=False))
        except WebException as error:
            detail = str(error.Message)
            if error.Response is not None:
                from System.IO import StreamReader

                detail = StreamReader(error.Response.GetResponseStream()).ReadToEnd()
            raise MortaError("{} {} failed: {}".format(method, endpoint, detail))
        finally:
            client.Dispose()
        return json.loads(text)

    def get_hubs(self):
        """Hubs the token's user belongs to."""
        return self._call("GET", "/v1/user/projects")["data"]

    def get_tables(self, hub_id):
        """Tables in the hub (each has publicId and name)."""
        return self._call("GET", "/v1/project/{}/tables".format(hub_id))["data"]

    def get_table(self, table_id):
        return self._call("GET", "/v1/table/{}".format(table_id))["data"]

    def create_table(self, hub_id, name, column_names):
        """Creates a table of text columns and returns the created table."""
        columns = [{"name": column_name, "kind": "text"} for column_name in column_names]
        return self._call("POST", "/v1/table", {"projectId": hub_id, "name": name, "columns": columns})["data"]

    def create_text_column(self, table_id, column_name):
        return self._call("POST", "/v1/table/{}/column".format(table_id), {"name": column_name, "kind": "text"})

    def get_rows(self, table_id):
        """Every row of the table, as the API returns them (each has publicId and rowData)."""
        rows = []
        token = None
        while True:
            endpoint = "/v1/table/{}/row?size={}".format(table_id, ROW_PAGE_SIZE)
            if token:
                endpoint += "&nextPageToken=" + token
            response = self._call("GET", endpoint)
            rows.extend(response["data"])
            token = response["metadata"]["nextPageToken"]
            if not token:
                return rows

    def insert_rows(self, table_id, row_dicts):
        for start in range(0, len(row_dicts), INSERT_BATCH_SIZE):
            batch = [{"rowData": row} for row in row_dicts[start : start + INSERT_BATCH_SIZE]]
            self._call("POST", "/v1/table/{}/row".format(table_id), {"rows": batch})

    def upsert_rows(self, table_id, key_column_name, row_dicts):
        """Updates rows whose key column matches and inserts the rest."""
        for start in range(0, len(row_dicts), UPSERT_BATCH_SIZE):
            batch = [{"rowData": row} for row in row_dicts[start : start + UPSERT_BATCH_SIZE]]
            self._call(
                "POST",
                "/v1/table/{}/row/upsert".format(table_id),
                {"upsertColumnName": key_column_name, "rows": batch},
            )

    def table_url(self, app_url, hub_id, table):
        """Link to the table in the Morta app, on its default view."""
        url = "{}/hub/{}/table/{}".format(app_url.rstrip("/"), hub_id, table["publicId"])
        view_id = table.get("defaultViewId")
        if view_id:
            url += "/view/{}".format(view_id)
        return url
