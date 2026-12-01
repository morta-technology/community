# Morta schedule link (pyRevit extension)

Send Revit schedules to Morta tables, edit the values in Morta, and bring the changes back into the model.

| Button | What it does |
| --- | --- |
| **Import Schedule to Morta** | Pick schedules and a hub, then for each schedule create a new table or refresh an existing one (one row per element, one column per schedule field). |
| **Update Schedule from Morta** | Pick a hub, a table and the schedule it came from. Every difference is listed, and the Morta values are written into the model only after you confirm (one undoable transaction). |
| **Settings** | Saves your Morta API token and server address. |

## Compatibility

| | Version |
| --- | --- |
| **Tested with** | Revit 2027 and pyRevit 7.1.0 |
| **pyRevit** | Install the latest pyRevit (tested on 7.1.0), using its default IronPython engine. If you already have pyRevit, update it if it is older than version 5. Revit 2025 and later need pyRevit 5 or later |
| **Revit** | Tested on Revit 2027. Expected to work on Revit 2022 and later with a current pyRevit, but not yet tested on those versions |
| **Windows** | Windows 10 or 11, with internet access to your Morta server |

The latest pyRevit also supports older Revit versions, so there is no need to keep an old pyRevit. With pyRevit
versions older than 7, the Morta windows stay light instead of following Revit's dark theme.

## Install

### 1. Install pyRevit (skip if you already have it)

To check: open Revit and look for a **pyRevit** tab on the ribbon. If it is there, click the pyRevit logo at the
left of that tab to see its version. Version 5 or later: go to step 2. Older than 5: install the latest version
as below.

1. Close Revit.
2. Open the [pyRevit releases page](https://github.com/pyrevitlabs/pyRevit/releases) and download the installer
   from the latest release (under **Assets**):
   - `pyRevit_<version>_signed.exe` installs for your Windows user only (no admin rights needed).
   - `pyRevit_<version>_admin_signed.exe` installs for every user on the PC (needs admin rights).
3. Run the installer and keep the default options.
4. Open Revit. If Revit asks whether to load pyRevit, choose **Always Load**.
5. A **pyRevit** tab now appears on the ribbon.

If your company manages software centrally, ask your IT team to install pyRevit for you.

### 2. Add the Morta extension

1. Download the [community repository as a ZIP](https://github.com/morta-technology/community/archive/refs/heads/main.zip).
2. Right-click the ZIP > **Properties**. If there is an **Unblock** box at the bottom, tick it and click **OK**.
3. Unzip it somewhere permanent, for example `C:\Morta\community-main`. Do not leave it in Downloads, as pyRevit
   loads it from this folder every time Revit starts.
4. In Revit: **pyRevit** tab > **Settings** > **Custom Extension Directories** > **Add folder** and choose the
   `library\pyrevit` folder inside it (for example `C:\Morta\community-main\library\pyrevit`) >
   **Save Settings and Reload**.
5. A **Morta** tab appears on the ribbon.

### 3. Connect to Morta

1. Get your Morta API token:
   1. Sign in to Morta and open [app.morta.io/settings/integrations](https://app.morta.io/settings/integrations).
   2. Click **New API Key** in the top right corner of the page, then copy the key it shows you.
   3. Keep it private: anyone with this token can see and edit everything your Morta account can.
2. In Revit, on the **Morta** tab, click **Settings**, paste the token and save.
3. Change the server address only if your hub is not on the standard Morta server.

The extension can only see the hubs and tables that your Morta account can see.

## How it works

- Nothing about Morta is stored in the model. You choose the hub and table every time, so one schedule can be sent
  to any number of tables.
- Rows are matched on the `Revit UniqueId` column. Do not edit or delete that column in Morta.
- Values are sent as the text Revit shows (`2500` or `2500 mm`, `Yes`/`No`). On the way back Revit reads that text
  in the project's units.
- The model only changes when someone presses **Update Schedule from Morta**, and Ctrl+Z in Revit undoes the whole
  update.

## Current limits

- Only fields that are a plain instance or type parameter are sent. Count, formula, percentage, combined, and
  room/space/project-information fields are left out and named in the results window.
- Read-only parameters and element-reference parameters (level, phase, ...) are never written back.
- Editing a type parameter on one row changes it for every element of that type.
- Elements deleted from the model keep their row in Morta. Rows added in Morta do not create elements.
- When updating from Morta, pick the schedule the table was imported from.
- Your API token is saved in plain text in your pyRevit settings.

## Getting a newer version

Download the ZIP again, replace the folder you unzipped in step 2 with the new one, and click **Reload** on the
pyRevit tab.
