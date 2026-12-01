# -*- coding: utf-8 -*-
"""Reads Revit schedules as one-row-per-element data and writes edited values back.

Nothing about Morta is stored in the model: the user picks the hub and table on every send and pull, so one
schedule can go to any number of tables in any number of hubs.

IronPython 2.7 compatible (pyRevit's default engine); also valid Python 3 syntax.
"""
from System import Enum

from Autodesk.Revit.DB import (
    BuiltInParameter,
    ElementId,
    FilteredElementCollector,
    ScheduleFieldType,
    StorageType,
    ViewSchedule,
)

KEY_COLUMN = "Revit UniqueId"
ELEMENT_ID_COLUMN = "Revit Element Id"
RESERVED_COLUMNS = (KEY_COLUMN, ELEMENT_ID_COLUMN)

YES_VALUES = ("yes", "true", "1")
NO_VALUES = ("no", "false", "0")


def id_value(element_id):
    """Integer value of an ElementId on every Revit version (IntegerValue was removed in Revit 2026)."""
    try:
        return element_id.Value
    except AttributeError:
        return element_id.IntegerValue


# ---------------------------------------------------------------- schedules and their fields


def list_schedules(doc):
    """User-facing schedules in the model, sorted by name (no templates, revision or keynote schedules)."""
    schedules = []
    for schedule in FilteredElementCollector(doc).OfClass(ViewSchedule):
        if schedule.IsTemplate or schedule.IsTitleblockRevisionSchedule or schedule.IsInternalKeynoteSchedule:
            continue
        schedules.append(schedule)
    return sorted(schedules, key=lambda schedule: schedule.Name)


def get_schedule_fields(schedule):
    """Returns (fields, skipped_names).

    fields: one dict per schedule field that maps to an instance or type parameter, in schedule order:
    {"column": Morta column name, "param_id": int, "on_type": bool}.
    skipped_names: fields that are not a plain parameter (count, formula, percentage, combined, room/space, ...).
    """
    definition = schedule.Definition
    fields = []
    skipped_names = []
    used_names = set(RESERVED_COLUMNS)
    for index in range(definition.GetFieldCount()):
        field = definition.GetField(index)
        heading = (field.ColumnHeading or field.GetName() or "").strip()
        if field.FieldType not in (ScheduleFieldType.Instance, ScheduleFieldType.ElementType):
            skipped_names.append(heading)
            continue
        column = heading or "Field {}".format(index + 1)
        base_column = column
        suffix = 2
        while column in used_names:
            column = "{} ({})".format(base_column, suffix)
            suffix += 1
        used_names.add(column)
        fields.append(
            {
                "column": column,
                "param_id": id_value(field.ParameterId),
                "on_type": field.FieldType == ScheduleFieldType.ElementType,
            }
        )
    return fields, skipped_names


class ParameterFinder(object):
    """Finds a schedule field's parameter on an element, caching each element's parameters by id."""

    def __init__(self, doc):
        self.doc = doc
        self._cache = {}

    def _parameters(self, element):
        key = id_value(element.Id)
        if key not in self._cache:
            self._cache[key] = dict((id_value(parameter.Id), parameter) for parameter in element.Parameters)
        return self._cache[key]

    def find(self, element, field):
        """The Parameter for this field on the element (or on its type), or None when it has none."""
        owner = element
        if field["on_type"]:
            owner = self.doc.GetElement(element.GetTypeId())
            if owner is None:
                return None
        parameter = self._parameters(owner).get(field["param_id"])
        if parameter is None and field["param_id"] < 0:
            # some built-in parameters are not listed in Element.Parameters but can still be asked for directly
            parameter = owner.get_Parameter(Enum.ToObject(BuiltInParameter, int(field["param_id"])))
        return parameter


def display_value(parameter):
    """The parameter's value as the text Revit shows ('' when empty or missing)."""
    if parameter is None or not parameter.HasValue:
        return ""
    if parameter.StorageType == StorageType.String:
        return parameter.AsString() or ""
    return parameter.AsValueString() or ""


def read_schedule_rows(doc, schedule, fields):
    """One dict per element in the schedule: the two Revit id columns plus one text value per field.

    Elements come from the schedule's own filters, so the rows match what the schedule lists, but always one row
    per element even when the schedule is grouped ("Itemize every instance" off).
    """
    finder = ParameterFinder(doc)
    rows = []
    for element in FilteredElementCollector(doc, schedule.Id).WhereElementIsNotElementType():
        row = {KEY_COLUMN: element.UniqueId, ELEMENT_ID_COLUMN: str(id_value(element.Id))}
        for field in fields:
            row[field["column"]] = display_value(finder.find(element, field))
        rows.append(row)
    return rows


# ---------------------------------------------------------------- writing values back


def find_changes(doc, fields, morta_rows):
    """Compares Morta rows with the model.

    Returns (changes, problems). Each change is a dict
    {"parameter", "element_id", "revit_id" (the ElementId), "column", "old", "new"}.
    problems is a list of human-readable strings (missing elements, read-only parameters, conflicting type edits).
    A type parameter edited on several rows of the same type is applied once; conflicting edits are reported and
    left alone.
    """
    finder = ParameterFinder(doc)
    changes = []
    problems = []
    seen_targets = {}
    for morta_row in morta_rows:
        row_data = morta_row["rowData"]
        unique_id = row_data.get(KEY_COLUMN)
        if not unique_id:
            continue
        element = doc.GetElement(unique_id)
        if element is None:
            problems.append("Element {} is no longer in the model".format(row_data.get(ELEMENT_ID_COLUMN)))
            continue
        for field in fields:
            if field["column"] not in row_data:
                continue
            new_value = row_data[field["column"]]
            new_value = "" if new_value is None else str(new_value).strip()
            parameter = finder.find(element, field)
            old_value = display_value(parameter)
            if new_value == old_value:
                continue
            label = "{} on element {}".format(field["column"], id_value(element.Id))
            if parameter is None:
                problems.append("{}: the element has no such parameter".format(label))
                continue
            target = (id_value(parameter.Element.Id), field["param_id"])
            if target in seen_targets:
                if seen_targets[target] != new_value:
                    problems.append(
                        "{}: conflicting values for one type parameter ('{}' and '{}'), first one kept".format(
                            label, seen_targets[target], new_value
                        )
                    )
                continue
            if parameter.IsReadOnly:
                problems.append("{}: read-only in Revit, change ignored".format(label))
                continue
            if parameter.StorageType == StorageType.ElementId:
                problems.append("{}: element-reference parameters (level, phase, ...) are not written".format(label))
                continue
            group_name = locked_by_group(doc, parameter)
            if group_name:
                problems.append(
                    "{}: the element is in group '{}' and this parameter cannot vary by group instance, so Revit "
                    "only allows the change in Edit Group mode".format(label, group_name)
                )
                continue
            seen_targets[target] = new_value
            changes.append(
                {
                    "parameter": parameter,
                    "element_id": id_value(element.Id),
                    "revit_id": element.Id,
                    "column": field["column"],
                    "old": old_value,
                    "new": new_value,
                }
            )
    return changes, problems


def locked_by_group(doc, parameter):
    """Name of the model group that stops this parameter being changed from outside, or '' when it is free.

    2026-11-27: writing such a value makes Revit raise "Changes to groups are allowed only in group edit mode"
    when the transaction commits, and the only ways out of that dialog are Ungroup or cancelling every change.
    Parameters set to vary by group instance are not affected.
    """
    owner = parameter.Element
    if owner.GroupId == ElementId.InvalidElementId:
        return ""
    if parameter.Definition.VariesAcrossGroups:
        return ""
    return doc.GetElement(owner.GroupId).Name


def apply_change(change):
    """Sets one parameter. Must run inside a transaction. Returns True when Revit accepted the value."""
    parameter = change["parameter"]
    new_value = change["new"]
    if parameter.StorageType == StorageType.String:
        return parameter.Set(new_value)
    if parameter.StorageType == StorageType.Integer:
        lowered = new_value.lower()
        if lowered in YES_VALUES:
            return parameter.Set(1)
        if lowered in NO_VALUES:
            return parameter.Set(0)
        try:
            return parameter.Set(int(new_value))
        except ValueError:
            return parameter.SetValueString(new_value)
    # lengths, areas, angles...: Revit parses the text in the project's units ("2500" or "2500 mm")
    return parameter.SetValueString(new_value)

