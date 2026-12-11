# -*- coding: utf-8 -*-
#
# Copyright (C) 2022 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""CDS-RDM overdo model."""

from copy import deepcopy

from cds_dojson.overdo import Overdo
from dojson._compat import iteritems
from dojson.errors import IgnoreKey, MissingRule
from dojson.utils import GroupableOrderedDict

# Default tag order. Listed tags run first, in this order.
# Unlisted tags run after them, in tag order.
# A model replaces this by setting its own ``field_rule_priority``.
FIELD_RULE_PRIORITY = [
    "980",
]


def _count_901_values(items):
    """Count non-empty 901__u values across every 901 field."""
    total = 0
    for key, value in items:
        if not str(key).startswith("901__") or not isinstance(value, dict):
            continue
        subfields = value.get("u") or ""
        if not isinstance(subfields, (list, tuple, set)):
            subfields = (subfields,)
        total += sum(1 for subfield in subfields if str(subfield).strip())
    return total


def _field_sort_key(item, priority_tags):
    """Order fields by ``priority_tags``, then by tag.

    Repeated values of one tag keep their original order because the sort
    is stable. A field key is the tag plus indicators, for example ``980__``.
    """
    key = str(item[0])
    for priority, tag in enumerate(priority_tags):
        if key.startswith(tag):
            return (priority, key)
    return (len(priority_tags), key)


class CdsOverdo(Overdo):
    """Overwrite API of Overdo dojson class."""

    rectype = None
    _default_fields = None
    field_rule_priority = FIELD_RULE_PRIORITY

    def over(self, name, *source_tags, override_tag=False, **kwargs):
        """Register creator rule.

        :param override_tag: if ``True``, remove any existing rule matching
            one of ``source_tags`` before registering, regardless of its
            output field ``name``. Use this instead of cds-dojson's
            ``override=True`` when the new rule reuses an output field name
            (e.g. "contributors") that other, unrelated rules for different
            tags also write to - ``override=True`` there matches by output
            name too, and would silently drop those unrelated rules as well.
        """
        if override_tag:
            self.rules[:] = [rule for rule in self.rules if rule[0] not in source_tags]
        return super().over(name, *source_tags, **kwargs)

    def do(
        self,
        blob,
        ignore_missing=True,
        exception_handlers=None,
    ):
        """Translate blob values and instantiate new model instance.

        Raises ``MissingRule`` when no rule matched and ``ignore_missing``
        is ``False``.

        :param blob: ``dict``-like object on which the matching rules are
                     going to be applied.
        :param ignore_missing: Set to ``False`` if you prefer to raise
                               an exception ``MissingRule`` for the first
                               key that it is not matching any rule.
        :param exception_handlers: Give custom exception handlers to take care
                                   of non-standard codes that are installation
                                   specific.
        """
        handlers = {IgnoreKey: None}
        handlers.update(exception_handlers or {})

        def clean_missing(exc, output, key, value, rectype=None):
            order = output.get("__order__")
            if order:
                order.remove(key)

        if ignore_missing:
            handlers.setdefault(MissingRule, clean_missing)

        output = {}

        if self._default_fields:
            output.update(**deepcopy(self._default_fields))

        if self.index is None:
            self.build()

        if isinstance(blob, GroupableOrderedDict):
            items = blob.iteritems(repeated=True)
        else:
            items = iteritems(blob)
        priority_tags = self.field_rule_priority
        items = sorted(items, key=lambda item: _field_sort_key(item, priority_tags))
        # 901 fields are applied one at a time, so a rule cannot tell a single
        # 901 from several by looking at the current value. Count every 901__u
        # on the record before the rules run.
        output["_input_901_count"] = _count_901_values(items)
        for key, value in items:
            # Skip completely empty datafields that have no subfields
            # Some records might have these for unknown reasons (e.g. https://cds.cern.ch/record/2964767/export/xm?ln=en)
            if isinstance(value, dict) and not value.keys():
                continue
            try:
                result = self.index.query(key)
                if not result:
                    raise MissingRule(key)
                name, creator = result
                data = creator(output, key, value)
                if getattr(creator, "__extend__", False):
                    existing = output.get(name, [])
                    existing.extend(data)
                    output[name] = existing
                else:
                    output[name] = data
            except Exception as exc:
                if exc.__class__ in handlers:
                    handler = handlers[exc.__class__]
                    if handler is not None:
                        handler(exc, output, key, value)
                else:
                    raise exc
        output.pop("_input_901_count", None)
        return output
