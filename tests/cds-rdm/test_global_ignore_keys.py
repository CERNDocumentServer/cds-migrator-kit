# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-Migrator-Kit is free software; you can redistribute it and/or modify
# it under the terms of the MIT License; see LICENSE file for more details.

"""Tests of the keys ignored by every model."""

from cds_dojson.marc21.utils import create_record

from cds_migrator_kit.transform.overdo import GLOBAL_IGNORE_KEYS, CdsOverdo

MARCXML = """<record>
  <datafield tag="595" ind1=" " ind2="D">
    <subfield code="a">x</subfield>
    <subfield code="d">y</subfield>
    <subfield code="s">z</subfield>
  </datafield>
  <datafield tag="595" ind1=" " ind2=" ">
    <subfield code="a">kept</subfield>
  </datafield>
</record>"""


def test_global_ignore_keys_are_not_reported_as_missing():
    """595_Da/595_Dd/595_Ds are never reported, other keys still are."""
    model = CdsOverdo(bases=())
    record = create_record(MARCXML)
    assert {"595_Da", "595_Dd", "595_Ds"} == set(GLOBAL_IGNORE_KEYS)
    assert model.missing(record) == {"595__a"}
