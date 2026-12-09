# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for the legacy record creation date conversion."""

from datetime import datetime

import pytest

from cds_migrator_kit.rdm.records.load.entities.record import legacy_created_to_utc


@pytest.mark.parametrize(
    "legacy,expected",
    [
        # naive = CERN local time: CEST in summer, CET in winter
        ("2018-06-29T15:42:06", datetime(2018, 6, 29, 13, 42, 6)),
        ("2018-01-29T15:42:06", datetime(2018, 1, 29, 14, 42, 6)),
        # explicit offsets are respected
        ("2020-01-15T00:00:00+00:00", datetime(2020, 1, 15, 0, 0, 0)),
    ],
)
def test_legacy_created_to_utc(legacy, expected):
    assert legacy_created_to_utc(legacy) == expected
