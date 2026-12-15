# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for the "already migrated" skip/community-add logic.

Covers ``CDSToRDMRecordTransform.should_skip`` and the corresponding branch
of ``run()``, which only yields an ``already_migrated`` marker -- the
restricted/community checks live in the load layer, see
``test_load_already_migrated.py``.
"""

from unittest.mock import MagicMock

import pytest

from cds_migrator_kit.rdm.records.transform.transform import (
    CDSToRDMRecordTransform,
)


@pytest.fixture
def transform(tmp_path):
    """Transform instance, mirroring test_transform_versions.py."""
    return CDSToRDMRecordTransform(
        files_dump_dir=tmp_path,
        missing_users=tmp_path,
        communities_ids=["community-a"],
        migration_logger=MagicMock(),
    )


# -- should_skip ----------------------------------------------------------


def test_should_skip_true_when_recid_in_migrated_set(transform):
    """Recid already registered as an lrecid PID is skipped."""
    transform._migrated_recids = {"123"}

    assert transform.should_skip({"recid": 123}) is True


def test_should_skip_false_when_recid_not_in_migrated_set(transform):
    """Recid not yet registered is not skipped."""
    transform._migrated_recids = {"456"}

    assert transform.should_skip({"recid": 123}) is False


# -- run(): already-migrated branch ----------------------------------------


def test_run_yields_marker_for_already_migrated(transform):
    """Already-migrated recid yields a marker; no DB/service access."""
    transform._load_migrated_recids = MagicMock(return_value={"123"})

    results = list(transform.run([{"recid": 123}]))

    assert results == [
        {
            "already_migrated": True,
            "recid": 123,
            "communities_ids": ["community-a"],
        }
    ]
    transform.migration_logger.add_log.assert_not_called()


def test_run_transforms_normally_when_not_already_migrated(transform, mocker):
    """A record not in the migrated set goes through the normal transform path."""
    transform._load_migrated_recids = MagicMock(return_value=set())
    mocker.patch.object(
        CDSToRDMRecordTransform, "_transform", return_value={"record": "ok"}
    )

    results = list(transform.run([{"recid": 999}]))

    assert results == [{"record": "ok"}]
