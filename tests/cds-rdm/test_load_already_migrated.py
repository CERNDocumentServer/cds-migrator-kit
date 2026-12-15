# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for the load-side handling of already-migrated records.

The transform yields an ``already_migrated`` marker; the load layer decides
whether the existing record can be added to the target communities.
External DB/service calls are mocked.
"""

from unittest.mock import MagicMock

import pytest
from sqlalchemy.orm.exc import NoResultFound

from cds_migrator_kit.errors import ManualImportRequired
from cds_migrator_kit.rdm.records.load.load import CDSMigrationEntryLoad

LOAD = "cds_migrator_kit.rdm.records.load.load"


@pytest.fixture
def app_context(base_app):
    """Push an app context, without DB/search, just to resolve service proxies.

    ``current_rdm_records_service`` et al. are Flask-app-bound LocalProxy
    objects: patching them requires an active app context with the relevant
    extensions registered, but not a live DB or search connection -- so the
    lightweight ``base_app`` (from pytest-invenio) is enough.
    """
    with base_app.app_context():
        yield base_app


@pytest.fixture
def load(app_context):
    """Load instance with a mocked logger."""
    return CDSMigrationEntryLoad(migration_logger=MagicMock())


def _entry(communities=("community-a",)):
    return {
        "already_migrated": True,
        "recid": 123,
        "communities_ids": list(communities),
    }


def _patch(
    mocker,
    parent_pid="found",
    access=("public", "public"),
    current_communities=(),
    record_id="record-99",
):
    get_pid = mocker.patch(f"{LOAD}.get_pid_by_legacy_recid")
    if parent_pid is None:
        get_pid.side_effect = NoResultFound()
    else:
        get_pid.return_value = MagicMock(pid_value="42")
    record_item = MagicMock(
        id=record_id,
        data={
            "access": {"record": access[0], "files": access[1]},
            "parent": {"communities": {"ids": list(current_communities)}},
        },
    )
    mocker.patch(
        f"{LOAD}.current_rdm_records_service", new_callable=MagicMock
    ).read_latest.return_value = record_item
    return mocker.patch(
        f"{LOAD}.current_record_communities_service", new_callable=MagicMock
    ).bulk_add


@pytest.mark.parametrize(
    "access,expected",
    [
        (("public", "public"), False),
        (("restricted", "public"), True),
        (("public", "restricted"), True),
    ],
)
def test_existing_record_is_restricted(load, access, expected):
    record_item = MagicMock(data={"access": {"record": access[0], "files": access[1]}})
    assert load._existing_record_is_restricted(record_item) is expected


def test_no_matching_rdm_record(load, mocker):
    """No lrecid->recid PID found: logs info, doesn't touch communities."""
    bulk_add = _patch(mocker, parent_pid=None)

    load._load(_entry())

    bulk_add.assert_not_called()
    load.migration_logger.add_log.assert_not_called()
    messages = [
        c.args[1]["message"]
        for c in load.migration_logger.add_information.call_args_list
    ]
    assert any("Problem with PIDs" in m for m in messages)
    load.migration_logger.finalise_record.assert_called_once_with(123)


def test_public_record_added_to_communities(load, mocker):
    bulk_add = _patch(mocker)

    load._load(_entry())

    bulk_add.assert_called_once_with(mocker.ANY, "community-a", ["record-99"])
    load.migration_logger.add_log.assert_not_called()
    load.migration_logger.finalise_record.assert_called_once_with(123)


def test_restricted_record_not_added(load, mocker):
    bulk_add = _patch(mocker, access=("restricted", "public"))

    load._load(_entry())

    bulk_add.assert_not_called()
    load.migration_logger.add_log.assert_called_once()
    exc = load.migration_logger.add_log.call_args.args[0]
    assert isinstance(exc, ManualImportRequired)
    load.migration_logger.finalise_record.assert_called_once_with(123)


def test_restricted_record_already_in_community_is_noop(load, mocker):
    """Restricted record already in the target community: no warning, no add."""
    bulk_add = _patch(
        mocker, access=("restricted", "restricted"), current_communities=["community-a"]
    )

    load._load(_entry())

    bulk_add.assert_not_called()
    load.migration_logger.add_log.assert_not_called()
    load.migration_logger.finalise_record.assert_called_once_with(123)


def test_adds_only_missing_communities(load, mocker):
    bulk_add = _patch(mocker, current_communities=["community-a"])

    load._load(_entry(["community-a", "community-b"]))

    bulk_add.assert_called_once_with(mocker.ANY, "community-b", ["record-99"])


def test_dry_run_does_not_add(mocker, app_context):
    load = CDSMigrationEntryLoad(migration_logger=MagicMock(), dry_run=True)
    bulk_add = _patch(mocker)

    load._load(_entry())

    bulk_add.assert_not_called()
    load.migration_logger.finalise_record.assert_called_once_with(123)
