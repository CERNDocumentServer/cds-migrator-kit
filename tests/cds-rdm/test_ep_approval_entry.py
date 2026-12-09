# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for EP approval entry splitting (PublicEntry / RestrictedEntry)."""

from collections import OrderedDict
from copy import deepcopy
from unittest.mock import MagicMock

import pytest

from cds_migrator_kit.errors import UnexpectedValue
from cds_migrator_kit.rdm.migration_config import CDS_CERN_SCIENTIFIC_COMMUNITY_ID
from cds_migrator_kit.rdm.records.load.entities.split_entries import (
    EPPHAPP_FILE_TYPE,
    PublicEntry,
    RestrictedEntry,
    _cern_scientific_community_id,
)
from cds_migrator_kit.rdm.records.transform.entities.parent import RecordParent
from cds_migrator_kit.rdm.records.transform.entities.record import RecordEntry

RECID = "12345"
APPROVED_REPORT_NUMBER = "CERN-EP-2020-001"
DRAFT_REPORT_NUMBER = "CERN-EP-DRAFT-TEST-2020-001"
PUBLIC_FILE_KEY = "main.pdf"
DRAFT_FILE_KEY = "draft.pdf"


def _make_approval_request(report_number=APPROVED_REPORT_NUMBER):
    ar = MagicMock()
    ar.report_number = report_number
    ar.resource_type = {"id": "publication-article"}
    return ar


def _make_migration_logger():
    return MagicMock()


def _public_file(key=PUBLIC_FILE_KEY, checksum="aaa", version=1, id_bibdoc=100):
    return {
        "key": key,
        "checksum": checksum,
        "version": version,
        "id_bibdoc": id_bibdoc,
        "access": "",
        "type": "Main",
        "creation_date": "2020-01-15",
    }


def _epphapp_file(key=DRAFT_FILE_KEY, checksum="bbb", version=1, id_bibdoc=200):
    return {
        "key": key,
        "checksum": checksum,
        "version": version,
        "id_bibdoc": id_bibdoc,
        "access": "EP Restricted Draft",
        "type": EPPHAPP_FILE_TYPE,
        "creation_date": "2020-01-10",
    }


def _make_parent(owner="uploader", communities=None, access_grants=None):
    """Build a RecordParent-shaped test double.

    Bypasses RecordParent.build()'s DB/mapper-dependent logic (owner
    lookup, access grant resolution) - this module tests PublicEntry/
    RestrictedEntry's splitting logic, not RecordParent's own construction.
    """
    parent = RecordParent.__new__(RecordParent)
    parent.communities = communities if communities is not None else {}
    parent.access_grants = access_grants if access_grants is not None else []
    parent.body = {
        "id": f"{RECID}-parent",
        "access": {"owned_by": {"user": owner}},
        "communities": parent.communities,
    }
    return parent


def _make_record(recid, body):
    """Build a RecordEntry-shaped test double.

    Bypasses RecordEntry's constructor/build()'s mapper-dependent logic -
    this module tests PublicEntry/RestrictedEntry's splitting logic, not
    RecordEntry's own construction. The record's owner is a RecordParent
    concern (see _make_parent's `owner`), not tracked on the record itself.
    """
    record = RecordEntry.__new__(RecordEntry)
    record.recid = recid
    record.body = body
    record.access_status = "public"
    record.created = "2020-01-15T00:00:00+00:00"
    return record


def _make_entry(
    versions,
    recid=RECID,
    identifiers=None,
    has_doi=False,
    report_number=APPROVED_REPORT_NUMBER,
):
    """Build a minimal entry dict for testing."""
    if identifiers is None:
        identifiers = [
            {"identifier": recid, "scheme": "cds"},
            {"scheme": "cdsrn", "identifier": report_number},
            {"scheme": "cdsrn", "identifier": DRAFT_REPORT_NUMBER},
        ]

    record_json = {
        "metadata": {
            "creators": [
                {
                    "person_or_org": {
                        "type": "personal",
                        "family_name": "Smith",
                        "given_name": "Alice",
                    },
                    "affiliations": [{"name": "Example University"}],
                }
            ],
            "title": "Example publication title",
            "resource_type": {"id": "publication-article"},
            "description": "Example description.",
            "publication_date": "2020-01-15",
            "identifiers": identifiers,
        },
    }
    if has_doi:
        record_json["pids"] = {
            "doi": {
                "identifier": "10.1234/example-doi",
                "provider": "external",
            }
        }

    return {
        "record": _make_record(recid, record_json),
        "parent": _make_parent(communities={"ids": ["example-community"]}),
        "versions": versions,
        "ep_approval": [
            {
                "status": "waiting",
                "ep_report_number": report_number,
            },
            {
                "status": "approved",
                "ep_report_number": report_number,
            },
        ],
        "_request_data": {"placeholder": True},
    }


def _versions_with_epphapp():
    """Four legacy versions: draft file changes, public file stays the same."""
    return OrderedDict(
        [
            (
                1,
                {
                    "files": {
                        DRAFT_FILE_KEY: _epphapp_file(checksum="draft-v1", version=1),
                        PUBLIC_FILE_KEY: _public_file(checksum="main-v1"),
                    },
                    "publication_date": "2020-01-10",
                    "access": {"record": None, "files": "restricted"},
                },
            ),
            (
                2,
                {
                    "files": {
                        DRAFT_FILE_KEY: _epphapp_file(checksum="draft-v2", version=2),
                        PUBLIC_FILE_KEY: _public_file(checksum="main-v1"),
                    },
                    "publication_date": "2020-01-12",
                    "access": {"record": None, "files": "restricted"},
                },
            ),
            (
                3,
                {
                    "files": {
                        DRAFT_FILE_KEY: _epphapp_file(checksum="draft-v3", version=3),
                        PUBLIC_FILE_KEY: _public_file(checksum="main-v1"),
                    },
                    "publication_date": "2020-01-14",
                    "access": {"record": None, "files": "restricted"},
                },
            ),
            (
                4,
                {
                    "files": {
                        DRAFT_FILE_KEY: _epphapp_file(checksum="draft-v4", version=4),
                        PUBLIC_FILE_KEY: _public_file(checksum="main-v1"),
                    },
                    "publication_date": "2020-01-15",
                    "access": {"record": None, "files": "restricted"},
                },
            ),
        ]
    )


def _versions_public_only():
    """Single version with only public files."""
    return OrderedDict(
        [
            (
                1,
                {
                    "files": {
                        "document.pdf": _public_file(
                            key="document.pdf", checksum="doc-v1", id_bibdoc=300
                        ),
                    },
                    "publication_date": "2020-02-01",
                    "access": {"record": None, "files": None},
                },
            ),
        ]
    )


class TestPublicEntryVersions:
    """Test that PublicEntry filters out EPPHAPP files and deduplicates versions."""

    def test_public_excludes_epphapp_files(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        for _, vdata in result["versions"].items():
            for key, fdata in vdata["files"].items():
                assert (
                    fdata["type"] != EPPHAPP_FILE_TYPE
                ), f"EPPHAPP file {key} should not appear in public split"

    def test_public_deduplicates_identical_versions(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert len(result["versions"]) == 1

    def test_public_access_is_public(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        for _, vdata in result["versions"].items():
            assert vdata["access"]["record"] == "public"
            assert vdata["access"]["files"] == "public"

    def test_public_raises_when_no_public_files(self, app):
        versions = OrderedDict(
            [
                (
                    1,
                    {
                        "files": {
                            DRAFT_FILE_KEY: _epphapp_file(checksum="draft-only"),
                        },
                        "publication_date": "2020-01-10",
                        "access": {
                            "record": None,
                            "files": "restricted",
                        },
                    },
                ),
            ]
        )
        entry = _make_entry(versions)
        with pytest.raises(UnexpectedValue, match="No public files found"):
            PublicEntry(
                entry,
                _make_migration_logger(),
                approval_request=_make_approval_request(),
            ).build()

    def test_public_excludes_restricted_non_epphapp_files(self, app):
        """A record that isn't restricted as a whole can still ship individually
        restricted, non-EPPHAPP files (e.g. via 506__m); those must be excluded
        from the public split (and land in RestrictedEntry instead), not raise.
        """
        versions = OrderedDict(
            [
                (
                    1,
                    {
                        "files": {
                            "restricted.pdf": {
                                "key": "restricted.pdf",
                                "checksum": "restricted-v1",
                                "version": 1,
                                "id_bibdoc": 999,
                                "access": "restricted",
                                "type": "Main",
                                "creation_date": "2020-01-01",
                            },
                            PUBLIC_FILE_KEY: _public_file(),
                        },
                        "publication_date": "2020-01-01",
                        "access": {"record": None, "files": None},
                    },
                ),
            ]
        )
        entry = _make_entry(versions)
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        files = result["versions"][1]["files"]
        assert "restricted.pdf" not in files
        assert PUBLIC_FILE_KEY in files

    def test_public_multiple_distinct_versions(self, app):
        versions = OrderedDict(
            [
                (
                    1,
                    {
                        "files": {
                            "paper.pdf": _public_file(
                                key="paper.pdf", checksum="paper-v1", id_bibdoc=300
                            ),
                        },
                        "publication_date": "2020-01-01",
                        "access": {"record": None, "files": None},
                    },
                ),
                (
                    2,
                    {
                        "files": {
                            "paper.pdf": _public_file(
                                key="paper.pdf",
                                checksum="paper-v2",
                                version=2,
                                id_bibdoc=300,
                            ),
                        },
                        "publication_date": "2020-02-01",
                        "access": {"record": None, "files": None},
                    },
                ),
            ]
        )
        entry = _make_entry(versions)
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert len(result["versions"]) == 2


class TestRestrictedEntryVersions:
    """Test that RestrictedEntry keeps EPPHAPP files when present."""

    def test_restricted_keeps_only_epphapp_when_present(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        for _, vdata in result["versions"].items():
            for key, fdata in vdata["files"].items():
                assert (
                    fdata["type"] == EPPHAPP_FILE_TYPE
                ), f"Non-EPPHAPP file {key} should not appear in restricted split"

    def test_restricted_keeps_all_changing_epphapp_versions(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert len(result["versions"]) == 4

    def test_restricted_access_is_restricted(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        for _, vdata in result["versions"].items():
            assert vdata["access"]["record"] == "restricted"
            assert vdata["access"]["files"] == "restricted"

    def test_restricted_uses_public_files_when_no_epphapp(self, app):
        entry = _make_entry(_versions_public_only())
        logger = _make_migration_logger()
        result = RestrictedEntry(
            entry, logger, approval_request=_make_approval_request()
        ).build()

        assert len(result["versions"]) == 1
        assert "document.pdf" in result["versions"][1]["files"]
        logger.add_information.assert_called()

    def test_restricted_raises_when_no_files_at_all(self, app):
        versions = OrderedDict(
            [
                (
                    1,
                    {
                        "files": {},
                        "publication_date": "2020-01-01",
                        "access": {"record": None, "files": None},
                    },
                ),
            ]
        )
        entry = _make_entry(versions)
        with pytest.raises(UnexpectedValue, match="No files found"):
            RestrictedEntry(
                entry,
                _make_migration_logger(),
                approval_request=_make_approval_request(),
            ).build()


class TestPublicEntryIdentifiers:
    """Test identifier handling in the public split."""

    def test_public_removes_cern_ep_report_numbers(self, app):
        legacy_draft_rn = "CERN-PH-EP-DRAFT-LHCF-2015-001"
        identifiers = [
            {"identifier": RECID, "scheme": "cds"},
            {"scheme": "cdsrn", "identifier": APPROVED_REPORT_NUMBER},
            {"scheme": "cdsrn", "identifier": DRAFT_REPORT_NUMBER},
            {"scheme": "cdsrn", "identifier": legacy_draft_rn},
        ]
        entry = _make_entry(_versions_with_epphapp(), identifiers=identifiers)
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        identifiers = result["record"].body["metadata"]["identifiers"]
        cdsrn_values = {i["identifier"] for i in identifiers if i["scheme"] == "cdsrn"}

        assert APPROVED_REPORT_NUMBER not in cdsrn_values
        assert DRAFT_REPORT_NUMBER not in cdsrn_values
        assert legacy_draft_rn not in cdsrn_values
        assert any(
            i["scheme"] == "apprn" and i["identifier"] == APPROVED_REPORT_NUMBER
            for i in identifiers
        )

    def test_public_keeps_non_ep_cdsrn(self, app):
        identifiers = [
            {"identifier": RECID, "scheme": "cds"},
            {"scheme": "cdsrn", "identifier": APPROVED_REPORT_NUMBER},
            {"scheme": "cdsrn", "identifier": "OTHER-RN-001"},
        ]
        entry = _make_entry(_versions_with_epphapp(), identifiers=identifiers)
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        cdsrn_ids = [
            i
            for i in result["record"].body["metadata"]["identifiers"]
            if i["scheme"] == "cdsrn"
        ]
        assert len(cdsrn_ids) == 1
        assert cdsrn_ids[0]["identifier"] == "OTHER-RN-001"


class TestRestrictedEntryIdentifiers:
    """Test identifier handling in the restricted split."""

    def test_restricted_removes_matching_cern_ep_rn(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        cdsrn_values = {
            i["identifier"]
            for i in result["record"].body["metadata"]["identifiers"]
            if i["scheme"] == "cdsrn"
        }

        assert APPROVED_REPORT_NUMBER not in cdsrn_values

    def test_restricted_removes_apprn(self, app):
        identifiers = [
            {"identifier": RECID, "scheme": "cds"},
            {"scheme": "apprn", "identifier": APPROVED_REPORT_NUMBER},
            {"scheme": "cdsrn", "identifier": DRAFT_REPORT_NUMBER},
        ]
        entry = _make_entry(_versions_with_epphapp(), identifiers=identifiers)
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert not any(
            i["scheme"] == "apprn"
            for i in result["record"].body["metadata"]["identifiers"]
        )

    def test_restricted_keeps_draft_report_number(self, app):
        legacy_draft_rn = "CERN-PH-EP-DRAFT-LHCF-2015-001"
        identifiers = [
            {"identifier": RECID, "scheme": "cds"},
            {"scheme": "cdsrn", "identifier": APPROVED_REPORT_NUMBER},
            {"scheme": "cdsrn", "identifier": DRAFT_REPORT_NUMBER},
            {"scheme": "cdsrn", "identifier": legacy_draft_rn},
        ]
        entry = _make_entry(_versions_with_epphapp(), identifiers=identifiers)
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        cdsrn_values = {
            i["identifier"]
            for i in result["record"].body["metadata"]["identifiers"]
            if i["scheme"] == "cdsrn"
        }

        assert DRAFT_REPORT_NUMBER in cdsrn_values
        assert legacy_draft_rn in cdsrn_values

    def test_restricted_raises_on_mismatched_report_number(self, app):
        identifiers = [
            {"identifier": RECID, "scheme": "cds"},
            {"scheme": "cdsrn", "identifier": "CERN-EP-2020-999"},
        ]
        entry = _make_entry(_versions_with_epphapp(), identifiers=identifiers)
        with pytest.raises(UnexpectedValue, match="not the same"):
            RestrictedEntry(
                entry,
                _make_migration_logger(),
                approval_request=_make_approval_request(),
            ).build()

    def test_restricted_removes_doi_pid(self, app):
        entry = _make_entry(_versions_with_epphapp(), has_doi=True)
        result = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert "doi" not in result["record"].body.get("pids", {})


class TestPublicEntryModifications:
    """Test record/parent level modifications on the public split."""

    def test_public_removes_request_data(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert "_request_data" not in result

    def test_public_sets_owned_by_system(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert result["parent"].body["access"]["owned_by"] == {"user": "system"}

    def test_public_drops_co_owner_grants(self, app):
        """The co-owners' "manage" grants go with the owner, on the public split only."""
        entry = _make_entry(_versions_with_epphapp())
        co_owner_grant = {
            "subject": {"type": "user", "id": "2"},
            "permission": "manage",
            "origin": "migrated",
        }
        entry["parent"].body["access"] = {
            "owned_by": {"user": 1},
            "grants": [co_owner_grant],
        }

        public = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()
        restricted = RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert public["parent"].body["access"] == {"owned_by": {"user": "system"}}
        assert restricted["parent"].body["access"] == {
            "owned_by": {"user": 1},
            "grants": [co_owner_grant],
        }

    def test_public_adds_cern_scientific_community(self, app):
        entry = _make_entry(_versions_with_epphapp())
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert _cern_scientific_community_id() in result["parent"].communities["ids"]

    def test_public_does_not_duplicate_community(self, app):
        entry = _make_entry(_versions_with_epphapp())
        entry["parent"].communities["ids"] = [
            "example-community",
            _cern_scientific_community_id(),
        ]
        result = PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        community_ids = result["parent"].communities["ids"]
        assert community_ids.count(_cern_scientific_community_id()) == 1


class TestEntryImmutability:
    """Ensure build() deep-copies and does not mutate the original entry."""

    def test_public_build_does_not_mutate_original(self, app):
        entry = _make_entry(_versions_with_epphapp())
        original = deepcopy(entry)
        PublicEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert (
            entry["record"].body["metadata"]["identifiers"]
            == original["record"].body["metadata"]["identifiers"]
        )

    def test_restricted_build_does_not_mutate_original(self, app):
        entry = _make_entry(_versions_with_epphapp())
        original = deepcopy(entry)
        RestrictedEntry(
            entry, _make_migration_logger(), approval_request=_make_approval_request()
        ).build()

        assert (
            entry["record"].body["metadata"]["identifiers"]
            == original["record"].body["metadata"]["identifiers"]
        )
