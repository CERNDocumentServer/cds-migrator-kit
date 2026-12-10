# -*- coding: utf-8 -*-
#
# Copyright (C) 2025 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests suites."""

# 2788738 -> user with orcid
# 2684743 -> many fields
# 2889522 -> multiple file versions
# 2051872 -> multiple version with custom fields
# 2207587 -> multiple custom fields
# 2783103 -> file missing
# 2783104 -> file restricted
# 2046076 -> irregular experiment field value
# 1597985 -> contains ALEPH identifier
# 2041388 -> custom affiliation
# 2779426 -> clump of keywords
# 2294138 -> author with inspire id
import json
from pathlib import Path

from cds_rdm.legacy.models import CDSMigrationLegacyRecord
from flask import current_app
from helpers import config
from invenio_access.permissions import system_identity
from invenio_accounts.models import User, UserIdentity
from invenio_oauthclient.models import RemoteAccount
from invenio_pidstore.models import PersistentIdentifier, PIDStatus
from invenio_rdm_records.proxies import current_rdm_records_service
from invenio_vocabularies.contrib.names.models import NamesMetadata

from cds_migrator_kit.rdm.records.streams import RecordStreamDefinition
from cds_migrator_kit.runner.runner import Runner


def registered_cdsrn_pid(record):
    """2684743."""
    pids = PersistentIdentifier.query.filter(
        PersistentIdentifier.object_uuid == record._record.parent.pid.object_uuid,
        PersistentIdentifier.pid_type == "cdsrn",
    ).all()
    assert len(pids) == 2
    pid_values = {pid.pid_value for pid in pids}
    assert pid_values == {"CERN-PBC-Notes-2021-006", "CERN-STUDENTS-Note-2019-028"}
    assert pids[0].status == PIDStatus.REGISTERED
    assert pids[1].status == PIDStatus.REGISTERED


def suite_multi_field(record):
    """2684743."""
    dict_rec = record.to_dict()
    assert dict_rec["created"] == "2019-08-02T20:21:57+00:00"
    assert dict_rec["versions"]["index"] == 1
    assert dict_rec["status"] == "published"
    assert dict_rec["access"] == {
        "record": "public",
        "files": "public",
        "embargo": {"active": False, "reason": None},
        "status": "open",
    }
    assert (
        dict_rec["internal_notes"][0]["note"]
        == "Comments submitted after 31-08-2021 10:41"
    )
    assert dict_rec["files"]["count"] == 1
    assert dict_rec["files"]["total_bytes"] == 13264
    assert "TN_T6SamplesGammaSpecBenchmark.pdf" in dict_rec["files"]["entries"]
    assert dict_rec["custom_fields"] == {
        "cern:departments": [{"id": "HSE", "title": {"en": "HSE"}}],
        "cern:experiments": [{"id": "RP", "title": {"en": "RP"}}],
        "cern:studies": ["Physics Beyond Colliders"],
        "cern:projects": ["Beam Dump Facility"],
        "imprint:imprint": {
            "place": "Geneva",
        },
    }

    assert dict_rec["metadata"]["creators"] == [
        {
            "person_or_org": {
                "type": "personal",
                "name": "Juste, Vincent",
                "given_name": "Vincent",
                "family_name": "Juste",
                "identifiers": [{"identifier": "2675934", "scheme": "cds"}],
            }
        },
        {
            "person_or_org": {
                "name": "RP collaboration",
                "type": "organizational",
            },
        },
    ]
    # resource_type is not an article), and 269 (preprint_date) is more
    # precise than 260 (publication_date), so it wins - 260 becomes the
    # secondary dates entry, and preprint_date never leaks into the record.
    assert dict_rec["metadata"]["publication_date"] == "2018-08-02"
    assert dict_rec["metadata"]["dates"] == [
        {
            "date": "2018",
            "type": {"id": "available", "title": {"en": "Available"}},
            "description": "published",
        }
    ]
    assert "preprint_date" not in dict_rec["metadata"]
    assert (
        dict_rec["metadata"]["title"] == "FLUKA and ActiWiz benchmark on BDF materials"
    )
    assert dict_rec["metadata"]["publisher"] == "CERN"
    assert dict_rec["metadata"]["subjects"] == [
        {
            "id": "Nuclear Physics - Experiment",
            "subject": "Nuclear Physics - Experiment",
            "scheme": "CERN",
        },
        {"subject": "FLUKA benchmark"},
        {"subject": "ActiWiz benchmark"},
        {"subject": "BDF"},
    ]
    assert dict_rec["metadata"]["contributors"] == [
        {
            "affiliations": [
                {"name": "The Barcelona Institute of Science and Technology BIST ES"}
            ],
            "person_or_org": {
                "family_name": "Casolino",
                "given_name": "Mirkoantonio",
                "identifiers": [
                    {"identifier": "INSPIRE-00366594", "scheme": "inspire_author"},
                    {"identifier": "2083412", "scheme": "cds"},
                ],
                "name": "Casolino, Mirkoantonio",
                "type": "personal",
            },
            "role": {"id": "other", "title": {"en": "Other"}},
        },
        {
            "affiliations": [{"name": "CERN"}],
            "person_or_org": {
                "family_name": "Ahdida",
                "given_name": "Claudia Christina",
                "identifiers": [{"identifier": "2087282", "scheme": "cds"}],
                "name": "Ahdida, Claudia Christina",
                "type": "personal",
            },
            "role": {"id": "other", "title": {"en": "Other"}},
        },
        {
            "person_or_org": {
                "type": "personal",
                "name": "Vincke, Helmut",
                "given_name": "Helmut",
                "family_name": "Vincke",
                "identifiers": [{"identifier": "2067721", "scheme": "cds"}],
            },
            "role": {"id": "other", "title": {"en": "Other"}},
            "affiliations": [{"name": "CERN"}],
        },
        {
            "person_or_org": {
                "type": "personal",
                "name": "Casolino M.",
                "family_name": "Casolino M.",
            },
            "role": {"id": "supervisor", "title": {"en": "Supervisor"}},
        },
        {
            "person_or_org": {
                "type": "personal",
                "name": "Ahdida C.",
                "family_name": "Ahdida C.",
            },
            "role": {"id": "supervisor", "title": {"en": "Supervisor"}},
        },
    ]
    assert dict_rec["metadata"]["identifiers"] == [
        {"identifier": "2684743", "scheme": "cds"},
        {"identifier": "CERN-STUDENTS-Note-2019-028", "scheme": "cdsrn"},
        {"identifier": "CERN-PBC-Notes-2021-006", "scheme": "cdsrn"},
    ]

    assert dict_rec["metadata"]["additional_descriptions"] == [
        {
            "description": "Abbreviation: BDF stands for Beam Dump Facility",
            "type": {"id": "other", "title": {"en": "Other"}},
        }
    ]


def orcid_id(record, orcid_name_data):
    """2788738."""
    dict_rec = record.to_dict()
    assert dict_rec["metadata"]["creators"] == [
        {
            "person_or_org": {
                "type": "personal",
                "name": "Mendoza, Diego",
                "given_name": "Diego",
                "family_name": "Mendoza",
                "identifiers": [
                    {"identifier": "2773374", "scheme": "cds"},
                    {"identifier": "0009-0007-7638-4652", "scheme": "orcid"},
                ],
            }
        },
        {
            "person_or_org": {
                "name": "CERN EP Department",
                "type": "organizational",
            },
        },
    ]

    name_from_db = NamesMetadata.query.filter_by(pid=orcid_name_data["id"]).one()
    assert "identifiers" in name_from_db.json
    orcid_identifier = orcid_name_data["identifiers"][0]
    assert orcid_identifier in name_from_db.json["identifiers"]

    user = User.query.filter_by(id=name_from_db.internal_id).one()
    user_identity = UserIdentity.query.filter_by(id_user=user.id, method="cern").one()
    assert user_identity is not None

    remote_account = RemoteAccount.query.filter_by(user_id=user_identity.id_user).one()
    assert hasattr(remote_account, "extra_data")
    assert remote_account.extra_data == {
        "department": "IT",
        "migration": {
            "source": "PEOPLE COLLECTION, PERSON_ID FOUND",
            "note": "MIGRATED INACTIVE ACCOUNT",
        },
    }

    for identifier in dict_rec["metadata"]["creators"][0]["person_or_org"][
        "identifiers"
    ]:
        identifier_scheme = identifier.get("scheme")
        assert "cern" != identifier_scheme
        if identifier_scheme in current_app.config["VOCABULARIES_NAMES_SCHEMES"]:
            assert identifier in name_from_db.json["identifiers"]


def multiple_versions(record, record_state):
    """2889522."""
    dict_rec = record.to_dict()
    for record_version in record_state["versions"]:
        if record_version["version"] == 1:
            first_version = current_rdm_records_service.read(
                system_identity, record_version["new_recid"]
            )
            dict_first_version = first_version.to_dict()
            # It matches record created date instead of the file creation date
            assert dict_first_version["created"] == "2024-02-19T12:51:23+00:00"
            assert dict_first_version["metadata"]["publication_date"] == "2022-08-31"

    assert dict_rec["versions"]["index"] == 2
    # Check that the record creation date matches the files creation date
    assert dict_rec["created"] == "2024-02-19T12:47:01+00:00"
    assert dict_rec["metadata"]["publication_date"] == "2022-08-31"


def multiple_versions_with_cs(record):
    """2051872."""
    dict_rec = record.to_dict()
    assert dict_rec["versions"]["index"] == 2
    assert dict_rec["custom_fields"] == {
        "cern:experiments": [{"id": "CMS", "title": {"en": "CMS"}}],
        "cern:departments": [{"id": "PH", "title": {"en": "PH"}}],
        "imprint:imprint": {"place": "Geneva"},
    }


def multiple_custom_fields(record):
    """2207587."""
    dict_rec = record.to_dict()
    assert "custom_fields" in dict_rec
    assert dict_rec["custom_fields"] == {
        "cern:accelerators": [
            {"id": "CERN AD", "title": {"en": "CERN AD"}},
        ],
        "cern:departments": [
            {
                "id": "EP",
                "title": {
                    "en": "EP",
                },
            },
        ],
        "cern:experiments": [
            {
                "id": "ASACUSA AD-3",
                "title": {
                    "en": "ASACUSA AD-3",
                },
            },
        ],
        "imprint:imprint": {"place": "Geneva"},
    }


def file_missing(record):
    """2783103."""
    dict_rec = record.to_dict()
    assert "files" in dict_rec
    assert dict_rec["files"]["enabled"] == False
    assert dict_rec["files"]["count"] == 0
    assert "media_files" in dict_rec
    assert dict_rec["media_files"]["enabled"] == False
    assert dict_rec["media_files"]["count"] == 0


def file_restricted(record):
    """2783104."""
    dict_rec = record.to_dict()
    assert "access" in dict_rec
    assert dict_rec["access"]["record"] == "public"
    assert dict_rec["access"]["files"] == "restricted"
    assert "files" in dict_rec
    assert dict_rec["files"]["enabled"] == True
    assert dict_rec["files"]["count"] == 1


def parent_access_fields(record):
    """2783104."""
    dict_rec = record.to_dict()
    # For "status": "firerole: allow group \"it-dep\",\"hr-dep [CERN]\"\r\nallow email \"uploader@inveniosoftware.org\"",

    expectation = [
        {
            "origin": "migrated",
            "permission": "view",
            "subject": {"id": "it-dep", "type": "role"},
        },
        {
            "origin": "migrated",
            "permission": "view",
            "subject": {"id": "hr-dep", "type": "role"},
        },
        {
            "origin": "migrated",
            "permission": "view",
            "subject": {"id": "2", "type": "user"},
        },
    ]

    reality = dict_rec["parent"]["access"]["grants"]

    normalize = lambda d: json.dumps(d, sort_keys=True)

    assert sorted(expectation, key=normalize) == sorted(reality, key=normalize)


def irregular_exp_field(record):
    """2046076."""
    dict_rec = record.to_dict()
    assert "custom_fields" in dict_rec
    assert dict_rec["custom_fields"] == {
        "cern:accelerators": [
            {"id": "CERN SPS", "title": {"en": "CERN SPS"}},
        ],
        "cern:departments": [
            {
                "id": "PH",
                "title": {
                    "en": "PH",
                },
            },
        ],
        "cern:experiments": [
            {
                "id": "NA58",
                "title": {
                    "en": "NA58",
                },
            },
        ],
        "imprint:imprint": {"place": "Geneva"},
    }
    assert "subjects" in dict_rec["metadata"]
    assert dict_rec["metadata"]["subjects"] == [
        {
            "id": "Computing and Computers",
            "subject": "Computing and Computers",
            "scheme": "CERN",
        },
        {"subject": "COMPASS"},
        {"subject": "DAQ"},
        {"subject": "FPGA"},
        {"subject": "GUI"},
    ]


def custom_affiliation(record):
    """2041388."""
    dict_rec = record.to_dict()
    for creator in dict_rec["metadata"]["creators"]:
        if creator["person_or_org"]["type"] == "personal":
            assert "affiliations" in creator
            for affiliation in creator["affiliations"]:
                assert "ror" != affiliation.get("scheme", None)


def contains_aleph(record):
    """1597985."""
    dict_rec = record.to_dict()
    assert "identifiers" in dict_rec["metadata"]
    assert dict_rec["metadata"]["identifiers"] == [
        {"identifier": "1597985", "scheme": "cds"},
        {"identifier": "CERN-STUDENTS-Note-2013-181", "scheme": "cdsrn"},
        {"identifier": "000733613CER", "scheme": "aleph"},
    ]


def contains_keywords(record):
    """2779426."""
    dict_rec = record.to_dict()
    assert "subjects" in dict_rec["metadata"]
    assert dict_rec["metadata"]["subjects"] == [
        {
            "id": "Detectors and Experimental Techniques",
            "subject": "Detectors and Experimental Techniques",
            "scheme": "CERN",
        },
        {
            "subject": "Gaseous detectors, Drift tubes, CSC, MSGC, Microdot chambers, Micromegas, Micropattern, GEM, TPC, RPC, TGC, RICH, electron avalanche, Garfield++, Magboltz"
        },
    ]


def author_with_inspire(record):
    """2294138."""
    dict_rec = record.to_dict()
    assert "contributors" in dict_rec["metadata"]
    # Version 1 gets the legacy record creation date (2017-11-23 16:29:37 CET),
    # converted from CERN local time to UTC
    assert dict_rec["created"] == "2017-11-23T15:29:37+00:00"
    assert dict_rec["metadata"]["contributors"] == [
        {
            "person_or_org": {
                "type": "personal",
                "name": "Glatzer, Julian",
                "given_name": "Julian",
                "family_name": "Glatzer",
                "identifiers": [
                    {"identifier": "INSPIRE-00013837", "scheme": "inspire_author"},
                    {"identifier": "2073275", "scheme": "cds"},
                ],
            },
            "role": {
                "id": "other",
                "title": {"en": "Other"},
            },
            "affiliations": [
                {"name": "Universitat Autonoma de Barcelona ES"},
            ],
        },
    ]


def check_log_for_error(record_id, target_error):
    """Checks if the log contains the specified error for the specified record ID."""
    with open("tests/cds-rdm/tmp/logs/sspn/rdm_migration_errors.csv", "r") as file:
        lines = file.readlines()

        for line in lines:
            if record_id in line and target_error in line:
                return True

        return False


def test_full_migration_stream(
    test_app,
    minimal_restricted_record,
    uploader,
    client,
    search,
    search_clear,
    superuser_identity,
    orcid_name_data,
    community,
    cern_scientific_community,  # Fixture for the CERN Scientific community, so that it gets auto included for PUBLIC-ations.
    mocker,
    groups,
):
    # Creates a new name for the orcid_user

    stream_config = config(mocker, community, orcid_name_data)

    runner = Runner(
        stream_definitions=[RecordStreamDefinition],
        config_filepath=Path(stream_config).absolute(),
        dry_run=False,
        collection="sspn",
        keep_logs=False,
    )
    runner.run()

    assert CDSMigrationLegacyRecord.query.count() == 13

    with open("tests/cds-rdm/tmp/logs/sspn/rdm_records_state.json", "r") as state_logs:
        records = json.load(state_logs)

    # assert check_log_for_error("2783112", "ManualImportRequired")

    for record in records:

        loaded_rec = current_rdm_records_service.read(
            system_identity, record["latest_version"]
        )
        if record["legacy_recid"] == "2684743":
            suite_multi_field(loaded_rec)
            registered_cdsrn_pid(loaded_rec)
        if record["legacy_recid"] == "2788738":
            orcid_id(loaded_rec, orcid_name_data)
        if record["legacy_recid"] == "2889522":
            multiple_versions(loaded_rec, record)
        if record["legacy_recid"] == "2051872":
            multiple_versions_with_cs(loaded_rec)
        if record["legacy_recid"] == "2207587":
            multiple_custom_fields(loaded_rec)
        if record["legacy_recid"] == "2783103":
            file_missing(loaded_rec)
        if record["legacy_recid"] == "2783104":
            file_restricted(loaded_rec)
            parent_access_fields(loaded_rec)
            # Skip scientific community inclusion check since it has restricted files
            continue
        if record["legacy_recid"] == "2046076":
            irregular_exp_field(loaded_rec)
        if record["legacy_recid"] == "2041388":
            custom_affiliation(loaded_rec)
        if record["legacy_recid"] == "1597985":
            contains_aleph(loaded_rec)
        if record["legacy_recid"] == "2779426":
            contains_keywords(loaded_rec)
        if record["legacy_recid"] == "2294138":
            author_with_inspire(loaded_rec)

        # Check if the record is also included in the CERN Scientific community since it is a publication report
        scientific_community_inclusion(loaded_rec, cern_scientific_community.id)
    # Check if remote account has the correct metadata
    # Check if user profile has the correct metadata
    user_metadata()


def user_metadata():
    """Checks for user profile and remote account extra_data."""
    user = User.query.filter_by(email="submitter13@cern.ch").one()
    assert user is not None

    remote_account = RemoteAccount.query.filter_by(user_id=user.id).one()
    assert hasattr(remote_account, "extra_data")
    assert remote_account.extra_data == {
        "migration": {
            "source": "LEGACY DB, PERSON ID MISSING",
            "note": "MIGRATED INACTIVE ACCOUNT",
        }
    }

    assert user.user_profile == {"full_name": "Submitter 13"}

    user = User.query.filter_by(email="submitter16@cern.ch").one()
    assert user is not None

    remote_account = RemoteAccount.query.filter_by(user_id=user.id).one()
    assert hasattr(remote_account, "extra_data")
    assert remote_account.extra_data == {
        "migration": {
            "source": "RECORD, EMAIL NOT FOUND IN ANY SOURCE",
            "note": "MIGRATED INACTIVE ACCOUNT",
        }
    }

    # No username was generated, so the full name generated from email
    assert user.user_profile == {"full_name": "Submitter16"}

    user = User.query.filter_by(email="submitter11@cern.ch").one()
    assert user is not None

    remote_account = RemoteAccount.query.filter_by(user_id=user.id).one()
    assert hasattr(remote_account, "extra_data")
    assert remote_account.extra_data == {
        "migration": {
            "source": "PEOPLE COLLECTION, PERSON_ID NOT FOUND",
            "note": "MIGRATED INACTIVE ACCOUNT",
        }
    }

    assert user.user_profile == {"full_name": "Submitter Eleven"}

    user = User.query.filter_by(email="submitter15@cern.ch").one()
    assert user is not None

    remote_account = RemoteAccount.query.filter_by(user_id=user.id).one()
    assert hasattr(remote_account, "extra_data")
    assert remote_account.extra_data == {
        "department": "IT",
        "migration": {
            "source": "PEOPLE COLLECTION, PERSON_ID FOUND",
            "note": "MIGRATED INACTIVE ACCOUNT",
        },
    }

    # All metadata is added to the user profile
    assert user.user_profile == {
        "full_name": "Mendoza Diego",
        "person_id": "11115",
        "department": "IT",
    }


def scientific_community_inclusion(record, cern_scientific_community_uuid):
    """Checks if the record is included in the CERN Scientific community."""
    assert str(cern_scientific_community_uuid) in record._record.parent.communities.ids
    assert cern_scientific_community_uuid != record._record.parent.communities.default
