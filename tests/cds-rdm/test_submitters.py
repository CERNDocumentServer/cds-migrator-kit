# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for creating the accounts of every owner of a record (submitters run)."""

from invenio_accounts.models import User

from cds_migrator_kit.rdm.users.api import CDSMigrationUserAPI
from cds_migrator_kit.rdm.users.transform import users_migrator_marc21
from cds_migrator_kit.users.load import CDSSubmitterLoad
from cds_migrator_kit.users.transform import SubmitterTransform


def legacy_record(owners_marc, owners):
    """A legacy record dump with the given 859__ fields and dumped owners."""
    return {
        "recid": 1000001,
        "creation_date": "2021-10-04 12:00:00",
        "collections": None,
        "record": [
            {
                "json": None,
                "marcxml": f"""<record>
  <controlfield tag="001">1000001</controlfield>
  {owners_marc}
</record>""",
                "modification_datetime": "2021-10-04T12:00:00+00:00",
            }
        ],
        "files": [],
        "restrictions": {
            "collections": {},
            "files": [],
            "record": {
                "owners": {"859__f": owners, "270__m": ["contact@cern.ch"]},
                "viewers": {"506__m": [], "5061_d": []},
            },
            "edit": {},
        },
    }


def test_creates_every_owner(test_app, db):
    """Both 859__f owners get an account, but not the 270__m contact."""
    owners_marc = """<datafield tag="859" ind1=" " ind2=" ">
    <subfield code="f">first.owner@cern.ch</subfield>
  </datafield>
  <datafield tag="859" ind1=" " ind2=" ">
    <subfield code="f">second.owner@cern.ch</subfield>
  </datafield>"""
    entry = SubmitterTransform(dojson_model=users_migrator_marc21)._transform(
        legacy_record(owners_marc, ["first.owner@cern.ch", "second.owner@cern.ch"])
    )
    CDSSubmitterLoad(
        missing_users_dir="tests/cds-rdm/data/users",
        user_api_cls=CDSMigrationUserAPI,
    )._load(entry)

    emails = {user.email for user in User.query.all()}
    assert {"first.owner@cern.ch", "second.owner@cern.ch"} <= emails
    assert "contact@cern.ch" not in emails
