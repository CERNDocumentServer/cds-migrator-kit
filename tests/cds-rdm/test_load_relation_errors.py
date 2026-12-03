# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Test the curator friendly messages of the vocabulary errors at load."""

from invenio_records.systemfields.relations.errors import InvalidRelationValue

from cds_migrator_kit.rdm.records.load.load import CDSMigrationEntryLoad


def message(text):
    """Message built for a relation error."""
    return CDSMigrationEntryLoad._relation_error_message(InvalidRelationValue(text))


def test_unknown_award_asks_curators_to_decide():
    """An unknown award names the funder and the grant, and offers the options."""
    result = message("Invalid value 00k4n6c32::2021240051.")
    assert "'2021240051'" in result and "'00k4n6c32'" in result
    assert "CERN context" in result and "one-off" in result


def test_unknown_value_asks_curators_to_decide():
    """Any other unknown vocabulary value gets the same question."""
    result = message("Invalid value foo.")
    assert "'foo'" in result and "one-off" in result


def test_other_messages_are_kept():
    """Messages that are not about a value are not changed."""
    assert message("Invalid field value.") == "Invalid field value."


def test_load_error_message_of_the_stage():
    """Errors of the create step get the same message, other errors are kept."""
    from cds_migrator_kit.rdm.records.load.messages import load_error_message

    assert "one-off" in load_error_message(
        InvalidRelationValue("Invalid value 00k4n6c32::185723.")
    )
    assert load_error_message(ValueError("boom")) == "boom"
