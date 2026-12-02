# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Curator friendly messages of the errors raised at the load stage."""

import re

from invenio_records.systemfields.relations.errors import InvalidRelationValue


def relation_error_message(error):
    """Describe an unknown vocabulary value in words a curator understands."""
    match = re.fullmatch(r"Invalid value (.+)\.", str(error))
    value = match.group(1) if match else None
    if value and "::" in value:
        funder, award = value.split("::", 1)
        return (
            f"Unknown funding award '{award}' of the funder '{funder}': it is "
            "not in the CDS vocabularies. Please consider whether adding this "
            "funder/award makes sense in the CERN context, or whether it "
            "should be added as a custom (one-off) value for this record only."
        )
    if value:
        return (
            f"Unknown value '{value}': it is not in the CDS vocabularies. "
            "Please consider whether adding it to the vocabulary makes sense "
            "in the CERN context, or whether it should be added as a custom "
            "(one-off) value for this record only."
        )
    return str(error)


def load_error_message(error):
    """The message to log for any error of the load stage."""
    if isinstance(error, InvalidRelationValue):
        return relation_error_message(error)
    return str(error)
