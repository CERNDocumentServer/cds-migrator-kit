# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-Migrator-Kit is free software; you can redistribute it and/or modify
# it under the terms of the MIT License; see LICENSE file for more details.

"""Tests of the model queries built from the collection configuration."""

import pytest
from cds_dojson.matcher import Query
from dojson.contrib.marc21.utils import create_record

from cds_migrator_kit.rdm.collection_conf import conf_query, legacy_to_model_query


@pytest.mark.parametrize(
    "legacy,model",
    [
        ("980__a:CLICLIB", "980__.a:/(?i)CLICLIB/"),
        ("088:ABC", "088__:/(?i)ABC/"),
        ("690C:BOOK -980:DELETED", "690C_:/(?i)BOOK/ -980__:/(?i)DELETED/"),
        ("980__:X 088__:Y", "980__:/(?i)X/ 088__:/(?i)Y/"),
        (
            "980__.a:POSTER AND 693__.e:ANTARES",
            "980__.a:/(?i)POSTER/ AND 693__.e:/(?i)ANTARES/",
        ),
        (
            "(980__a:A OR 710__5:B) -980__c:X",
            "(980__.a:/(?i)A/ OR 710__.5:/(?i)B/) -980__.c:/(?i)X/",
        ),
        # a quoted value is an exact match, an unquoted one a substring, both ignoring the case
        (
            '245__a:"a 088:b" OR 037__:CERN',
            "245__.a:/(?i)^a\\ 088:b$/ OR 037__:/(?i)CERN/",
        ),
        # wildcards become regular expressions, anchored unless they start/end with *
        ('037:"CLICdp-Conf-*"', "037__:/(?i)^CLICdp\\-Conf\\-.*/"),
        ("-595:*ARCHIVE*", "-595__:/(?i).*ARCHIVE.*/"),
        ("9031_:EPPHAPP", "9031_:/(?i)EPPHAPP/"),
    ],
)
def test_legacy_to_model_query(legacy, model):
    """The fields are written the way the models need them."""
    assert legacy_to_model_query(legacy) == model


def test_translated_query_matches_like_the_search():
    """A translated query matches a record where the legacy notation does not."""
    record = {"980__": [{"a": "CLICLIB"}], "088__": [{"a": "ABC-1"}]}
    assert not Query("980__a:CLICLIB").match(record)
    assert Query(legacy_to_model_query("980__a:CLICLIB")).match(record)
    assert not Query("088:ABC-1").match(record)
    assert Query(legacy_to_model_query("088:ABC-1")).match(record)


def test_values_match_whatever_the_case():
    """The legacy search ignores the case, so a model query does too."""
    record = {"980__": [{"a": "LCD-NOTES"}]}
    assert not Query("980__.a:LCD-Notes").match(record)
    assert Query(legacy_to_model_query("980__a:LCD-Notes")).match(record)
    assert Query(legacy_to_model_query('980__a:"lcd-notes"')).match(record)


def test_search_keyword_warns():
    """A search keyword never matches in a model, so it is reported."""
    with pytest.warns(UserWarning, match="collection"):
        legacy_to_model_query('collection:"CLIC-DP-Notes" OR 980__:X')


def test_conf_query(tmp_path):
    """The queries of a conf are joined, with the exclusions of the model."""
    (tmp_path / "demo.yaml").write_text(
        "name: demo\n"
        "queries:\n"
        "  - q: '980__a:A -980:X'\n"
        "    dump_file_prefix: demo_a\n"
        "  - q: '088:B'\n"
        "    dump_file_prefix: demo_b\n"
    )
    query = conf_query("demo", "-980__c:MIGRATED", confs_dir=str(tmp_path))
    assert query == (
        "((980__.a:/(?i)A/ -980__:/(?i)X/) OR (088__:/(?i)B/)) "
        "-980__:/(?i)DELETED/ -980__:/(?i)HIDDEN/ -980__.a:/(?i)DUMMY/ "
        "-980__.c:/(?i)MIGRATED/"
    )

    record = {"980__": [{"a": "A"}]}
    assert Query(query).match(record)
    record["980__"].append({"c": "MIGRATED"})
    assert (
        Query(conf_query("demo", "-980__.c:MIGRATED", str(tmp_path))).match(record)
        is False
    )


def test_conf_query_without_queries(tmp_path):
    """A conf without queries cannot make a model query."""
    (tmp_path / "demo.yaml").write_text("name: demo\nqueries: []\n")
    with pytest.raises(ValueError):
        conf_query("demo", confs_dir=str(tmp_path))


def test_wildcard_matches_like_the_legacy_search():
    """`"CLICdp-Conf-*"` must match `CLICdp-Conf-2016-009`, but not the exact text."""
    record = create_record(
        '<record><datafield tag="037" ind1=" " ind2=" ">'
        '<subfield code="a">CLICdp-Conf-2016-009</subfield></datafield></record>'
    )
    assert Query(legacy_to_model_query('037:"CLICdp-Conf-*"')).match(record)
    assert Query(legacy_to_model_query("037:*Conf-2016*")).match(record)
    assert Query(legacy_to_model_query('037:"CLICDP-CONF-*"')).match(record)
    assert not Query(legacy_to_model_query('037:"CLICdp-Pub-*"')).match(record)
    assert not Query(legacy_to_model_query('037:"Conf-*"')).match(record)


def test_conf_query_of_several_collections(tmp_path):
    """A model shared by several collections matches the queries of all of them."""
    (tmp_path / "a.yaml").write_text("name: a\nqueries:\n  - q: '980:A'\n")
    (tmp_path / "b.yaml").write_text("name: b\nqueries:\n  - q: '710__5:B'\n")
    query = conf_query(["a", "b"], confs_dir=str(tmp_path))
    assert "(980__:/(?i)A/) OR (710__.5:/(?i)B/)" in query
