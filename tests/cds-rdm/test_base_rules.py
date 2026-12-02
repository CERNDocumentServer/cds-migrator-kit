# -*- coding: utf-8 -*-
#
# Copyright (C) 2025 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for base.py migration rules."""

import pytest
from dojson.errors import IgnoreKey

from cds_migrator_kit.errors import ManualImportRequired, UnexpectedValue
from cds_migrator_kit.rdm.records.transform.xml_processing.rules.base import (
    _pids,
    custom_fields_693,
    identifiers,
    imprint_info,
    normalize,
    note,
    recid,
    record_restriction,
    related_identifiers,
    urls,
)
from cds_migrator_kit.rdm.records.transform.xml_processing.rules.isolde import (
    identifiers as isolde_identifiers,
)


class TestObsolete035Schemes:
    """035__9 values that no longer mean anything are dropped."""

    @pytest.mark.parametrize(
        "scheme",
        ["CERN ISOLDE", "CMSCMS", "PRSPRS", "SLACCONF", "NSR"],
    )
    def test_obsolete_scheme_is_ignored(self, scheme):
        """The base identifiers rule drops the obsolete 035__9 scheme."""
        record = {}
        with pytest.raises(IgnoreKey):
            identifiers(record, "035__", {"a": "12345", "9": scheme})
        assert "related_identifiers" not in record
        assert "identifiers" not in record

    def test_isolde_keeps_cern_isolde_as_related_identifier(self):
        """ISOLDE stores 035__9 CERN ISOLDE; the base drop list does not apply."""
        record = {}
        with pytest.raises(IgnoreKey):
            isolde_identifiers(record, "035__", {"a": "99", "9": "CERN ISOLDE"})
        assert record["related_identifiers"] == [
            {
                "identifier": "ISOLDE:99",
                "scheme": "other",
                "relation_type": {"id": "references"},
            }
        ]

    def test_isolde_still_drops_other_obsolete_035_schemes(self):
        """ISOLDE delegates CMSCMS and the other obsolete schemes to the base rule."""
        record = {}
        with pytest.raises(IgnoreKey):
            isolde_identifiers(record, "035__", {"a": "99", "9": "CMSCMS"})
        assert "related_identifiers" not in record


class TestRecid:
    """Test recid function from base.py."""

    def test_recid_basic(self):
        """Test basic recid translation."""
        record = {}
        result = recid(record, "001", "123456")
        assert result == 123456
        assert record["recid"] == "123456"
        assert {"identifier": "123456", "scheme": "cds"} in record["identifiers"]

    def test_recid_adds_to_existing_identifiers(self):
        """Test that recid adds to existing identifiers."""
        record = {"identifiers": [{"identifier": "foo", "scheme": "bar"}]}
        result = recid(record, "001", "789")
        assert result == 789
        assert len(record["identifiers"]) == 2
        assert {"identifier": "foo", "scheme": "bar"} in record["identifiers"]
        assert {"identifier": "789", "scheme": "cds"} in record["identifiers"]

    def test_recid_no_duplicate(self):
        """Test that recid doesn't create duplicates."""
        record = {"identifiers": [{"identifier": "123", "scheme": "cds"}]}
        result = recid(record, "001", "123")
        assert result == 123
        # Should still have only one identifier
        assert len(record["identifiers"]) == 1

    def test_recid_string_conversion_to_int(self):
        """Test that recid converts string to int."""
        record = {}
        result = recid(record, "001", "999999")
        assert isinstance(result, int)
        assert result == 999999


class TestRecordRestriction:
    """Test record_restriction function from base.py."""

    @pytest.mark.parametrize("value", ["PUBLIC", "public", "Public"])
    def test_record_restriction_public_is_ignored(self, value):
        """PUBLIC (any case) is ignored: access comes from the dump's restrictions."""
        with pytest.raises(IgnoreKey):
            record_restriction({}, "963__", {"a": value})

    @pytest.mark.parametrize("value", ["RESTRICTED", "", "CERN INTERNAL"])
    def test_record_restriction_non_public_requires_manual_import(self, value):
        """Non-public values need a manual check."""
        with pytest.raises(ManualImportRequired):
            record_restriction({}, "963__", {"a": value})


class TestCustomFields693:
    """Test custom_fields_693 function from base.py."""

    def test_custom_fields_693_experiments(self):
        """Test experiments field extraction."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"e": "ATLAS"})
        assert "ATLAS" in record["custom_fields"]["cern:experiments"]

    def test_custom_fields_693_accelerators(self):
        """Test accelerators field extraction."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"a": "LHC"})
        assert "LHC" in record["custom_fields"]["cern:accelerators"]

    def test_custom_fields_693_projects(self):
        """Test projects field extraction."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"p": "HL-LHC"})
        assert "HL-LHC" in record["custom_fields"]["cern:projects"]

    def test_custom_fields_693_facilities(self):
        """Test facilities field extraction."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"f": "ISOLDE"})
        assert "ISOLDE" in record["custom_fields"]["cern:facilities"]

    def test_custom_fields_693_studies(self):
        """Test studies field extraction."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"s": "Physics Study"})
        assert "Physics Study" in record["custom_fields"]["cern:studies"]

    def test_custom_fields_693_beams(self):
        """Test beams field extraction."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"b": "Proton"})
        assert "Proton" in record["custom_fields"]["cern:beams"]

    def test_custom_fields_693_multiple_fields(self):
        """Test multiple fields in one call."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"e": "CMS", "a": "LHC", "p": "HL-LHC"})
        assert "CMS" in record["custom_fields"]["cern:experiments"]
        assert "LHC" in record["custom_fields"]["cern:accelerators"]
        assert "HL-LHC" in record["custom_fields"]["cern:projects"]

    def test_custom_fields_693_appends_to_existing(self):
        """Test that fields are appended to existing values."""
        record = {"custom_fields": {"cern:experiments": ["ATLAS"]}}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"e": "CMS"})
        assert "ATLAS" in record["custom_fields"]["cern:experiments"]
        assert "CMS" in record["custom_fields"]["cern:experiments"]

    def test_custom_fields_693_empty_values_ignored(self):
        """Test that empty values are not added."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"e": ""})
        assert record["custom_fields"]["cern:experiments"] == []

    def test_custom_fields_693_list_values(self):
        """Test that list values are properly handled."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {"e": ["ATLAS", "CMS"]})
        assert "ATLAS" in record["custom_fields"]["cern:experiments"]
        assert "CMS" in record["custom_fields"]["cern:experiments"]

    def test_custom_fields_693_all_fields_at_once(self):
        """Test all fields can be set in one call."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(
                record,
                "693__",
                {
                    "e": "ALICE",
                    "a": "LHC",
                    "p": "HL-LHC",
                    "f": "ISOLDE",
                    "s": "Study1",
                    "b": "Proton",
                },
            )
        assert "ALICE" in record["custom_fields"]["cern:experiments"]
        assert "LHC" in record["custom_fields"]["cern:accelerators"]
        assert "HL-LHC" in record["custom_fields"]["cern:projects"]
        assert "ISOLDE" in record["custom_fields"]["cern:facilities"]
        assert "Study1" in record["custom_fields"]["cern:studies"]
        assert "Proton" in record["custom_fields"]["cern:beams"]

    @pytest.mark.parametrize("subfield", ["e", "a", "p", "s", "b", "f"])
    def test_cern_isolde_is_moved_to_facilities(self, subfield):
        """CERN ISOLDE is stored as a facility from any 693 subfield."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(record, "693__", {subfield: "CERN ISOLDE"})
        assert record["custom_fields"] == {
            "cern:experiments": [],
            "cern:accelerators": [],
            "cern:projects": [],
            "cern:facilities": ["CERN ISOLDE"],
            "cern:studies": [],
            "cern:beams": [],
        }

    def test_cern_isolde_keeps_sibling_693_values(self):
        """Only values on the facilities list move; other 693 values stay put."""
        record = {}
        with pytest.raises(IgnoreKey):
            custom_fields_693(
                record,
                "693__",
                {
                    "e": ["ATLAS", "cern isolde", "IS01"],
                    "a": "CERN LHC",
                    "p": "HL-LHC",
                    "f": "HiRadMat",
                    "s": "Physics Study",
                    "b": "Proton",
                },
            )
        assert record["custom_fields"] == {
            "cern:experiments": ["ATLAS"],
            "cern:accelerators": ["CERN LHC"],
            "cern:projects": ["HL-LHC"],
            "cern:facilities": ["CERN ISOLDE", "HiRadMat"],
            "cern:studies": ["IS01", "Physics Study"],
            "cern:beams": ["Proton"],
        }


class TestNormalize:
    """Test normalize utility function from base.py."""

    def test_normalize_year(self):
        """Test normalizing a year."""
        result = normalize("2021")
        assert result == "2021"

    def test_normalize_year_month(self):
        """Test normalizing year-month."""
        result = normalize("2021-05")
        assert result == "2021-05"

    def test_normalize_full_date(self):
        """Test normalizing full date."""
        result = normalize("2021-05-15")
        assert result == "2021-05-15"

    def test_normalize_date_with_text_month(self):
        """Test normalizing date with text month."""
        result = normalize("May 15, 2021")
        assert result == "2021-05-15"

    def test_normalize_different_formats(self):
        """Test normalizing different date formats."""
        # Test various formats
        assert normalize("2021/05/15") == "2021-05-15"
        assert normalize("15.05.2021") == "2021-05-15"

    def test_normalize_year_only_number(self):
        """Test normalizing year as integer."""
        result = normalize("2020")
        assert result == "2020"

    def test_normalize_day_only_matches_linux_unpadded_year(self):
        """Day-only fragments use an unpadded year (Linux strftime style)."""
        assert normalize("19") == "1-01-19"
        assert normalize("02") == "1-01-02"


class TestUrls:
    """Test urls function from base.py."""

    def test_urls_basic(self):
        """Test basic URL translation (https converted to http)."""
        record = {"recid": "123456"}
        result = urls(
            record, "8564_", {"u": "https://example.com", "y": "Example Link"}
        )
        assert result == [
            {
                "identifier": "http://example.com",
                "scheme": "url",
                "relation_type": {"id": "references"},
                "resource_type": {"id": "other"},
            }
        ]

    def test_urls_without_description(self):
        """Test URL without description."""
        record = {"recid": "123456"}
        result = urls(record, "8564_", {"u": "https://example.com"})
        assert len(result) == 1
        # URLs are normalized to http
        assert result[0]["identifier"] == "http://example.com"
        assert result[0]["scheme"] == "url"
        assert result[0]["relation_type"]["id"] == "references"

    def test_urls_http_protocol(self):
        """Test HTTP protocol URL."""
        record = {"recid": "123456"}
        result = urls(record, "8564_", {"u": "http://example.com"})
        assert result[0]["identifier"] == "http://example.com"

    def test_urls_empty_url_ignored(self):
        """Test that empty URL raises UnexpectedValue."""
        record = {"recid": "123456"}
        with pytest.raises(UnexpectedValue):
            urls(record, "8564_", {"u": ""})

    def test_urls_no_url_field_ignored(self):
        """Test that missing URL field raises UnexpectedValue."""
        record = {"recid": "123456"}
        with pytest.raises(UnexpectedValue):
            urls(record, "8564_", {})

    def test_urls_custom_subfield(self):
        """Test URL with custom subfield (https converted to http)."""
        record = {"recid": "123456"}
        result = urls(record, "8564_", {"x": "https://custom.com"}, subfield="x")
        # URLs are converted to http
        assert result[0]["identifier"] == "http://custom.com"


class TestRelatedIdentifiers775:
    """Test related_identifiers function (775 field) from base.py."""

    def test_775_no_volume_note_sets_publication_other(self):
        """Test that missing 775__n results in resource_type publication-other."""
        record = {}
        result = related_identifiers(record, "775__", {"w": "123456"})
        assert result == [
            {
                "identifier": "123456",
                "scheme": "cds",
                "relation_type": {"id": "references"},
                "resource_type": {"id": "publication-other"},
            }
        ]

    def test_775_volume_note_dot_notation_sets_publication_book(self):
        """Test that 775__n with 'v.1' notation results in publication-book."""
        record = {}
        result = related_identifiers(record, "775__", {"w": "123456", "n": "v.1"})
        assert result == [
            {
                "identifier": "123456",
                "scheme": "cds",
                "relation_type": {"id": "references"},
                "resource_type": {"id": "publication-book"},
            }
        ]

    def test_775_volume_note_no_dot_notation_sets_publication_book(self):
        """Test that 775__n with 'v2' notation results in publication-book."""
        record = {}
        result = related_identifiers(record, "775__", {"w": "123456", "n": "v2"})
        assert result[0]["resource_type"] == {"id": "publication-book"}

    def test_775_volume_note_with_space_sets_publication_book(self):
        """Test that 775__n with 'v. 3' notation results in publication-book."""
        record = {}
        result = related_identifiers(record, "775__", {"w": "123456", "n": "v. 3"})
        assert result[0]["resource_type"] == {"id": "publication-book"}

    def test_775_note_without_volume_indication_raises_error(self):
        """Test that 775__n without volume indication raises UnexpectedValue."""
        record = {}
        with pytest.raises(UnexpectedValue):
            related_identifiers(record, "775__", {"w": "123456", "n": "some note"})

    def test_775_no_recid_ignored(self):
        """Test that missing 775__w is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "775__", {"n": "v.1"})

    def test_775_no_duplicate(self):
        """Test that duplicate related identifiers are not added twice."""
        record = {
            "related_identifiers": [
                {
                    "identifier": "123456",
                    "scheme": "cds",
                    "relation_type": {"id": "references"},
                    "resource_type": {"id": "publication-other"},
                }
            ]
        }
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "775__", {"w": "123456"})


class TestNote:
    """Test note function from base.py."""

    def test_note_basic(self):
        """Test basic note translation."""
        record = {}
        with pytest.raises(IgnoreKey):
            note(record, "595__", {"a": "This is a note"})
        assert {"note": "This is a note"} in record["internal_notes"]

    def test_note_multiple_notes(self):
        """Test multiple notes."""
        record = {}
        with pytest.raises(IgnoreKey):
            note(record, "595__", {"a": "Note 1"})
        with pytest.raises(IgnoreKey):
            note(record, "595__", {"a": "Note 2"})
        assert {"note": "Note 1"} in record["internal_notes"]
        assert {"note": "Note 2"} in record["internal_notes"]

    def test_note_preserves_existing_notes(self):
        """Test that new notes preserve existing ones."""
        record = {"internal_notes": [{"note": "Existing note"}]}
        with pytest.raises(IgnoreKey):
            note(record, "595__", {"a": "New note"})
        assert {"note": "Existing note"} in record["internal_notes"]
        assert {"note": "New note"} in record["internal_notes"]
        assert len(record["internal_notes"]) == 2

    def test_note_empty_ignored(self):
        """Test that empty note is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            note(record, "595__", {"a": ""})

    def test_note_whitespace_only_ignored(self):
        """Test that whitespace-only note is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            note(record, "595__", {"a": "   "})


class TestImprintInfo269:
    """Test the 269 (preprint) imprint_info function from base.py.

    It never sets `publication_date` itself - it stashes the parsed date
    under `record["preprint_date"]`, to be reconciled with a possible 260
    (article) date once resource_type is known, in PublicationDateMapper.
    """

    def test_imprint_info_269_full(self):
        """Test full imprint info with place, publisher, and date."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            imprint_info(record, "269__", {"a": "Geneva.", "b": "CERN", "c": "2021"})
        assert record["preprint_date"] == "2021"
        assert record["publisher"] == "CERN"
        assert record["custom_fields"]["imprint:imprint"]["place"] == "Geneva"

    def test_imprint_info_269_publisher_not_overwritten(self):
        """Test that existing publisher is not overwritten."""
        record = {"custom_fields": {}, "publisher": "Existing Publisher"}
        with pytest.raises(IgnoreKey):
            imprint_info(record, "269__", {"b": "CERN", "c": "2021"})
        assert record["publisher"] == "Existing Publisher"

    def test_imprint_info_269_no_date_ignored(self):
        """Test that missing date raises IgnoreKey and sets no date."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            imprint_info(record, "269__", {"a": "Geneva", "b": "CERN"})
        assert "preprint_date" not in record

    def test_imprint_info_269_invalid_date_raises_error(self):
        """Test that invalid date raises error."""
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            imprint_info(record, "269__", {"c": "not-a-valid-date"})


class TestEmptyDatafields:
    """Test that datafields without any subfields are skipped."""

    def test_empty_datafield_is_ignored(self):
        """Test that an empty 540 is skipped while a sibling 540 is kept."""
        from cds_dojson.marc21.utils import create_record

        from cds_migrator_kit.rdm.records.transform.models.base_record import (
            rdm_base_record_model,
        )

        marc_record = create_record(
            '<record><controlfield tag="001">12345</controlfield>'
            '<datafield tag="540" ind1=" " ind2=" "></datafield>'
            '<datafield tag="540" ind1=" " ind2=" ">'
            '<subfield code="a">CC-BY</subfield></datafield>'
            "</record>"
        )
        result = rdm_base_record_model.do(marc_record)
        assert result["rights"] == [{"title": {"en": "CC-BY"}}]


class TestPidsDOI:
    """Test the _pids rule (0247_) DOI handling.

    Per the curators' decision the erratum linking is handled at the DOI
    level: the main (non-erratum) DOI becomes the record DOI, while each
    erratum DOI goes to related_identifiers with an "issupplementedby"
    relation.
    """

    def test_non_erratum_doi_becomes_main_record_doi(self):
        """A DOI without an erratum qualifier is stored as the record DOI."""
        record = {}
        with pytest.raises(IgnoreKey):
            _pids(record, "0247_", {"2": "DOI", "a": "10.1103/PhysRevLett.1.1"})
        assert record["_pids"]["doi"] == {"identifier": "10.1103/PhysRevLett.1.1"}
        assert "related_identifiers" not in record

    def test_erratum_doi_goes_to_related_identifiers_as_supplement(self):
        """An erratum DOI becomes a related identifier, not the record DOI."""
        record = {}
        with pytest.raises(IgnoreKey):
            _pids(
                record,
                "0247_",
                {"2": "DOI", "a": "10.1103/PhysRevLett.1.2", "q": "erratum"},
            )
        assert record["related_identifiers"] == [
            {
                "identifier": "10.1103/PhysRevLett.1.2",
                "scheme": "doi",
                "relation_type": {"id": "issupplementedby"},
            }
        ]
        # the erratum DOI must not be promoted to the main record DOI
        assert "_pids" not in record or "doi" not in record.get("_pids", {})

    @pytest.mark.parametrize("qualifier", ["erratum", "addendum", "corrigendum"])
    def test_correction_material_doi_is_supplement(self, qualifier):
        """Every correction material qualifier is handled as an erratum."""
        record = {}
        with pytest.raises(IgnoreKey):
            _pids(
                record,
                "0247_",
                {"2": "DOI", "a": "10.1/corr", "q": qualifier},
            )
        assert record["related_identifiers"] == [
            {
                "identifier": "10.1/corr",
                "scheme": "doi",
                "relation_type": {"id": "issupplementedby"},
            }
        ]

    def test_correction_material_qualifier_case_insensitive(self):
        """The qualifier is matched case/whitespace insensitively."""
        record = {}
        with pytest.raises(IgnoreKey):
            _pids(record, "0247_", {"2": "DOI", "a": "10.1/corr", "q": " Addendum "})
        assert len(record["related_identifiers"]) == 1

    def test_multiple_erratum_dois_each_added_as_supplement(self):
        """One or more erratum DOIs are all kept as related identifiers.

        dojson yields repeated 0247_ fields separately, so the rule is
        invoked once per field; each erratum DOI accumulates.
        """
        record = {}
        for doi in ("10.1/err.a", "10.1/err.b"):
            with pytest.raises(IgnoreKey):
                _pids(record, "0247_", {"2": "DOI", "a": doi, "q": "erratum"})

        identifiers = [r["identifier"] for r in record["related_identifiers"]]
        assert identifiers == ["10.1/err.a", "10.1/err.b"]
        assert all(
            r["relation_type"] == {"id": "issupplementedby"}
            for r in record["related_identifiers"]
        )

    def test_erratum_doi_not_duplicated(self):
        """The same erratum DOI seen twice is only stored once."""
        record = {}
        for _ in range(2):
            with pytest.raises(IgnoreKey):
                _pids(record, "0247_", {"2": "DOI", "a": "10.1/err.a", "q": "erratum"})
        assert len(record["related_identifiers"]) == 1
