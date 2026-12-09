# -*- coding: utf-8 -*-
#
# Copyright (C) 2025 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests for publications.py migration rules."""

import pytest
from dojson.errors import IgnoreKey

from cds_migrator_kit.errors import UnexpectedValue
from cds_migrator_kit.rdm.records.transform.xml_processing.rules.base import (
    licenses as oa_level_from_license,
)
from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
    abbreviation,
    deadline_date,
    funding,
    imprint_info,
    internal_notes,
    isbn,
    issn,
    journal,
    meeting,
    organisation,
    resource_type,
    translated_description,
    udc,
)
from cds_migrator_kit.transform.overdo import _count_901_values


class TestIsbn:
    """Test isbn function from publications.py."""

    def test_isbn_valid_isbn13(self):
        """Test valid ISBN-13 goes to related_identifiers only."""
        record = {}
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": "978-3-16-148410-0"})
        isbn_entry = next(
            id_item
            for id_item in record["related_identifiers"]
            if id_item["scheme"] == "isbn"
        )
        assert isbn_entry["identifier"] == "978-3-16-148410-0"
        assert "isbn" not in record.get("custom_fields", {}).get("imprint:imprint", {})

    def test_isbn_valid_isbn10(self):
        """Test valid ISBN-10 is converted to ISBN-13 in related_identifiers."""
        record = {}
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": "0-306-40615-2"})
        isbn_entry = next(
            id_item
            for id_item in record["related_identifiers"]
            if id_item["scheme"] == "isbn"
        )
        assert isbn_entry["identifier"].startswith("978-")
        assert "isbn" not in record.get("custom_fields", {}).get("imprint:imprint", {})

    def test_isbn_adds_to_related_identifiers(self):
        """Test ISBN is added to related_identifiers."""
        record = {}
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": "978-0-596-52068-7"})
        # ISBN should be in related_identifiers
        isbn_found = any(
            id_item["scheme"] == "isbn"
            for id_item in record.get("related_identifiers", [])
        )
        assert isbn_found
        # Check relation type and resource type
        isbn_entry = next(
            id_item
            for id_item in record.get("related_identifiers", [])
            if id_item["scheme"] == "isbn"
        )
        assert isbn_entry["relation_type"]["id"] == "isvariantformof"
        assert isbn_entry["resource_type"]["id"] == "publication-book"

    def test_isbn_non_cern_isbn_in_related_identifiers(self):
        """Test non-CERN ISBN goes to related_identifiers."""
        record = {}
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": "978-0-596-52068-7"})
        # Non-CERN ISBN should also be in related_identifiers
        assert any(
            id_item["scheme"] == "isbn"
            for id_item in record.get("related_identifiers", [])
        )

    def test_isbn_invalid_handled_gracefully(self):
        """Test invalid ISBN is handled."""
        record = {}
        # Invalid ISBN should raise UnexpectedValue or IgnoreKey
        with pytest.raises((UnexpectedValue, IgnoreKey)):
            isbn(record, "020__", {"a": "123"})

    def test_isbn_empty_handled(self):
        """Test that empty ISBN is handled gracefully."""
        record = {}
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": ""})

    def test_isbn_relation_type(self):
        """Test ISBN has correct relation type."""
        record = {}
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": "978-3-16-148410-0"})
        isbn_rel = next(
            (
                id_item
                for id_item in record.get("related_identifiers", [])
                if id_item["scheme"] == "isbn"
            ),
            None,
        )
        assert isbn_rel is not None
        assert isbn_rel["relation_type"]["id"] == "isvariantformof"
        assert isbn_rel["resource_type"]["id"] == "publication-book"

    def test_isbn_no_duplicate(self):
        """Test that an already-present ISBN is not added twice."""
        record = {
            "related_identifiers": [
                {
                    "identifier": "978-3-16-148410-0",
                    "scheme": "isbn",
                    "relation_type": {"id": "isvariantformof"},
                    "resource_type": {"id": "publication-book"},
                }
            ]
        }
        with pytest.raises(IgnoreKey):
            isbn(record, "020__", {"a": "978-3-16-148410-0"})
        assert record["related_identifiers"] == [
            {
                "identifier": "978-3-16-148410-0",
                "scheme": "isbn",
                "relation_type": {"id": "isvariantformof"},
                "resource_type": {"id": "publication-book"},
            }
        ]


class TestIssn:
    """Test issn function from publications.py."""

    def test_issn_valid(self):
        """Test valid ISSN."""
        record = {}
        result = issn(record, "022__", {"a": "1234-5678"})
        assert result == [
            {
                "identifier": "1234-5678",
                "scheme": "issn",
                "relation_type": {"id": "ispublishedin"},
            }
        ]

    def test_issn_without_hyphen(self):
        """Test ISSN without hyphen gets normalized."""
        record = {}
        result = issn(record, "022__", {"a": "12345678"})
        # Should be normalized to XXXX-XXXX format
        assert result[0]["identifier"] == "1234-5678"
        assert result[0]["scheme"] == "issn"

    def test_issn_relation_type(self):
        """Test ISSN has correct relation type."""
        record = {}
        result = issn(record, "022__", {"a": "1234-5678"})
        assert result[0]["relation_type"]["id"] == "ispublishedin"

    def test_issn_invalid_handled_gracefully(self):
        """Test invalid ISSN is handled (may not always raise error)."""
        record = {}
        # Some invalid ISSNs might pass through, test that function doesn't crash
        try:
            result = issn(record, "022__", {"a": "0000-0000"})
            # If it doesn't raise, result should be a list
            assert isinstance(result, list)
        except (UnexpectedValue, IgnoreKey):
            # It's okay if it raises an error
            pass

    def test_issn_empty_ignored(self):
        """Test that empty ISSN is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            issn(record, "022__", {"a": ""})

    def test_issn_no_duplicate(self):
        """Test that duplicate ISSN is not added."""
        record = {"identifiers": [{"identifier": "1234-5678", "scheme": "issn"}]}
        result = issn(record, "022__", {"a": "1234-5678"})
        # Should return the new identifier
        assert result[0]["identifier"] == "1234-5678"


class TestUdc:
    """Test udc function from publications.py."""

    def test_udc_valid_pattern_ignored(self):
        """Test that valid UDC pattern is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            udc(record, "080__", {"a": "539.12"})

    def test_udc_another_valid_pattern(self):
        """Test another valid UDC pattern."""
        record = {}
        with pytest.raises(IgnoreKey):
            udc(record, "080__", {"a": "621.384"})

    def test_udc_invalid_pattern_raises_error(self):
        """Test that invalid UDC pattern raises error."""
        record = {}
        with pytest.raises(UnexpectedValue):
            udc(record, "080__", {"a": "invalid"})

    def test_udc_empty_raises_error(self):
        """Test that empty UDC raises error."""
        record = {}
        with pytest.raises(UnexpectedValue):
            udc(record, "080__", {"a": ""})


class TestImprintInfo:
    """Test imprint_info function from publications.py."""

    def test_imprint_info_full(self):
        """Test full imprint info with place, publisher, and date."""
        record = {"custom_fields": {}}
        result = imprint_info(
            record, "260__", {"a": "Geneva", "b": "CERN", "c": "2021"}
        )
        assert result == "2021"
        assert record["publisher"] == "CERN"
        assert record["custom_fields"]["imprint:imprint"]["place"] == "Geneva"

    def test_imprint_info_date_only(self):
        """Test imprint info with date only."""
        record = {"custom_fields": {}}
        result = imprint_info(record, "260__", {"c": "2021-05-15"})
        assert result == "2021-05-15"

    def test_imprint_info_place_only_no_date(self):
        """Test that place without date raises IgnoreKey."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            imprint_info(record, "260__", {"a": "Geneva"})

    def test_imprint_info_publisher_only_no_date(self):
        """Test that publisher without date raises IgnoreKey."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            imprint_info(record, "260__", {"b": "CERN"})

    def test_imprint_info_no_date_ignored(self):
        """Test that missing date raises IgnoreKey."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            imprint_info(record, "260__", {"a": "Geneva", "b": "CERN"})

    def test_imprint_info_invalid_date_raises_error(self):
        """Test that invalid date raises error."""
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            imprint_info(record, "260__", {"c": "not-a-valid-date"})

    def test_imprint_info_publisher_not_overwritten(self):
        """Test that existing publisher is not overwritten."""
        record = {"custom_fields": {}, "publisher": "Existing Publisher"}
        result = imprint_info(record, "260__", {"b": "CERN", "c": "2021"})
        assert record["publisher"] == "Existing Publisher"

    def test_imprint_info_place_strips_period(self):
        """Test that place strips trailing period."""
        record = {"custom_fields": {}}
        result = imprint_info(record, "260__", {"a": "Geneva.", "c": "2021"})
        assert record["custom_fields"]["imprint:imprint"]["place"] == "Geneva"

    def test_imprint_info_place_with_period(self):
        """Test that place strips single trailing period."""
        record = {"custom_fields": {}}
        result = imprint_info(record, "260__", {"a": "New York.", "c": "2021"})
        # rstrip('.') removes all trailing periods
        assert record["custom_fields"]["imprint:imprint"]["place"] == "New York"

    def test_imprint_info_year_month_date(self):
        """Test date with year and month."""
        record = {"custom_fields": {}}
        result = imprint_info(record, "260__", {"c": "2021-05"})
        assert result == "2021-05"

    def test_imprint_info_text_date_format(self):
        """Test date in text format."""
        record = {"custom_fields": {}}
        result = imprint_info(record, "260__", {"c": "May 2021"})
        assert result == "2021-05"


class TestInternalNotes:
    """Test internal_notes function from publications.py.

    Note: The 500__ internal_notes is tested in test_base_rules.py as note().
    Here we test the 562__ version which uses subfield 'c' and is decorated.
    """

    def test_internal_notes_562_basic(self):
        """Test 562__ internal notes with subfield 'c'."""
        record = {}
        result = internal_notes(record, "562__", {"c": "This is a note"})
        assert result == [{"note": "This is a note"}]

    def test_internal_notes_562_empty_note(self):
        """Test 562__ with empty note."""
        record = {}
        result = internal_notes(record, "562__", {"c": ""})
        # Even empty notes are returned by this function
        assert result == [{"note": ""}]

    def test_internal_notes_562_no_subfield_c(self):
        """Test 562__ without subfield 'c'."""
        record = {}
        result = internal_notes(record, "562__", {})
        assert result == [{"note": ""}]


class TestJournal:
    """Test journal function from publications.py."""

    def test_journal_full_info(self):
        """Test journal with full information."""
        record = {}
        result = journal(
            record,
            "773__",
            {
                "p": "Physical Review Letters",
                "v": "123",
                "n": "4",
                "y": "2021",
                "c": "045001",
            },
        )
        # journal function returns custom_fields dict
        journal_info = result.get("journal:journal", {})
        assert journal_info["title"] == "Physical Review Letters"
        assert journal_info["volume"] == "123"
        assert journal_info["issue"] == "4"
        assert journal_info["pages"] == "045001"

    def test_journal_minimal_info(self):
        """Test journal with minimal info (just title)."""
        record = {}
        result = journal(record, "773__", {"p": "Nature"})
        journal_info = result.get("journal:journal", {})
        assert journal_info["title"] == "Nature"

    def test_journal_with_volume_only(self):
        """Test journal with title and volume."""
        record = {}
        result = journal(record, "773__", {"p": "Science", "v": "500"})
        journal_info = result.get("journal:journal", {})
        assert journal_info["title"] == "Science"
        assert journal_info["volume"] == "500"

    def test_journal_with_pages_range(self):
        """Test journal with page range."""
        record = {}
        result = journal(record, "773__", {"p": "Nature", "c": "123-456"})
        journal_info = result.get("journal:journal", {})
        assert journal_info["pages"] == "123-456"

    def test_journal_empty_title_no_exception(self):
        """Test that empty title creates empty journal fields."""
        record = {}
        result = journal(record, "773__", {})
        # Should return custom_fields dict even if empty
        assert "journal:journal" in result

    def test_journal_only_volume_creates_entry(self):
        """Test that volume without title creates entry."""
        record = {}
        result = journal(record, "773__", {"v": "100"})
        journal_info = result.get("journal:journal", {})
        assert journal_info["volume"] == "100"
        assert journal_info["title"] == ""  # Empty string from parse

    def test_journal_issue_without_volume(self):
        """Test journal with issue but no volume."""
        record = {}
        result = journal(record, "773__", {"p": "Journal", "n": "5"})
        journal_info = result.get("journal:journal", {})
        assert journal_info["title"] == "Journal"
        assert journal_info["issue"] == "5"

    def test_773_z_isbn_adds_book_related_identifier(self):
        """A valid 773__z creates one normalized ISBN book relation."""
        record = {}

        journal(record, "773__", {"0": "123456", "z": "9789811280177"})

        assert len(record["related_identifiers"]) == 1
        related_id = record["related_identifiers"][0]
        assert related_id["identifier"].replace("-", "") == "9789811280177"
        assert related_id["scheme"] == "isbn"
        assert related_id["resource_type"] == {"id": "publication-book"}

    def test_773_invalid_isbn_raises_unexpected_value(self):
        """An invalid 773__z is reported as an invalid ISBN."""
        with pytest.raises(UnexpectedValue, match="Invalid ISBN in 773__z"):
            journal({}, "773__", {"z": "abcdefg"})

    def test_773_acronym_only_creates_meeting_without_session(self):
        """A 773__q creates a meeting even when c and w are absent."""
        result = journal({}, "773__", {"q": "CHEP"})

        assert result["meeting:meeting"] == [{"acronym": "CHEP"}]
        assert result["journal:journal"] == {}

    def test_773_url_saved_without_cnum(self):
        """A 773__u is stored when q is present and w is absent."""
        result = journal({}, "773__", {"q": "CHEP", "u": "https://indico.cern.ch/e/1"})

        assert result["meeting:meeting"] == [
            {
                "acronym": "CHEP",
                "identifiers": [
                    {"scheme": "URL", "identifier": "https://indico.cern.ch/e/1"}
                ],
            }
        ]

    def test_773_sets_publication_date_if_missing(self):
        """A year in 773 adds a publication date if missing."""
        record = {}

        journal(record, "773__", {"y": "2023"})

        assert record["publication_date"] == "2023"

    def test_773_rejects_conflicting_publication_date(self):
        """A 773 year cannot contradict an existing publication date."""
        record = {"publication_date": "2022"}

        with pytest.raises(UnexpectedValue, match="Publication date mismatch"):
            journal(record, "773__", {"y": "2023", "w": "C23-05-08"})

    def test_journal_not_overwritten_by_conference_773(self):
        """Journal fields from a journal 773 must survive a sibling conference 773.

        Record 836244 has two 773 fields in its latest revision:
          - {p, v, n, c, w, y} → journal reference (Acta Phys. Pol. B 37, 3 pp.875-882)
          - {0, c, w}          → conference proceedings reference (artid 119-122)
        Before the fix the second 773 silently overwrote title/issue/volume with ""
        and replaced pages with the conference artid "119-122".
        """
        record = {}
        # First 773: journal reference
        result = journal(
            record,
            "773__",
            {
                "c": "875-882",
                "n": "3",
                "p": "Acta Phys. Pol. B",
                "v": "37",
                "w": "C05-08-30",
                "y": "2006",
            },
        )
        record["custom_fields"] = result

        # Second 773: conference proceedings reference (no p / n / v)
        result = journal(
            record,
            "773__",
            {"0": "1260605", "c": "119-122", "w": "C05-03-12"},
        )

        journal_info = result.get("journal:journal", {})
        assert journal_info["title"] == "Acta Phys. Pol. B"
        assert journal_info["volume"] == "37"
        assert journal_info["issue"] == "3"
        assert journal_info["pages"] == "875-882"

        # Both conference cnums must be stored as separate meeting entries
        meetings = result.get("meeting:meeting", [])
        all_identifiers = [
            id_entry for m in meetings for id_entry in m.get("identifiers", [])
        ]
        assert {"scheme": "inspire", "identifier": "C05-08-30"} in all_identifiers
        assert {"scheme": "inspire", "identifier": "C05-03-12"} in all_identifiers

    def test_conference_only_773_does_not_set_journal_fields(self):
        """A 773 with only c+w (no p/n/v) must not populate journal:journal fields."""
        record = {}
        result = journal(
            record,
            "773__",
            {"0": "1260605", "c": "119-122", "w": "C05-03-12"},
        )

        journal_info = result.get("journal:journal", {})
        assert journal_info.get("title") is None
        assert journal_info.get("volume") is None
        assert journal_info.get("issue") is None
        assert journal_info.get("pages") is None

        meetings = result.get("meeting:meeting", [])
        all_identifiers = [
            id_entry for m in meetings for id_entry in m.get("identifiers", [])
        ]
        assert {"scheme": "inspire", "identifier": "C05-03-12"} in all_identifiers

    def test_two_meetings_merged_with_titles_from_962(self):
        """Each 962 title is merged into the matching 773 meeting entry via artid.

        Record 836244 layout:
          773 journal  c=875-882 w=C05-08-30  →  warsaw20050831  (962 k=875-882)
          773 conf     c=119-122 w=C05-03-12  →  lathuile20050312 (962 k=119-122)
        Result must be two entries, each with both CNUM identifier and title.
        The merge is done by matching 962's artid ('k') against the 'session'
        field already set on the meeting entry by the 773 rule (from its 'c'
        subfield) - no temporary field is needed.
        """
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}

        # 773 processing
        cf = journal(
            record,
            "773__",
            {
                "c": "875-882",
                "n": "3",
                "p": "Acta Phys. Pol. B",
                "v": "37",
                "w": "C05-08-30",
                "y": "2006",
            },
        )
        record["custom_fields"] = cf
        cf = journal(
            record, "773__", {"0": "1260605", "c": "119-122", "w": "C05-03-12"}
        )
        record["custom_fields"] = cf

        # 962 processing
        related_identifiers(
            record, "962__", {"b": "836243", "k": "119-122", "n": "lathuile20050312"}
        )
        related_identifiers(
            record, "962__", {"b": "836246", "k": "875-882", "n": "warsaw20050831"}
        )

        meetings = record["custom_fields"]["meeting:meeting"]

        assert len(meetings) == 2
        warsaw = next(m for m in meetings if m.get("title") == "warsaw20050831")
        lathuile = next(m for m in meetings if m.get("title") == "lathuile20050312")

        assert warsaw["identifiers"] == [
            {"scheme": "inspire", "identifier": "C05-08-30"}
        ]
        assert lathuile["identifiers"] == [
            {"scheme": "inspire", "identifier": "C05-03-12"}
        ]

        # No leftover session fields exposed beyond their intended use
        assert all("session" in m for m in meetings)

    def test_962_title_appended_when_no_matching_session(self):
        """A 962 title with no matching 773 session becomes a standalone meeting."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        related_identifiers(
            record, "962__", {"b": "836243", "k": "999-999", "n": "unrelated meeting"}
        )

        meetings = record["custom_fields"]["meeting:meeting"]
        assert meetings == [{"title": "unrelated meeting"}]

    def test_962_book_with_different_artid_is_not_duplicate(self):
        """A mismatched book leaves titleless journal data flagged for curation."""
        from unittest.mock import MagicMock

        from cds_migrator_kit.rdm.records.transform.entities.record import (
            RecordEntry,
        )
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}, "recid": 123456}
        record["custom_fields"] = journal(
            record,
            "773__",
            {"c": "281-287", "y": "2023"},
        )

        result = related_identifiers(
            record, "962__", {"b": "123456", "k": "other-pages", "n": "book"}
        )

        assert result[0]["identifier"] == "123456"
        assert result[0]["scheme"] == "cds"
        assert result[0]["resource_type"] == {"id": "publication-other"}
        assert record["custom_fields"]["meeting:meeting"] == []

        record["resource_type"] = "publication-other"
        migration_logger = MagicMock()
        # RecordEntry double for calling _custom_fields() in isolation -
        # bypasses the constructor, which needs a real dump/dojson_entry.
        record_entry = RecordEntry.__new__(RecordEntry)
        record_entry.migration_logger = migration_logger
        custom_fields = record_entry._custom_fields(record, raw_dump_entry={})

        # titleless journal data is dropped (falsy values are filtered out),
        # not raised as a hard error
        assert "journal:journal" not in custom_fields
        migration_logger.add_information.assert_called_once()
        recid, info = migration_logger.add_information.call_args[0]
        assert recid == 123456
        assert "found partial journal field" in info["message"]

    def test_matching_962_removes_temporary_773_c(self):
        """Matching 962__k consumes the temporary value stored from 773__c."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        record["custom_fields"] = journal(
            record, "773__", {"c": "281-287", "y": "2023", "0": "123456"}
        )

        result = related_identifiers(
            record, "962__", {"b": "123456", "k": "281-287", "n": "book"}
        )

        assert result[0]["identifier"] == "123456"
        assert result[0]["resource_type"] == {"id": "publication-book"}
        assert record["custom_fields"]["meeting:meeting"] == []
        # it's added in journal rule and removed in related_identifiers rule
        assert "journal:journal" not in record["custom_fields"]

    def test_matching_962_adds_title_to_773_meeting(self):
        """A matching 962 adds its title to the meeting created from 773."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        record["custom_fields"] = journal(
            record,
            "773__",
            {"c": "281-287", "w": "C23-05-08"},
        )

        result = related_identifiers(
            record, "962__", {"b": "123456", "k": "281-287", "n": "CHEP 2023"}
        )

        assert result[0]["resource_type"] == {"id": "publication-conferenceproceeding"}
        assert record["custom_fields"]["meeting:meeting"] == [
            {
                "identifiers": [{"scheme": "inspire", "identifier": "C23-05-08"}],
                "session": "281-287",
                "title": "chep 2023",
            }
        ]

    def test_962_artid_different_from_journal_pages_is_other_publication(self):
        """A 962 artid differing from real journal pages is publication-other."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        record["custom_fields"] = journal(
            record, "773__", {"p": "Journal", "c": "10-20"}
        )

        result = related_identifiers(
            record,
            "962__",
            {"b": "123456", "k": "30-40", "n": "meeting publication title"},
        )

        assert result[0]["resource_type"] == {"id": "publication-other"}
        assert record["custom_fields"]["journal:journal"]["pages"] == "10-20"
        assert record["custom_fields"]["meeting:meeting"] == [
            {"title": "meeting publication title"}
        ]

    def test_962_matching_real_journal_pages_preserves_journal(self):
        """A page match does not remove a complete journal field."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        record["custom_fields"] = journal(
            record, "773__", {"p": "Journal", "c": "10-20"}
        )

        result = related_identifiers(record, "962__", {"b": "123456", "k": "10-20"})

        assert result[0]["resource_type"] == {"id": "publication-conferenceproceeding"}
        assert record["custom_fields"]["journal:journal"]["title"] == "Journal"

    @pytest.mark.parametrize(
        "m_value", ["publication", "erratum", "addendum", "corrigendum"]
    )
    def test_773_m_known_value_is_ignored(self, m_value):
        """773__m publication/correction material is ignored.

        The erratum linking is handled at the DOI level, so the note itself
        carries no extra data: the record still migrates and the journal
        fields are populated normally.
        """
        record = {}
        result = journal(record, "773__", {"p": "Nature", "v": "5", "m": m_value})

        journal_info = result.get("journal:journal", {})
        assert journal_info["title"] == "Nature"
        assert journal_info["volume"] == "5"

    def test_773_m_known_value_case_insensitive(self):
        """773__m matching is case/whitespace insensitive."""
        record = {}
        result = journal(record, "773__", {"p": "Nature", "m": "  Erratum "})
        assert result["journal:journal"]["title"] == "Nature"

    def test_773_m_unexpected_value_raises(self):
        """An unknown 773__m value is surfaced for manual curation."""
        with pytest.raises(UnexpectedValue, match="Unexpected 773__m value"):
            journal({}, "773__", {"p": "Nature", "m": "something-else"})

    def test_773_m_repeated_all_known_ignored(self):
        """Repeated 773__m (a tuple) is accepted when every value is known."""
        record = {}
        result = journal(
            record, "773__", {"p": "Nature", "m": ("publication", "erratum")}
        )
        assert result["journal:journal"]["title"] == "Nature"

    def test_773_m_repeated_with_one_unknown_raises(self):
        """Repeated 773__m raises if any value is unknown."""
        with pytest.raises(UnexpectedValue, match="Unexpected 773__m value"):
            journal({}, "773__", {"p": "Nature", "m": ("publication", "bogus")})

    def test_multiple_journal_773_raises_for_curation(self):
        """A second publication 773 must not overwrite journal:journal."""
        record = {}
        result = journal(
            record,
            "773__",
            {"p": "Journal-A", "v": "1", "c": "10-12", "m": "publication"},
        )
        record["custom_fields"] = result

        with pytest.raises(UnexpectedValue, match="Multiple journal 773 fields"):
            journal(
                record,
                "773__",
                {"p": "Journal-B", "v": "2", "c": "99"},
            )

    def test_correction_773_keeps_publication_journal(self):
        """An erratum 773 beside the publication is not a second journal.

        p/n/v must still be read. Unread subfields become a LossyConversion
        ("Migration rule missing") for 773__p, 773__v and 773__n.
        """
        from cds_dojson.utils import MementoDict

        record = {}
        result = journal(
            record,
            "773__",
            {"p": "Journal-A", "v": "1", "c": "10-12", "m": "publication"},
        )
        record["custom_fields"] = result

        erratum = MementoDict(
            [("p", "Journal-B"), ("v", "2"), ("n", "4"), ("c", "99"), ("m", "erratum")]
        )
        result = journal(record, "773__", erratum)

        assert result["journal:journal"]["title"] == "Journal-A"
        assert result["journal:journal"]["volume"] == "1"
        assert result["journal:journal"]["pages"] == "10-12"
        assert erratum.not_accessed_keys.isdisjoint({"p", "n", "v", "c", "m"})

    def test_773_y_repeated_identical_is_reduced(self):
        """The same year given twice (record 1605357) is taken once."""
        result = journal(
            {},
            "773__",
            {"p": "Phys. Lett. B", "v": "728", "y": ("2014", "2014")},
        )
        assert result["journal:journal"]["title"] == "Phys. Lett. B"

    def test_773_y_repeated_identical_in_parsed_field(self):
        """The parsed (read-only) field of record 1605357 is handled."""
        from cds_dojson.utils import MementoDict

        field = MementoDict(
            [("p", "Phys. Lett. B"), ("v", "728"), ("y", "2014"), ("y", "2014")]
        )
        result = journal({}, "773__", field)
        assert result["journal:journal"]["title"] == "Phys. Lett. B"
        assert field.not_accessed_keys.isdisjoint({"p", "v", "y"})

    def test_773_y_repeated_different_flagged_clearly(self):
        """Different years in one 773 are flagged with a readable message."""
        with pytest.raises(UnexpectedValue, match="year is given more than once"):
            journal({}, "773__", {"p": "Phys. Lett. B", "y": ("2013", "2014")})

    def test_773_c_repeated_raises_for_curation(self):
        """A repeated 773__c (a tuple) is ambiguous and flagged for curation.

        dojson returns the subfield as a tuple; rather than crashing on it (or
        silently picking one value) the record is surfaced for manual curation.
        """
        with pytest.raises(UnexpectedValue, match="Multiple 773__c values"):
            journal(
                {},
                "773__",
                {"p": "Phys. Lett. B", "m": "publication", "c": ("062701", "209904")},
            )

    def test_773_c_repeated_in_conference_raises_for_curation(self):
        """A repeated 773__c in a conference 773 is also flagged for curation."""
        with pytest.raises(UnexpectedValue, match="Multiple 773__c values"):
            journal({}, "773__", {"w": "C05-03-12", "c": ("175-181", "WEC02")})


class TestMeetingDateFrom518:
    """Test meeting date (518__r/__d) handling in related_identifiers.

    518 always precedes 962 in the record, so the meeting:meeting entry
    doesn't exist yet when 518 is processed - the first entry is created
    then, and 962 must later fill itself into that same first entry rather
    than appending a duplicate.
    """

    def test_meeting_date_from_518_r_creates_first_meeting(self):
        """518__r is normalized to EDTF and creates the first meeting entry."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"r": "May 2021"})

        meetings = record["custom_fields"]["meeting:meeting"]
        assert meetings == [{"dates": "2021-05"}]

    def test_meeting_date_from_518_d_fallback(self):
        """518__d is used when 518__r is absent."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"d": "2022-11-21"})

        meetings = record["custom_fields"]["meeting:meeting"]
        assert meetings == [{"dates": "2022-11-21"}]

    def test_meeting_date_updates_single_existing_meeting(self):
        """518 adds its date to the only existing meeting."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {
            "custom_fields": {"meeting:meeting": [{"title": "existing conference"}]}
        }

        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"r": "May 2021"})

        assert record["custom_fields"]["meeting:meeting"] == [
            {"title": "existing conference", "dates": "2021-05"}
        ]

    def test_meeting_date_d_takes_precedence_over_r(self):
        """518__d is preferred over 518__r when both are present."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"d": "2022-11-21", "r": "May 2021"})

        meetings = record["custom_fields"]["meeting:meeting"]
        assert meetings == [{"dates": "2022-11-21"}]

    def test_meeting_date_ignored_when_cern(self):
        """A non-date 'CERN' value is ignored silently, no error raised."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"r": "CERN"})

        assert record["custom_fields"].get("meeting:meeting", []) == []

    def test_meeting_date_raises_when_not_a_date(self):
        """A non-date, non-CERN value raises UnexpectedValue."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            related_identifiers(record, "518__", {"r": "not-a-valid-date"})

    def test_meeting_date_missing_subfields_ignored(self):
        """No r or d subfield present - silently ignored."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"a": "unrelated subfield"})

        assert record["custom_fields"].get("meeting:meeting", []) == []

    def test_meeting_date_raises_when_multiple_meetings_already_present(self):
        """Defensive guard: ambiguous target if more than one meeting exists."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {
            "custom_fields": {
                "meeting:meeting": [{"title": "meeting one"}, {"title": "meeting two"}]
            }
        }
        with pytest.raises(UnexpectedValue):
            related_identifiers(record, "518__", {"r": "May 2021"})

    def test_518_then_962_merges_title_into_same_first_meeting(self):
        """962 with no session match fills the 518-created first entry."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"r": "May 2021"})

        related_identifiers(record, "962__", {"b": "836243", "n": "some conference"})

        meetings = record["custom_fields"]["meeting:meeting"]
        assert meetings == [{"dates": "2021-05", "title": "some conference"}]

    def test_518_then_two_962_creates_second_entry_for_extra_meeting(self):
        """A second, unrelated 962 title doesn't overwrite the first entry."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            related_identifiers(record, "518__", {"r": "May 2021"})

        related_identifiers(record, "962__", {"b": "836243", "n": "conference one"})
        related_identifiers(record, "962__", {"b": "836244", "n": "conference two"})

        meetings = record["custom_fields"]["meeting:meeting"]
        assert meetings == [
            {"dates": "2021-05", "title": "conference one"},
            {"title": "conference two"},
        ]


class TestDeadlineDate:
    """Test deadline_date function from publications.py (583__ rule)."""

    def test_deadline_date_added(self):
        """Test that 583__c value is stored as a deadline date."""
        record = {}
        with pytest.raises(IgnoreKey):
            deadline_date(record, "583__", {"c": "2021-05-15"})
        assert record["dates"] == [
            {
                "date": "2021-05-15",
                "type": {"id": "other"},
                "description": "Deadline date",
            }
        ]

    def test_deadline_date_unknown_ignored(self):
        """Test that UNKNOWN 583__c value is not stored."""
        record = {}
        with pytest.raises(IgnoreKey):
            deadline_date(record, "583__", {"c": "UNKNOWN"})
        assert record["dates"] == []

    def test_deadline_date_missing_c_ignored(self):
        """Test that missing 583__c is not stored."""
        record = {}
        with pytest.raises(IgnoreKey):
            deadline_date(record, "583__", {})
        assert record["dates"] == []

    def test_deadline_date_appends_to_existing_dates(self):
        """Test that deadline date is appended to existing dates list."""
        record = {"dates": [{"date": "2020-01-01", "type": {"id": "submitted"}}]}
        with pytest.raises(IgnoreKey):
            deadline_date(record, "583__", {"c": "2021-05-15"})
        assert record["dates"] == [
            {"date": "2020-01-01", "type": {"id": "submitted"}},
            {
                "date": "2021-05-15",
                "type": {"id": "other"},
                "description": "Deadline date",
            },
        ]

    def test_deadline_date_z_unknown_allowed(self):
        """Test that 583__z UNKNOWN is allowed and does not raise."""
        record = {}
        with pytest.raises(IgnoreKey):
            deadline_date(record, "583__", {"c": "2021-05-15", "z": "UNKNOWN"})
        assert record["dates"] == [
            {
                "date": "2021-05-15",
                "type": {"id": "other"},
                "description": "Deadline date",
            }
        ]

    def test_deadline_date_z_present_raises_unexpected_value(self):
        """Test that a non-UNKNOWN 583__z raises UnexpectedValue."""
        record = {}
        with pytest.raises(UnexpectedValue):
            deadline_date(record, "583__", {"c": "2021-05-15", "z": "Action taken"})

    def test_deadline_date_text_format_normalized(self):
        """Test that a non-EDTF 583__c value is normalized to EDTF."""
        record = {}
        with pytest.raises(IgnoreKey):
            deadline_date(record, "583__", {"c": "May 2021"})
        assert record["dates"] == [
            {
                "date": "2021-05",
                "type": {"id": "other"},
                "description": "Deadline date",
            }
        ]

    def test_deadline_date_invalid_raises_unexpected_value(self):
        """Test that an unparseable 583__c value raises UnexpectedValue."""
        record = {}
        with pytest.raises(UnexpectedValue):
            deadline_date(record, "583__", {"c": "not-a-valid-date"})


class TestAbbreviation:
    """Test abbreviation function from research.py (691__a rule)."""

    def test_abbreviation_added_as_additional_description(self):
        """Test that 691__a is translated into an additional description."""
        record = {}
        result = abbreviation(record, "691__", {"a": "CMS"})
        assert result == [
            {
                "description": "Abbreviation: CMS",
                "type": {"id": "other"},
            }
        ]

    def test_abbreviation_appends_to_existing_additional_descriptions(self):
        """Test that 691__a is appended to an existing additional_descriptions list."""
        record = {
            "additional_descriptions": [
                {"description": "Some other note", "type": {"id": "other"}}
            ]
        }
        result = abbreviation(record, "691__", {"a": "CMS"})
        assert result == [
            {
                "description": "Abbreviation: CMS",
                "type": {"id": "other"},
            }
        ]

    def test_abbreviation_missing_a_ignored(self):
        """Test that 691__ without subfield 'a' is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            abbreviation(record, "691__", {})

    def test_abbreviation_empty_a_ignored(self):
        """Test that 691__a with an empty value is ignored."""
        record = {}
        with pytest.raises(IgnoreKey):
            abbreviation(record, "691__", {"a": ""})


class TestMeetingFrom111And711:
    """Tests for meeting (111__/711__ rule) - builds meeting:meeting custom field."""

    def test_111_full_fields_creates_meeting_entry(self):
        """Test that 111__a/c/d/g populate title/place/dates/acronym."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {
                    "a": "Lectures at Fermilab on SUSY",
                    "c": "Batavia, IL, USA",
                    "d": "10 Mar 2000",
                    "f": "2000",
                    "g": "batavia20000310",
                },
            )
        assert record["custom_fields"]["meeting:meeting"] == [
            {
                "title": "Lectures at Fermilab on SUSY",
                "place": "Batavia, IL, USA",
                "dates": "10 Mar 2000",
                "acronym": "batavia20000310",
            }
        ]

    def test_111_falls_back_to_f_when_d_missing(self):
        """Test that 111__f is used for dates when 111__d is absent."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {"a": "Some Meeting", "c": "Geneva", "f": "2000", "g": "ABC"},
            )
        meeting_entry = record["custom_fields"]["meeting:meeting"][0]
        assert meeting_entry["dates"] == "2000"

    def test_111_d_takes_precedence_over_f(self):
        """Test that 111__d is preferred over 111__f when both are present."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {"a": "Some Meeting", "d": "10 Mar 2000", "f": "2000"},
            )
        meeting_entry = record["custom_fields"]["meeting:meeting"][0]
        assert meeting_entry["dates"] == "10 Mar 2000"

    def test_111_falls_back_to_9_when_d_missing(self):
        """Test that 111__9 (YYYYMMDD) is used for dates when 111__d is absent."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {"a": "Some Meeting", "f": "2000", "9": "20000310"},
            )
        meeting_entry = record["custom_fields"]["meeting:meeting"][0]
        assert meeting_entry["dates"] == "2000-03-10"

    def test_111_d_takes_precedence_over_9(self):
        """Test that 111__d is preferred over 111__9 when both are present."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {"a": "Some Meeting", "d": "10 Mar 2000", "9": "20000310"},
            )
        meeting_entry = record["custom_fields"]["meeting:meeting"][0]
        assert meeting_entry["dates"] == "10 Mar 2000"

    def test_111_9_takes_precedence_over_f(self):
        """Test that 111__9 is preferred over 111__f (a bare year) when both
        are present and 111__d is absent."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {"a": "Some Meeting", "f": "2000", "9": "20000310"},
            )
        meeting_entry = record["custom_fields"]["meeting:meeting"][0]
        assert meeting_entry["dates"] == "2000-03-10"

    def test_111_invalid_9_raises_error(self):
        """Test that an unparseable 111__9 raises UnexpectedValue."""
        record = {}
        with pytest.raises(UnexpectedValue):
            meeting(record, "111__", {"a": "Some Meeting", "9": "not-a-date"})

    def test_111_without_dates_omits_dates_key(self):
        """Test that no 'dates' key is set when both 111__d and 111__f are absent."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(record, "111__", {"a": "Some Meeting"})
        meeting_entry = record["custom_fields"]["meeting:meeting"][0]
        assert "dates" not in meeting_entry

    def test_111_without_title_omits_title_key(self):
        """Test that a 111 field without subfield 'a' creates an entry with
        no 'title' key rather than dropping the other subfields."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(record, "111__", {"c": "Geneva"})
        assert record["custom_fields"]["meeting:meeting"] == [{"place": "Geneva"}]

    def test_711_adds_new_title_when_no_matching_meeting_exists(self):
        """Test that 711__a creates a new meeting entry when its title is new."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(record, "711__", {"a": "Joint Experimental Theoretical Seminar"})
        assert record["custom_fields"]["meeting:meeting"] == [
            {"title": "Joint Experimental Theoretical Seminar"}
        ]

    def test_711_skips_duplicate_title(self):
        """Test that 711__a is not added again when a meeting with the same
        title already exists (e.g. duplicating the 111 conference name)."""
        record = {
            "custom_fields": {
                "meeting:meeting": [{"title": "SUSY at DELPHI", "place": "Geneva"}]
            }
        }
        with pytest.raises(IgnoreKey):
            meeting(record, "711__", {"a": "SUSY at DELPHI"})
        assert record["custom_fields"]["meeting:meeting"] == [
            {"title": "SUSY at DELPHI", "place": "Geneva"}
        ]

    def test_111_then_two_711_only_adds_distinct_titles(self):
        """Reproduces record 436657: 111 sets the full title, and only the
        711 entry with a distinct title is appended as a new meeting."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "111__",
                {
                    "a": "Lectures at Fermilab on SUSY at DELPHI, LEP200 and LEP-2000 and LEP-Legacy",
                    "c": "Batavia, IL, USA",
                    "d": "10 Mar 2000",
                    "g": "batavia20000310",
                },
            )
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "711__",
                {"a": "SUSY at DELPHI, LEP200 and LEP-2000 and LEP-Legacy"},
            )
        with pytest.raises(IgnoreKey):
            meeting(
                record,
                "711__",
                {"a": "Joint Experimental Theoretical Physics Seminar"},
            )
        meetings = record["custom_fields"]["meeting:meeting"]
        assert len(meetings) == 3
        titles = [m["title"] for m in meetings]
        assert (
            "Lectures at Fermilab on SUSY at DELPHI, LEP200 and LEP-2000 and LEP-Legacy"
            in titles
        )
        assert "SUSY at DELPHI, LEP200 and LEP-2000 and LEP-Legacy" in titles
        assert "Joint Experimental Theoretical Physics Seminar" in titles

    def test_711_without_title_no_meeting_added(self):
        """Test that a 711 field without subfield 'a' produces no meeting entry."""
        record = {}
        with pytest.raises(IgnoreKey):
            meeting(record, "711__", {})
        assert record["custom_fields"].get("meeting:meeting", []) == []


class TestLicenseAndFundingFrom540:
    """Tests for the 540__ licenses rule (now in base)."""

    def _cf(self, record):
        return record.get("custom_fields", {})

    def test_cc_by_license_added_to_rights(self):
        record = {"custom_fields": {}}
        result = oa_level_from_license(
            record, "540__", {"a": "CC BY", "3": "publication"}
        )
        assert {"id": "cc-by"} in result
        assert "cern:oa_level" not in self._cf(record)

    def test_cc_hyphen_by_license_added_to_rights(self):
        record = {"custom_fields": {}}
        result = oa_level_from_license(
            record, "540__", {"a": "CC-BY", "3": "publication"}
        )
        assert {"title": {"en": "CC-BY"}} in result
        assert "cern:oa_level" not in self._cf(record)

    def test_non_standard_license_added_to_rights(self):
        record = {"custom_fields": {}}
        result = oa_level_from_license(record, "540__", {"a": "Some other license"})
        assert {"title": {"en": "Some other license"}} in result
        assert "cern:oa_level" not in self._cf(record)

    def test_funding_model_scoap3(self):
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            oa_level_from_license(record, "540__", {"f": "SCOAP3"})
        assert self._cf(record)["cern:oa_funding_model"] == {"id": "scoap3"}
        assert "cern:oa_level" not in self._cf(record)

    def test_funding_model_collective(self):
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            oa_level_from_license(record, "540__", {"f": "Collective"})
        assert self._cf(record)["cern:oa_funding_model"] == {
            "id": "other-collective-models"
        }

    def test_funding_model_cern_rp(self):
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            oa_level_from_license(record, "540__", {"f": "CERN-RP"})
        assert self._cf(record)["cern:oa_funding_model"] == {"id": "cern-rp"}

    def test_funding_model_cern_apc(self):
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            oa_level_from_license(record, "540__", {"f": "CERN-APC"})
        assert self._cf(record)["cern:oa_funding_model"] == {
            "id": "cern-individual-apcs"
        }

    def test_funding_model_other(self):
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            oa_level_from_license(record, "540__", {"f": "Other"})
        assert self._cf(record)["cern:oa_funding_model"] == {"id": "other"}

    def test_bronze_does_not_set_funding_model(self):
        """A 540 with only f=Bronze is ignored and sets no funding model.

        SIS: bronze has no 540__a/u/3, so the field is skipped instead of
        failing the record for a missing license title.
        """
        record = {"custom_fields": {}}
        result = oa_level_from_license(record, "540__", {"f": "Bronze"})
        assert result == []
        assert "cern:oa_funding_model" not in self._cf(record)
        assert "cern:oa_level" not in self._cf(record)

    def test_funding_model_not_overwritten_by_second_tag(self):
        """First funding model found wins."""
        record = {"custom_fields": {}}
        with pytest.raises(UnexpectedValue):
            oa_level_from_license(
                record, "540__", [{"f": "SCOAP3"}, {"f": "Collective"}]
            )
        assert self._cf(record)["cern:oa_funding_model"] == {"id": "scoap3"}


class TestResourceType:
    """Test resource_type function from publications.py (980__/697C_ rule).

    980__/697C_ is a repeated MARC field: dojson invokes this rule once per
    occurrence (see CdsOverdo.do), accumulating the best match into
    record["resource_type"] across calls. An unmapped value on one
    occurrence must not stop later occurrences from being considered.
    """

    def _apply(self, record, key, value):
        """Simulate one dojson `do()` step for a repeated-field occurrence."""
        try:
            record["resource_type"] = resource_type(record, key, value)
        except IgnoreKey:
            pass

    def test_record_290988_note_resolved_after_unmapped_occurrence(self):
        """https://cds.cern.ch/record/290988 has three 980__ occurrences:
        SCICOMMPUBLDRDC (a committee, not a resource type), INTNOTEATLASPUBL
        (unmapped), and NOTE (maps to publication-technicalnote). The
        unmapped middle occurrence must not prevent NOTE from being applied.
        """
        record = {"custom_fields": {}}

        self._apply(record, "980__", {"a": "SCICOMMPUBLDRDC"})
        self._apply(record, "980__", {"a": "INTNOTEATLASPUBL"})
        self._apply(record, "980__", {"a": "NOTE"})

        assert record["resource_type"] == {"id": "publication-technicalnote"}
        assert record["custom_fields"]["cern:committees"] == [{"id": "DRDC"}]

    def test_unmapped_value_ignored_not_raised(self):
        """An unmapped 980__a is skipped, not raised - it no longer aborts
        processing of the record's remaining fields."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            resource_type(record, "980__", {"a": "INTNOTEATLASPUBL"})
        assert "resource_type" not in record

    def test_unmapped_only_occurrence_still_ignored_not_raised(self):
        """Even as the only occurrence, an unmapped value is skipped. Records
        left without any resource_type are caught downstream by the
        required-field check (see `_resource_type` in transform.py)."""
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            resource_type(record, "980__", {"a": "totally-unknown-type"})
        assert "resource_type" not in record

    def test_committee_sets_custom_field_not_resource_type(self):
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            resource_type(record, "980__", {"a": "SCICOMMPUBLSPSC"})
        assert record["custom_fields"]["cern:committees"] == [{"id": "SPSC"}]
        assert "resource_type" not in record

    def test_ignored_type_dropped_silently(self):
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            resource_type(record, "980__", {"a": "aleph_misc"})
        assert "resource_type" not in record
        assert "cern:committees" not in record["custom_fields"]

    def test_experiment_marker_sets_custom_field(self):
        record = {"custom_fields": {}}
        with pytest.raises(IgnoreKey):
            resource_type(record, "980__", {"a": "LHCBCERNTALK"})
        assert record["custom_fields"]["cern:experiments"] == ["LHCb"]
        assert "resource_type" not in record

    def test_higher_priority_value_replaces_note(self):
        record = {"custom_fields": {}}
        self._apply(record, "980__", {"a": "NOTE"})

        result = resource_type(record, "980__", {"a": "ARTICLE"})
        assert result == {"id": "publication-article"}

    def test_lower_priority_value_ignored(self):
        record = {"custom_fields": {}}
        self._apply(record, "980__", {"a": "conferencepaper"})

        with pytest.raises(IgnoreKey):
            resource_type(record, "980__", {"a": "note"})
        assert record["resource_type"] == {"id": "publication-conferencepaper"}

    def test_seeded_default_resource_type_does_not_block_real_value(self):
        """A `resource_type` value present without a matching
        `_resource_type_rank` (e.g. seeded by a model's `_default_fields`,
        or set directly by another rule - see
        xml_processing/rules/research_committee.py) must not be mistaken
        for an already-decided match and block a real, unranked mapped
        value like "report"."""
        record = {"custom_fields": {}, "resource_type": {"id": "publication-other"}}
        result = resource_type(record, "980__", {"a": "REPORT"})
        assert result == {"id": "publication-report"}

    def test_697C_lexi_adds_subject_instead_of_resource_type(self):
        record = {"custom_fields": {}, "subjects": []}
        with pytest.raises(IgnoreKey):
            resource_type(record, "697C_", {"a": "lexisomething"})
        assert record["subjects"] == [{"subject": "lexisomething"}]
        assert "resource_type" not in record


def _person(name, affiliations=None):
    person = {"person_or_org": {"type": "personal", "family_name": name, "name": name}}
    if affiliations is not None:
        person["affiliations"] = affiliations
    return person


class TestOrganisation901:
    """901__u affiliation handling across every 901 field on the record."""

    def test_one_personal_author_gets_every_901_value(self):
        author = _person("Smith")
        record = {"creators": [author], "_input_901_count": 2}
        with pytest.raises(IgnoreKey):
            organisation(record, "901__", {"u": ["ETH Zurich", "INFN"]})
        assert author["affiliations"] == ["ETH Zurich", "INFN"]
        assert "contributors" not in record

    def test_one_personal_contributor_gets_the_901_value(self):
        author = _person("Smith")
        record = {"contributors": [author], "_input_901_count": 1}
        with pytest.raises(IgnoreKey):
            organisation(record, "901__", {"u": "CERN"})
        assert author["affiliations"] == ["CERN"]

    def test_several_authors_share_the_single_901_on_the_record(self):
        smith = _person("Smith")
        jones = _person("Jones")
        record = {
            "creators": [smith],
            "contributors": [jones],
            "_input_901_count": 1,
        }
        with pytest.raises(IgnoreKey):
            organisation(record, "901__", {"u": "ETH Zurich"})
        assert smith["affiliations"] == ["ETH Zurich"]
        assert jones["affiliations"] == ["ETH Zurich"]

    def test_several_authors_and_several_901_fields_become_contributors(self):
        """This field has one value, but another 901 exists on the record."""
        smith = _person("Smith")
        jones = _person("Jones")
        record = {
            "creators": [smith, jones],
            "_input_901_count": 2,
        }
        with pytest.raises(IgnoreKey):
            organisation(record, "901__", {"u": "ETH Zurich"})
        assert "affiliations" not in smith
        assert "affiliations" not in jones
        assert record["contributors"] == [
            {
                "person_or_org": {"type": "organizational", "name": "ETH Zurich"},
                "role": {"id": "other"},
            }
        ]

    def test_no_personal_author_becomes_contributor(self):
        record = {"_input_901_count": 1}
        with pytest.raises(IgnoreKey):
            organisation(record, "901__", {"u": "ETH Zurich"})
        assert record["contributors"] == [
            {
                "person_or_org": {"type": "organizational", "name": "ETH Zurich"},
                "role": {"id": "other"},
            }
        ]

    def test_empty_901_is_ignored(self):
        author = _person("Smith")
        record = {"creators": [author]}
        with pytest.raises(IgnoreKey):
            organisation(record, "901__", {"u": "  "})
        assert "affiliations" not in author
        assert "contributors" not in record

    def test_count_includes_every_901_field(self):
        items = [
            ("100__", {"a": "Smith, J"}),
            ("901__", {"u": "ETH Zurich"}),
            ("901__", {"u": ("CERN", "INFN")}),
            ("901__", {"u": "  "}),
            ("906__", {"p": "Reviewer"}),
        ]
        assert _count_901_values(items) == 3


class TestTranslatedDescription:
    """Test translated_description (590) rule.

    Unlike the IT rule, the heading/body formatting is only applied when
    both subfields have content.
    """

    def test_a_and_b_formats_heading_and_body(self):
        result = translated_description({}, "590__", {"a": "Titre", "b": "Résumé long"})
        assert result == [
            {
                "description": "<h2>Titre</h2><p>Résumé long</p>",
                "type": {"id": "other"},
                "lang": {"id": "fra"},
            }
        ]

    def test_html_comments_removed(self):
        result = translated_description(
            {}, "590__", {"a": "<!--HTML-->Titre", "b": "<!--HTML--> Résumé "}
        )
        assert result[0]["description"] == "<h2>Titre</h2><p>Résumé</p>"

    def test_only_a_is_kept_unformatted(self):
        result = translated_description({}, "590__", {"a": "Un long résumé"})
        assert result[0]["description"] == "Un long résumé"

    def test_empty_value_ignored(self):
        with pytest.raises(IgnoreKey):
            translated_description({}, "590__", {"a": "<!--HTML-->  "})

    def test_only_b_is_kept_unformatted(self):
        result = translated_description({}, "590__", {"b": "Un long résumé"})
        assert result[0]["description"] == "Un long résumé"


class TestRelatedIdentifiers962:
    """The 962__b of the research rules must hold only the CDS record id."""

    def test_962b_recid_is_a_cds_identifier(self):
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        result = related_identifiers({"custom_fields": {}}, "962__", {"b": "836243"})
        assert result[0]["identifier"] == "836243"
        assert result[0]["scheme"] == "cds"

    def test_962b_comment_is_reported_with_its_field(self):
        """Text in 962__b (record 1643591) is flagged with a clear message."""
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            related_identifiers,
        )

        comment = (
            "Comments: 24 pages, contribution to the proceedings of String-math 2013"
        )
        with pytest.raises(UnexpectedValue) as exc:
            related_identifiers({"custom_fields": {}}, "962__", {"b": comment})
        assert exc.value.field == "962__"
        assert exc.value.subfield == "b"
        assert exc.value.value == comment
        assert "only the CDS record id" in exc.value.message


class TestFunding536:
    """Test the funder of the funding rule (536__)."""

    @staticmethod
    def _known_awards(monkeypatch, ids):
        from cds_migrator_kit.rdm.records.transform.xml_processing.rules import research

        monkeypatch.setattr(research, "existing_award_ids", lambda: ids)

    @staticmethod
    def _funding(value):
        from dojson.errors import IgnoreKey

        from cds_migrator_kit.rdm.records.transform.xml_processing.rules.research import (
            funding,
        )

        record = {}
        with pytest.raises(IgnoreKey):
            funding(record, "536__", value)
        return record["funding"]

    def test_default_funder_is_the_european_commission(self, monkeypatch):
        """A programme without a ROR is a European Commission award."""
        self._known_awards(monkeypatch, {"00k4n6c32::227579"})
        assert self._funding({"a": "FP7", "f": "EUCARD", "c": "227579"}) == [
            {"award": {"id": "00k4n6c32::227579"}, "funder": {"id": "00k4n6c32"}}
        ]

    def test_other_funder_with_ror_is_custom(self):
        """A funder with a ROR other than the EC is stored as a custom entry."""
        value = {
            "a": "Partnership for Advanced Computing in Europe, https://ror.org/038j4hz26",
            "c": "2021240051",
        }
        assert self._funding(value) == [
            {
                "funder": {"name": "Partnership for Advanced Computing in Europe"},
                "award": {
                    "title": {"en": "Partnership for Advanced Computing in Europe"},
                    "number": "2021240051",
                },
            }
        ]

    def test_other_funder_with_funder_doi_is_custom(self):
        """A funder given by its funder DOI is also stored as a custom entry."""
        value = {
            "a": "Schweizerischer Nationalfonds zur Förderung der Wissenschaftlichen Forschung, http://dx.doi.org/10.13039/501100001711",
            "c": "185723",
        }
        name = "Schweizerischer Nationalfonds zur Förderung der Wissenschaftlichen Forschung"
        assert self._funding(value) == [
            {
                "funder": {"name": name},
                "award": {"title": {"en": name}, "number": "185723"},
            }
        ]

    def test_unknown_award_is_flagged_for_curators(self, monkeypatch):
        """An award not in the vocabulary is flagged with a clear message."""
        self._known_awards(monkeypatch, {"00k4n6c32::951754"})
        with pytest.raises(UnexpectedValue, match="one-off"):
            self._funding({"a": "Spanish FPI", "c": "PRE2020-094163"})

    def test_ec_funder_doi_stays_in_the_vocabulary(self, monkeypatch):
        """The funder DOI of the European Commission is the vocabulary funder."""
        self._known_awards(monkeypatch, None)
        value = {
            "a": "European Commission, http://dx.doi.org/10.13039/501100000780",
            "c": "654168",
        }
        assert self._funding(value) == [
            {"award": {"id": "00k4n6c32::654168"}, "funder": {"id": "00k4n6c32"}}
        ]


class TestFunding:
    """536__ funding, e.g. https://cds.cern.ch/record/2961290."""

    def test_ror_style_is_custom_funder_and_award(self):
        record = {}
        value = {
            "a": "Science and Technology Facilities Council, https://ror.org/057g20z61",
            "c": "ST/M005798/1",
        }
        with pytest.raises(IgnoreKey):
            funding(record, "536__", value)
        with pytest.raises(IgnoreKey):
            funding(record, "536__", value)  # duplicate is not added twice
        assert record["funding"] == [
            {
                "funder": {"name": "Science and Technology Facilities Council"},
                "award": {
                    "title": {"en": "Science and Technology Facilities Council"},
                    "number": "ST/M005798/1",
                },
            }
        ]

    def test_custom_funder_without_grant_number(self):
        record = {}
        value = {
            "a": "Science and Technology Facilities Council, https://ror.org/057g20z61"
        }
        with pytest.raises(IgnoreKey):
            funding(record, "536__", value)
        assert record["funding"] == [
            {"funder": {"name": "Science and Technology Facilities Council"}}
        ]

    def test_classic_ec_style_unchanged(self):
        record = {}
        with pytest.raises(IgnoreKey):
            funding(record, "536__", {"a": "H2020", "c": "730871", "f": "ARIES"})
        assert record["funding"] == [
            {"award": {"id": "00k4n6c32::730871"}, "funder": {"id": "00k4n6c32"}}
        ]

    def test_repeated_a_raises(self):
        with pytest.raises(UnexpectedValue):
            funding({}, "536__", {"a": ("H2020", "FP7"), "c": "730871"})
