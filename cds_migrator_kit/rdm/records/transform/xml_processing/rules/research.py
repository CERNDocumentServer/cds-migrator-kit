"""CDS-RDM research migration rules."""

import re
from datetime import datetime

from dateutil.parser import ParserError, parse
from dojson.errors import IgnoreKey
from dojson.utils import force_list
from edtf import EDTFParseException, parse_edtf, text_to_edtf
from idutils.normalizers import normalize_isbn, normalize_issn
from isbnlib import NotValidISBNError

from cds_migrator_kit.errors import (
    ManualImportRequired,
    RecordFlaggedCuration,
    UnexpectedValue,
)
from cds_migrator_kit.transform.xml_processing.quality.decorators import (
    filter_list_values,
    for_each_value,
    require,
    strip_output,
)
from cds_migrator_kit.transform.xml_processing.quality.parsers import StringValue
from cds_migrator_kit.transform.xml_processing.rules.base import (
    extract_contributor_names,
)

from ...config import is_correction_material, udc_pattern
from ...models.base_publication_record import rdm_base_publication_model as model
from .base import licenses as _base_licenses
from .base import normalize, validate_cds_recid


@model.over("isbns", "^020__", override_tag=True)
def isbn(self, key, value):
    """Translates ISBN identifiers into related_identifiers only."""
    _isbn = StringValue(value.get("a", "")).parse()
    _isbn_u = StringValue(value.get("u", "")).parse()

    _isbn = _isbn or _isbn_u
    if _isbn:
        try:
            _isbn = normalize_isbn(_isbn)

        except NotValidISBNError as e:
            raise UnexpectedValue("Not a valid ISBN.", field=key, value=value)

        # Keep ISBNs in related_identifiers only (not imprint).
        new_id = {
            "identifier": _isbn,
            "scheme": "isbn",
            "relation_type": {"id": "isvariantformof"},
            "resource_type": {"id": "publication-book"},
        }
        ids = self.get("related_identifiers", [])

        if new_id not in ids:
            ids.append(new_id)
        self["related_identifiers"] = ids
    raise IgnoreKey("isbns")


@model.over("related_identifiers", "(^022__)")
@for_each_value
def issn(self, key, value):
    """Translates ISSN identifiers."""
    _issn = StringValue(value.get("a", "")).parse()
    if _issn:
        try:
            _issn = normalize_issn(_issn)
        except NotValidISBNError as e:
            raise UnexpectedValue("Not a valid ISSN.", field=key, value=value)

        ids = self.get("identifiers", [])

        new_id = {
            "identifier": _issn,
            "scheme": "issn",
            "relation_type": {"id": "ispublishedin"},
        }
        if new_id not in ids:
            return new_id
    raise IgnoreKey("related_identifiers")


@model.over("subjects", "(^080__)")
@for_each_value
def udc(self, key, value):
    """Check 080 field. Drop UDC."""
    val_a = value.get("a")
    if val_a and re.findall(udc_pattern, val_a):
        raise IgnoreKey("identifiers")
    raise UnexpectedValue(
        "UDC format check failed.", field=key, subfield="a", value=value
    )


@model.over("creators", "(^110__)")
@for_each_value
def corpo_author(self, key, value):
    """Translates corporate author."""
    author = value.get("a", "").strip()
    if not author:
        raise UnexpectedValue(subfield="a", value=value, field=key)
    author = {"person_or_org": {"type": "organizational", "name": author}}
    if author not in self.get("creators", []):
        return author
    raise IgnoreKey("creators")


@model.over("imprint_info", "(^250__)")
@for_each_value
@require(["a"])
def imprint(self, key, value):
    """Translates additional description."""
    _custom_fields = self.setdefault("custom_fields", {})
    imprint = _custom_fields.setdefault("imprint:imprint", {})
    imprint["edition"] = StringValue(value.get("a")).parse()
    raise IgnoreKey("imprint_info")


@model.over("publication_date", "(^260__)", override=True)
def imprint_info(self, key, value):
    """Translates imprint - WARNING - also publisher and publication_date.

    In case of summer student notes this field contains only date
    but it needs to be reimplemented for the base set of rules -
    it will contain also imprint place
    """
    _custom_fields = self.get("custom_fields", {})
    imprint = _custom_fields.get("imprint:imprint", {})

    publication_date_str = value.get("c")
    _publisher = value.get("b")
    place = value.get("a")
    if _publisher and not self.get("publisher"):
        self["publisher"] = _publisher
    if place:
        place = place.rstrip(".")
        imprint["place"] = place
    self["custom_fields"]["imprint:imprint"] = imprint
    if publication_date_str:
        try:
            publication_date = normalize(publication_date_str)
            return publication_date
        except (ParserError, TypeError) as e:
            raise UnexpectedValue(
                field=key,
                value=value,
                message=f"Can't parse provided publication date. Value: {publication_date_str}",
            )
    raise IgnoreKey("publication_date")


@model.over("internal_notes", "(^500__)")
def internal_notes(self, key, value):
    # TODO change to normal notes
    """Translates internal_notes field."""
    internal_notes = self.get("internal_notes", [])
    note = value.get("a")
    if note:
        internal_notes.append({"note": note})
    return internal_notes


@model.over("additional_descriptions", "^691__")
@for_each_value
@require(["a"])
def abbreviation(self, key, value):
    """Translates 691__a abbreviation into an additional description."""
    description_text = value.get("a")
    if not description_text:
        raise IgnoreKey("additional_descriptions")
    return {
        "description": f"Abbreviation: {description_text}",
        "type": {
            "id": "other",
        },
    }


# the ROR and the funder DOI of the European Commission
EC_FUNDER_IDENTIFIERS = {"00k4n6c32", "10.13039/501100000780"}


_award_ids = None


def existing_award_ids():
    """The ids of the awards vocabulary of the instance (cached).

    Returns None when it cannot be read (no database): the awards are then not
    validated.
    """
    global _award_ids
    if _award_ids is None:
        from flask import has_app_context
        from invenio_db import db
        from sqlalchemy import text

        if not has_app_context():
            return None
        try:
            rows = db.session.execute(text("select pid from award_metadata")).fetchall()
        except Exception:
            db.session.rollback()
            return None
        _award_ids = {row[0] for row in rows} or None
    return _award_ids


@model.over("funding", "(^536__)")
def funding(self, key, value):
    """Translates funding information."""
    _custom_fields = self.get("custom_fields", {})
    programme = value.get("a")
    _access_info = value.get("r", "").strip().lower()
    if _access_info and _access_info not in ["openaccess", "open access"]:
        raise ManualImportRequired(
            "Open access field detected", field=key, value=value, priority="critical"
        )
    if _access_info and _access_info not in ["openaccess", "open access"]:
        raise UnexpectedValue(
            "Access information has unexpected value", field=key, value=value
        )
    if programme is not None and not isinstance(programme, str):
        raise UnexpectedValue(
            "Multiple programmes must be in separate tag", field=key, value=value
        )
    awards = self.get("funding", [])
    # "$a <Funder name>, https://ror.org/<id> $c <grant>": stored as a custom
    # funder and award, as most of these funders are not in the vocabulary
    ror_style = re.match(r"(.+?),\s*https?://ror\.org/\w+\s*$", programme or "")
    if ror_style:
        grant_number = value.get("c", "")
        if not isinstance(grant_number, str):
            raise UnexpectedValue(
                "Multiple grant numbers must be in separate tag", field=key, value=value
            )
        award = {"funder": {"name": ror_style.group(1).strip()}}
        if grant_number.strip():
            award["award"] = {"number": grant_number.strip()}
        if award not in awards:
            awards.append(award)
        self["funding"] = awards
    elif programme and "f" in value or "c" in value:
        # this one is reliable, I checked the DB
        try:
            _funding = value.get("f", "").strip().lower()
            _grant_number = value.get("c", "").strip().lower()
        except AttributeError as e:
            raise UnexpectedValue(
                "Multiple grant numbers must be in separate tag", field=key, value=value
            )
        # the funder is the European Commission unless 536__a names another one
        # by a link to its ROR or its funder DOI, e.g. "Partnership for Advanced
        # Computing in Europe, https://ror.org/038j4hz26" or "Schweizerischer
        # Nationalfonds ..., http://dx.doi.org/10.13039/501100001711". Such a
        # funder is not in our vocabulary, so it is stored as a custom funding
        # entry (values given directly).
        funder_link = re.search(
            r"[,\s]*https?://\S*?(?:ror\.org/([0-9a-z]{9})|(10\.13039/\d+))\S*",
            programme or "",
            re.IGNORECASE,
        )
        funder_identifier = (
            funder_link and (funder_link.group(1) or funder_link.group(2)).lower()
        )
        if funder_identifier and funder_identifier not in EC_FUNDER_IDENTIFIERS:
            funder_name = (programme[: funder_link.start()]).strip(" ,")
            award = {
                "funder": {"name": funder_name},
                "award": {
                    "title": {"en": _funding or funder_name},
                    "number": _grant_number,
                },
            }
        else:
            award = {
                "award": {"id": f"00k4n6c32::{_grant_number}"},
                "funder": {"id": "00k4n6c32"},
            }
            known_awards = existing_award_ids()
            if known_awards is not None and award["award"]["id"] not in known_awards:
                # without this the record would fail at the load stage
                raise UnexpectedValue(
                    message=(
                        f"Funding '{programme}' with the grant number "
                        f"'{value.get('c')}' is not in the CDS awards (it is read "
                        "as a European Commission award). Please consider whether "
                        "adding this funder/award makes sense in the CERN context, "
                        "or whether it should be added as a custom (one-off) value "
                        "for this record only."
                    ),
                    field=key,
                    subfield="c",
                    value=value,
                )
        if award not in awards:
            awards.append(award)
        self["funding"] = awards
    else:
        raise UnexpectedValue("Unexpected grant value", field=key, value=value)
    raise IgnoreKey("funding")


@model.over("_approval", "(^591__)", override=True)
def status(self, key, value):
    """Translates status fields."""
    val_a = value.get("a", "").lower().strip()
    val_b = value.get("b", "").lower().strip()

    self.setdefault("request_data", {})

    values = {val_a, val_b}
    known = {"draft", "approved", "not approved", ""}

    if values & known:
        self["request_data"]["status"] = (
            "rejected" if "not approved" in values else "accepted"
        )
    else:
        raise UnexpectedValue("Unexpected status value", field=key, value=value)

    raise IgnoreKey("_approval")


class _WithReplacedValues:
    """Read-only view of a MARC field with some subfield values replaced."""

    def __init__(self, field, replaced):
        self._field = field
        self._replaced = replaced

    def get(self, key, default=None):
        """Value of the subfield."""
        if key in self._replaced:
            self._field.get(key)  # keeps the subfield marked as read
            return self._replaced[key]
        return self._field.get(key, default)

    def __getitem__(self, key):
        """Value of the subfield."""
        if key in self._replaced:
            return self._replaced[key]
        return self._field[key]

    def __contains__(self, key):
        return key in self._field

    def __repr__(self):
        return repr(self._field)


@model.over("custom_fields", "(^773__)")
def journal(self, key, value):
    """Translates journal fields."""
    _custom_fields = self.get("custom_fields", {})
    journal_fields = _custom_fields.get("journal:journal", {})

    # A subfield repeated in one 773 (dojson returns a tuple). Identical copies
    # carry the same information and are reduced to one value, different values
    # are ambiguous and flagged for the curators in plain words.
    replaced = {}
    for subfield, label in (
        ("p", "journal title"),
        ("v", "volume"),
        ("n", "issue"),
        ("y", "year"),
    ):
        repeated = value.get(subfield)
        if isinstance(repeated, (list, tuple)):
            distinct = list(dict.fromkeys(str(v).strip() for v in repeated))
            if len(distinct) > 1:
                raise UnexpectedValue(
                    f"The {label} is given more than once with different values "
                    f"({', '.join(distinct)}) in the same 773 field. "
                    f"Please keep only the correct one in 773__{subfield}.",
                    subfield=subfield,
                    field=key,
                    value=value,
                )
            replaced[subfield] = distinct[0]

    if replaced:
        # the parsed record is read-only, so the reduced values are layered on top
        value = _WithReplacedValues(value, replaced)

    year = StringValue(value.get("y", "")).parse()
    conference_url = StringValue(value.get("u", "")).parse()

    if "z" in value:
        try:
            normalized_isbn = normalize_isbn(value.get("z"))
        except (NotValidISBNError, TypeError):
            raise UnexpectedValue("Invalid ISBN in 773__z", field=key, value=value)
        if not normalized_isbn:
            raise UnexpectedValue("Invalid ISBN in 773__z", field=key, value=value)
        isbn_related_id = {
            "identifier": normalized_isbn,
            "scheme": "isbn",
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-book"},
        }
        related_ids = self.get("related_identifiers", [])
        if isbn_related_id not in related_ids:
            related_ids.append(isbn_related_id)
        self["related_identifiers"] = related_ids

    # 773__m qualifies the journal reference (e.g. the main publication or an
    # erratum). Per the curators' decision, the erratum linking is handled
    # entirely at the DOI level (0247_ $q -> related identifier with
    # "issupplementedby"), so this note carries no extra information and is
    # ignored. Any other value is surfaced for curation.
    is_correction = False
    if "m" in value:
        m_values = value.get("m")
        if not isinstance(m_values, (list, tuple)):
            m_values = (m_values,)
        is_correction = True
        for m_value in m_values:
            parsed = StringValue(m_value).parse().lower()
            if parsed != "publication" and not is_correction_material(parsed):
                raise UnexpectedValue(
                    "Unexpected 773__m value. Record requires manual curation.",
                    subfield="m",
                    field=key,
                    value=value,
                )
            if not is_correction_material(parsed):
                is_correction = False

    # A repeated 773__c (dojson returns a tuple) is ambiguous page/session data
    # that can't be reduced to a single value - flag for manual curation instead
    # of crashing on the tuple when it is parsed downstream.
    if isinstance(value.get("c"), (list, tuple)):
        raise UnexpectedValue(
            "Multiple 773__c values. Record requires manual curation.",
            subfield="c",
            field=key,
            value=value,
        )

    # p/n/v are journal-specific; c alone with w is a conference proceedings artid
    is_journal = any(f in value for f in ["p", "n", "v"])
    is_journal_year = any(f in value for f in ["p", "n", "v", "c"])

    conference_cnum = value.get("w", "")
    conference_acronym = value.get("q", "")
    meetings = _custom_fields.get("meeting:meeting", [])
    if conference_cnum or conference_acronym:
        session = StringValue(value.get("c", "")).parse()
        new_meeting = {}
        identifiers = []
        if conference_url:
            identifiers.append({"scheme": "URL", "identifier": conference_url})
        if conference_cnum:
            # Some old records have slashes instead of hyphens in the INSPIRE conference cnum
            conference_cnum = conference_cnum.replace("/", "-")
            identifiers.append({"scheme": "inspire", "identifier": conference_cnum})
        if identifiers:
            new_meeting["identifiers"] = identifiers
        if conference_acronym:
            new_meeting["acronym"] = conference_acronym
        if session:
            new_meeting["session"] = session
        meetings.append(new_meeting)
        _custom_fields["meeting:meeting"] = meetings
    # it's not a meeting or journal, save the c value to check with 962__k
    elif not is_journal and value.get("c"):
        # if journal_fields are already set(multiple 773) raise an error
        if journal_fields:
            raise UnexpectedValue("Journal fields already set", field=key, value=value)
        journal_fields["pages"] = StringValue(value.get("c", "")).parse()

    pub_date = self.get("publication_date") or self.get("preprint_date")
    # if we only have 773 in the record and no other journal fields,
    # it is not journal date
    if not is_journal_year and "y" in value:
        if not pub_date:
            self["publication_date"] = year
        # Check if the pub date and year match as raw strings; if not, check if the year part of the pub date matches the conference year
        elif pub_date != year:
            parsed_pub_date = parse(pub_date, default=datetime(1, 1, 1), dayfirst=True)
            if parsed_pub_date.year != int(year):
                raise UnexpectedValue(
                    "Publication date mismatch", field=key, value=value
                )

    # Only populate journal fields from a journal 773 (has p/n/v).
    # A 773 with only 'c'+'w' is a conference proceedings reference and must
    # not overwrite journal data extracted from the sibling journal 773.
    # Two journal-like 773s would otherwise silently overwrite title/volume/pages;
    # flag those for curation. An erratum (addendum, corrigendum) 773 is not
    # a second publication, so it must not raise or overwrite the journal.
    # The subfields are still read: dojson reports any unread subfield as a
    # missing rule (LossyConversion).
    if is_journal:
        title = StringValue(value.get("p", "")).parse()
        issue = StringValue(value.get("n", "")).parse()
        volume = StringValue(value.get("v", "")).parse()
        pages = StringValue(value.get("c", "")).parse()
        journal_already_set = any(
            field in journal_fields for field in ("title", "issue", "volume")
        )
        if journal_already_set and not is_correction:
            raise UnexpectedValue(
                "Multiple journal 773 fields. Record requires manual curation.",
                field=key,
                value=value,
            )
        if not journal_already_set:
            journal_fields["title"] = title
            journal_fields["issue"] = issue
            journal_fields["volume"] = volume
            journal_fields["pages"] = pages
    _custom_fields["journal:journal"] = journal_fields
    return _custom_fields


@model.over("custom_fields", "(^111__)|(^711__)", override_tag=True)
def meeting(self, key, value):
    """Translates meeting name entries (111__, 711__) into meeting:meeting.

    111__a -> title, 111__c -> place, 111__g -> acronym. 111__d -> dates; if
    missing, fall back to 111__9 (parsed as YYYYMMDD), then to 111__f (a bare
    year). 711__a -> title, but only if no meeting entry with that title
    already exists (711 is an added entry, often duplicating the 111
    conference name).
    """
    _custom_fields = self.get("custom_fields", {})
    meetings = _custom_fields.get("meeting:meeting", [])

    if key.startswith("111"):
        title = StringValue(value.get("a", "")).parse()
        place = StringValue(value.get("c", "")).parse()
        date_recon = StringValue(value.get("9", "")).parse()
        if date_recon:
            try:
                date_recon = datetime.strptime(date_recon, "%Y%m%d").strftime(
                    "%Y-%m-%d"
                )
            except ValueError:
                raise UnexpectedValue(
                    "Can't parse meeting date (111__9)",
                    field=key,
                    subfield="9",
                    value=value,
                )
        date_year = StringValue(value.get("f", "")).parse()
        dates = StringValue(value.get("d", "")).parse() or date_recon or date_year
        acronym = StringValue(value.get("g", "")).parse()

        new_meeting = {}
        if title:
            new_meeting["title"] = title
        if place:
            new_meeting["place"] = place
        if dates:
            new_meeting["dates"] = dates
        if acronym:
            new_meeting["acronym"] = acronym
        if new_meeting:
            meetings.append(new_meeting)
    else:
        title = StringValue(value.get("a", "")).parse()
        if title and not any(m.get("title") == title for m in meetings):
            meetings.append({"title": title})

    if meetings:
        _custom_fields["meeting:meeting"] = meetings
    self["custom_fields"] = _custom_fields
    raise IgnoreKey("custom_fields")


# 540__ is fully handled by the base licenses rule (OA funding model included).


@model.over("internal_notes", "^562__")
@for_each_value
def internal_notes(self, key, value):
    """Translate internal notes."""
    note = value.get("c", "")
    return {"note": note}


@model.over("contributors", "^901__")
@for_each_value
def organisation(self, key, value):
    """Translate a 901__u affiliation."""
    personal_authors = [
        person
        for group in (self.get("creators", []), self.get("contributors", []))
        for person in group
        if isinstance(person, dict)
        and (person.get("person_or_org") or {}).get("type") == "personal"
    ]
    affiliations = []
    for item in force_list(value.get("u", "")):
        item_parsed = StringValue(item).parse().strip()
        if item and item_parsed and item_parsed not in affiliations:
            affiliations.append(item_parsed)
    if not affiliations:
        raise IgnoreKey("contributors")

    # One personal author takes every 901 value, ahead of the other cases.
    # ``_input_901_count`` is every 901__u on the record, not just this field.
    record_901_count = self.get("_input_901_count", len(affiliations))
    if len(personal_authors) == 1:
        targets = personal_authors
    elif len(personal_authors) > 1 and record_901_count == 1:
        targets = personal_authors
    else:
        contributors = self.setdefault("contributors", [])
        for affiliation in affiliations:
            contributor = {
                "person_or_org": {"type": "organizational", "name": affiliation},
                "role": {"id": "other"},
            }
            if contributor not in contributors:
                contributors.append(contributor)
        raise IgnoreKey("contributors")

    for person in targets:
        person_affiliations = person.setdefault("affiliations", [])
        for affiliation in affiliations:
            if affiliation not in person_affiliations:
                person_affiliations.append(affiliation)
    raise IgnoreKey("contributors")


@model.over("request_reviewers", "^906__", override=True)
@for_each_value
def request_reviewers(self, key, value):
    """Translates request reviewers."""
    name = StringValue(value.get("p", "")).parse().strip()
    email = StringValue(value.get("m", "")).parse().strip()

    if email:
        reviewer = email
    else:
        if "," in name:
            last, first = (part.strip() for part in name.split(",", 1))
        else:
            last, first = name, ""

        reviewer = " ".join(part for part in (first, last) if part)

    if reviewer:
        # resolving a name/email to an actual user account requires a DB
        # lookup, which dojson rules must not do - RecordRequest
        # (transform/entities/request.py) resolves these into
        # request_data["reviewers"] later, once transform() runs.
        request_data = self.setdefault("request_data", {})
        reviewer_names = request_data.setdefault("reviewer_names", [])
        reviewer_names.append(reviewer)

    raise IgnoreKey("request_reviewers")


@model.over("dates", "^925__")
@for_each_value
def date(self, key, value):
    """Translates dates."""
    dates = self.get("dates", [])
    valid = value.get("a")
    if valid:
        date = {
            "date": valid,
            "type": {"id": "submitted"},
        }
        dates.append(date)
    withdrawn = value.get("b", "")
    if withdrawn and "9999" not in withdrawn:
        date = {"date": withdrawn, "type": {"id": "other"}, "description": "completed"}
        dates.append(date)
    self["dates"] = dates
    raise IgnoreKey("dates")


@model.over("dates", "^583__")
@for_each_value
def deadline_date(self, key, value):
    """Translates deadline date."""
    dates = self.get("dates", [])
    action_note = value.get("z", "")
    if action_note and action_note.strip().upper() != "UNKNOWN":
        raise UnexpectedValue("Unexpected value in 583__z", field=key, value=value)
    deadline = value.get("c", "")
    if deadline and deadline.strip().upper() != "UNKNOWN":
        try:
            deadline = normalize(deadline)
        except (ParserError, TypeError) as e:
            raise UnexpectedValue(
                field=key,
                value=value,
                message=f"Can't parse provided deadline date. Value: {deadline}",
            )
        dates.append(
            {
                "date": deadline,
                "type": {"id": "other"},
                "description": "Deadline date",
            }
        )
    self["dates"] = dates
    raise IgnoreKey("dates")


@model.over("related_identifiers", "(^962__)|(^518__)")
@for_each_value
def related_identifiers(self, key, value):
    """Translates related identifiers and meeting date (518__r/__d)."""
    if key.startswith("518"):
        meeting_date_d = value.get("d", "").strip()
        meeting_date_r = value.get("r", "").strip()
        meeting_date = meeting_date_d or meeting_date_r
        if not meeting_date:
            raise IgnoreKey("related_identifiers")

        meetings = self.get("custom_fields", {}).get("meeting:meeting", [])
        if len(meetings) > 1:
            raise UnexpectedValue(
                "Can't determine which meeting the 518__r/d date belongs to, "
                "more than one meeting present",
                field=key,
                value=value,
            )
        try:
            meeting_date = normalize(meeting_date)
        except (ParserError, TypeError):
            if meeting_date.upper() == "CERN":
                # not a parseable date (e.g. "CERN") - ignore silently
                raise IgnoreKey("related_identifiers")
            raise UnexpectedValue("Can't parse meeting date (518__")
        # 518 is processed before 962, so the meeting entry doesn't exist yet -
        # create the first (only) meeting entry for 962 to fill in later.
        if not meetings:
            meetings.append({})
        meetings[0]["dates"] = meeting_date
        self["custom_fields"]["meeting:meeting"] = meetings
        raise IgnoreKey("related_identifiers")

    recid = value.get("b")
    if recid:
        validate_cds_recid(recid, key)
    artid = value.get("k", "")
    try:
        conference = value.get("n", "").lower().strip()
        meetings = self.get("custom_fields", {}).get("meeting:meeting", [])
        if conference and conference != "book":
            matching_meeting = next(
                (m for m in meetings if artid and m.get("session") == artid),
                None,
            )
            if matching_meeting is not None:
                matching_meeting["title"] = conference
            elif len(meetings) == 1 and "title" not in meetings[0]:
                # first meeting entry was created by 518 (dates only, no
                # session/title yet) - fill it in instead of appending a
                # duplicate entry
                meetings[0]["title"] = conference
            else:
                meetings.append({"title": conference})
        self["custom_fields"]["meeting:meeting"] = meetings
    except AttributeError:
        raise UnexpectedValue(
            "related identifiers have unexpected material format",
            field=key,
            value=value,
        )
    rel_ids = self.get("related_identifiers", [])
    res_type = "publication-conferenceproceeding"
    if value.get("n", "").lower().strip() == "book":
        res_type = "publication-book"
    new_id = {
        "identifier": recid,
        "scheme": "cds",
        "relation_type": {"id": "references"},
        "resource_type": {"id": res_type},
    }
    journal_fields = self.get("custom_fields", {}).get("journal:journal", {})
    if journal_fields:
        # check if the only field is pages and ignore the journal field if it is the same as the artid
        if len(journal_fields.keys()) == 1 and "pages" in journal_fields:
            if artid and artid == journal_fields["pages"]:
                self.get("custom_fields", {}).pop("journal:journal")

    if artid:
        artid_from_773 = (
            self.get("custom_fields", {}).get("journal:journal", {}).get("pages")
        )
        if artid_from_773 and artid_from_773 != artid:
            res_type = "publication-other"
            new_id.update({"resource_type": {"id": res_type}})

    if recid and new_id not in rel_ids:
        return new_id
    raise IgnoreKey("related_identifiers")


@model.over("resource_type", "(^980__)|(^697C_)", override=True)
def resource_type(self, key, value):
    """Translates resource_type."""
    value_a = value.get("a", "")
    value_b = value.get("b", "")

    ignore_res_types = [
        "publarda",
        "aleph_misc",
        "opal_misc",
        "l3_misc",
        "delphi_misc",
        "l3_papers",
        "delphi_papers",
        "opal_papers",
        "aleph_papers",
        "ps212_papers",
        "slintnote",
        "indico",
        "re29_papers",
        "privimxgam",
    ]

    # handles occurrences where document type should have been an experiment
    add_experiment_for = {"lhcbcerntalk": "LHCb", "lhcb_misc": "LHCb"}

    committees = {
        "scicommpubldrdc": "DRDC",
        "scicommpubleec": "EEC",
        "scicommpublemc": "EmC",
        "scicommpublisc": "ISC",
        "scicommpublisrc": "ISRC",
        "scicommpublistc": "ISTC",
        "scicommpubllepc": "LEPC",
        "scicommpublnprc": "NPRC",
        "scicommpublnsc": "NSC",
        "scicommpublphi": "PH-I",
        "scicommpublphiii": "PH-III",
        "scicommpublpsc": "PSC",
        "scicommpublpscc": "PSCC",
        "scicommpublscc": "SCC",
        "sc_and_ps_advisory_committee": "SC and PS Advisory Committee",
        "scicommpublspsc": "SPSC",
        "scicommpublspslc": "SPSLC",
        "scicommpubltcc": "TCC",
    }

    value_a = value_a.lower()
    value_b = value_b.lower()

    if (value_a in committees.keys()) or (value_b in committees):
        custom_fields = self.get("custom_fields", {})
        comm_cf = custom_fields.get("cern:committees", [])
        if value_a:
            comm_cf.append({"id": committees[value_a.lower()]})
        if value_b:
            comm_cf.append({"id": committees[value_b.lower()]})
        self["custom_fields"]["cern:committees"] = comm_cf
        raise IgnoreKey("resource_type")

    if (value_a.lower() in ignore_res_types) or (value_b in ignore_res_types):
        raise IgnoreKey("resource_type")

    if value_a in add_experiment_for.keys():
        custom_field = self.get("custom_fields", {})
        experiments = custom_field.get("cern:experiments", [])
        experiments.append(add_experiment_for[value_a])
        self["custom_fields"]["cern:experiments"] = experiments
        raise IgnoreKey("resource_type")

    # first has highest priority
    priority = {
        v: i
        for i, v in enumerate(
            [
                "conferencepaper",
                "proceedings",
                "bookchapter",
                "itcerntalk",
                "antarescerntalk",
                "slides",
                "article",
                "preprint",
                "intnotetspubl",
                "intnoteitpubl",
                "intnotealephpriv",
                "intnoteeppubl",
                "intnotehsepubl",
                "intnote",
                "note",
                "software",
            ]
        )
    }
    current = self.get("resource_type")

    # Normalize both values (lowercase if not None)
    candidates = []
    if value_a:
        candidates.append(value_a.lower())
    if value_b:
        candidates.append(value_b.lower())

    if not candidates:
        raise IgnoreKey("resource_type")  # nothing to decide on

    # Select the candidate with the highest priority (lowest rank)
    best_value = min(candidates, key=lambda v: priority.get(v, float("inf")))
    rank = priority.get(best_value, float("inf"))

    mapping = {
        "alephdraft": {"id": "publication-other"},
        "preprint": {"id": "publication-preprint"},
        "conferencepaper": {"id": "publication-conferencepaper"},
        "proceedings": {"id": "publication-conferenceproceeding"},
        "article": {"id": "publication-article"},
        "note": {"id": "publication-technicalnote"},
        "intnote": {"id": "publication-technicalnote"},
        "lcd-notes": {"id": "publication-technicalnote"},
        "privantares": {"id": "publication-technicalnote"},
        "privantaresplot": {"id": "image-plot"},
        "internalplot": {"id": "image-plot"},
        "internalnote": {"id": "publication-technicalnote"},
        "intnoteharpcdppubl": {"id": "publication-technicalnote"},
        "brochure": {"id": "publication-brochure"},
        "itcerntalk": {"id": "presentation"},
        "talk": {"id": "presentation"},
        "antarescerntalk": {"id": "presentation"},
        "slides": {"id": "presentation"},
        "peri": {"id": "publication-periodical"},
        "intnoteitpubl": {"id": "publication-technicalnote"},
        "intnotealephpriv": {"id": "publication-technicalnote"},
        "intnotetspubl": {"id": "publication-technicalnote"},
        "intnotehie-isoldepubl": {"id": "publication-note"},
        "hie-isolde-project-notes": {"id": "publication-note"},
        "technote": {"id": "publication-technicalnote"},
        "intnoteeppubl": {"id": "publication-technicalnote"},
        "intnotehsepubl": {"id": "publication-technicalnote"},
        "bookchapter": {"id": "publication-section"},
        "cnlissue": {"id": "publication-periodicalissue"},
        "cnlarticle": {"id": "publication-periodicalarticle"},
        "report": {"id": "publication-report"},
        "book": {"id": "publication-book"},
        "progress report": {"id": "publication-report"},
        "poster": {"id": "poster"},
        "software": {"id": "software"},
        "scicommpubllhcc": {"id": "publication-article"},
        "conferencenote": {"id": "publication-conferencenote"},
        "slide": {"id": "presentation"},
        "faser_papers": {"id": "publication-article"},
        "demsuppliers": {"id": "other"},
        "ship_papers": {"id": "publication-article"},
        "lhcf_papers": {"id": "publication-article"},
        "lhcf_proc": {"id": "publication-conferenceproceeding"},
        "lhcf_reports": {"id": "publication-report"},
        "conferencepapers": {"id": "publication-conferencepaper"},
        "technical note": {"id": "publication-technicalnote"},
        "minutes": {"id": "publication-meetingminutes"},
        "presentation": {"id": "presentation"},
        "moedal_internal_notes": {"id": "publication-technicalnote"},
        "moedal_notes": {"id": "publication-technicalnote"},
    }

    try:

        mapping[best_value]
    except KeyError:
        if key == "697C_" and "lexi" in value_b.lower() or "lexi" in value_a.lower():
            subjects = self.get("subjects")
            subjects.append({"subject": value_a if value_a else value_b})
            self["subjects"] = subjects
        # This function is invoked once per repeated 980__/697C_ occurrence
        # (see CdsOverdo.do), with `self["resource_type"]` accumulating the
        # best match across calls. An unmapped value here doesn't mean the
        # record has no resource type - another occurrence, processed later,
        # may still resolve to a known one, so don't abort the whole record.
        # If no occurrence ever resolves, the missing resource_type is
        # caught downstream (see `_resource_type` in transform.py).
        raise IgnoreKey("resource_type")

    # `current` may be `resource_type`'s value from an earlier 980__/697C_
    # occurrence on this same record, but it may also be a default seeded by
    # the model's `_default_fields` (e.g. ResearchCommitteeModel sets
    # resource_type to publication-other upfront) before this rule ever ran.
    # Reverse-looking up `current` in `mapping` can't tell those apart - a
    # seeded default happens to equal "alephdraft"'s mapped value, so it
    # would get treated as an already-decided, low-priority match and block
    # any later occurrence whose value isn't in `priority` (rank stays
    # `inf`, and `inf < inf` is False). Track the rank of our own previous
    # decision explicitly instead, so a seeded default never poisons this
    # comparison.
    current_rank = self.get("_resource_type_rank")

    if current and current_rank is not None:
        if rank < current_rank:
            self["_resource_type_rank"] = rank
            return mapping[best_value]
        else:
            raise IgnoreKey("resource_type")
    else:
        self["_resource_type_rank"] = rank
        return mapping[best_value]


@model.over("ep_approval", "^9031_")
@for_each_value
def ep_approval(self, key, value):
    """Translates EP approval status."""
    status = value.get("s", "").strip().lower()
    submitted_by = value.get("f", "").strip().lower()
    date = value.get("d", "").strip()
    deadline = value.get("e", "").strip()
    description = value.get("a", "").strip()
    ep_report_number = value.get("b", "").strip()
    stamp_info = value.get("g", "").strip()
    doc_type = value.get("c", "").strip()
    if status not in ["waiting", "approved", "reviewing"]:
        raise UnexpectedValue(subfield="s", field=key, value=value)
    return {
        k: v
        for k, v in {
            "status": status,
            "submitted_by": submitted_by,
            "date": date,
            "deadline": deadline,
            "description": description,
            "ep_report_number": ep_report_number,
            "stamp_info": stamp_info,
            "doc_type": doc_type,
        }.items()
        if v
    }


@model.over("contributors", "^270__")
@for_each_value
def contact_person(self, key, value):
    """Extract the contact persond details, mapping the name if it's available and the email otherwise."""
    contact_email = value.get("m")
    contact_name = value.get("p")

    if contact_name is not None:
        # The contact name takes precedence over the email
        names = extract_contributor_names(contact_name)
        return {
            "person_or_org": {"type": "personal", **names},
            "role": {"id": "contactperson"},
        }

    if contact_email is not None:
        if "@" not in contact_email:
            raise UnexpectedValue(
                "Value did not look like an email address",
                subfield="m",
                field=key,
                value=value,
            )

        return {
            "person_or_org": {
                "type": "personal",
                "name": contact_email,
                "family_name": contact_email,
            },
            "role": {"id": "contactperson"},
        }

    raise IgnoreKey("contributors")


@model.over("additional_descriptions", "(^590__)")
@for_each_value
def translated_description(self, key, value):
    """Translates translated description."""
    description_text = value.get("a", "")
    description_text_b = value.get("b", "")
    description_text = description_text.replace("<!--HTML-->", "").strip()
    description_text_b = description_text_b.replace("<!--HTML-->", "").strip()

    if description_text and description_text_b:
        # If both a and b have some text, then a is a heading and b is the body.
        description_text = f"<h2>{description_text}</h2><p>{description_text_b}</p>"
    # Fall back to b on its own, so a 590 without a is not silently dropped.
    description_text = description_text or description_text_b
    if description_text:
        _additional_description = {
            "description": description_text,
            "type": {
                "id": "other",
            },
            "lang": {"id": "fra"},
        }
        return _additional_description
    raise IgnoreKey("additional_descriptions")
