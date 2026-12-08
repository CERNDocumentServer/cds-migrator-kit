# -*- coding: utf-8 -*-
#
# Copyright (C) 2022 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""CDS-RDM migration rules module."""

import datetime
import functools
import importlib.resources
import logging
import re
from urllib.parse import ParseResult, urlparse

import yaml
from dateutil.parser import ParserError, parse
from dojson.errors import IgnoreItem, IgnoreKey
from dojson.utils import filter_values, flatten, force_list
from idutils.validators import is_arxiv, is_doi, is_handle, is_urn
from invenio_accounts.models import User

from cds_migrator_kit.errors import ManualImportRequired, UnexpectedValue
from cds_migrator_kit.rdm.migration_config import (
    RDM_RECORDS_IDENTIFIERS_SCHEMES,
    RDM_RECORDS_RELATED_IDENTIFIERS_SCHEMES,
)
from cds_migrator_kit.rdm.records.load.entities.split_entries import (
    EP_APPROVAL_REPORT_NUMBER_RE,
)
from cds_migrator_kit.rdm.records.transform.config import (
    AUTOMATIC_KEYWORD_SCHEMES,
    CONTROLLED_SUBJECTS_SCHEMES,
    EXPERIMENTS_AS_STUDIES,
    IDENTIFIERS_SCHEMES_TO_DROP,
    KEYWORD_SCHEMES_TO_DROP,
    PID_SCHEMES_TO_STORE_IN_IDENTIFIERS,
    PID_SCHEMES_TO_STORE_IN_RELATED_IDENTIFIERS,
    RECOGNISED_KEYWORD_SCHEMES,
    VALUES_AS_FACILITIES,
    is_correction_material,
    udc_pattern,
)
from cds_migrator_kit.rdm.records.transform.models.base_record import (
    rdm_base_record_model as model,
)
from cds_migrator_kit.transform.xml_processing.quality.dates import get_week_start
from cds_migrator_kit.transform.xml_processing.quality.decorators import (
    filter_list_values,
    for_each_value,
    require,
    strip_output,
)
from cds_migrator_kit.transform.xml_processing.quality.parsers import (
    StringValue,
    clean_str,
    clean_val,
)
from cds_migrator_kit.videos.weblecture_migration.transform.xml_processing.quality.identifiers import (
    get_new_indico_id,
)

cli_logger = logging.getLogger("migrator")


@model.over("legacy_recid", "^001", override=True)
def recid(self, key, value):
    """Record Identifier."""
    identifiers = self.get("identifiers", [])
    new_id = {"identifier": value, "scheme": "cds"}
    if new_id not in identifiers:
        identifiers.append(new_id)
        self["identifiers"] = identifiers
    self["recid"] = value
    return int(value)


@model.over("status_week_date", "(^916__)")
@require(["w"])
def created(self, key, value):
    """Translates created information to fields."""
    if "s" in value:
        source = clean_val("s", value, str)
        # h = human catalogued
        # n = script catalogued or via submission
        if source not in ["n", "h", "m", "r", "d"]:
            raise UnexpectedValue(subfield="s", field=key, value=source)
    date_values = value.get("w")
    if not date_values or not date_values[0]:
        return datetime.date.today().isoformat()
    if isinstance(date_values, list):
        date = min(date_values)
    elif isinstance(date_values, tuple):
        date = int(date_values[0])
    else:
        date = int(date_values)
    try:
        if date:
            if not (100000 < int(date) < 999999):
                raise UnexpectedValue("Wrong date format", field=key, subfield="w")
            year, week = str(date)[:4], str(date)[4:]
            date = get_week_start(int(year), int(week))
            if date < datetime.date.today():
                return date.isoformat()
            else:
                return datetime.date.today().isoformat()
    except ValueError:
        return datetime.date.today().isoformat()


@functools.lru_cache(maxsize=1)
def cds_controlled_subjects():
    """The CDS controlled subjects (lowercased -> canonical), from the cds-rdm vocabulary."""
    path = (
        importlib.resources.files("cds_rdm")
        / "app_data"
        / "vocabularies"
        / "subjects_cds.yaml"
    )
    with path.open() as fp:
        return {subject["id"].lower(): subject["id"] for subject in yaml.safe_load(fp)}


_license_ids = None


def existing_license_ids():
    """The ids of the licenses vocabulary of the instance (cached).

    Returns None when the vocabulary cannot be read (no database), in which case
    the licenses are not validated.
    """
    global _license_ids
    if _license_ids is None:
        from flask import has_app_context
        from invenio_db import db
        from sqlalchemy import text

        if not has_app_context():
            return None
        try:
            rows = db.session.execute(
                text(
                    "select json->>'id' from vocabularies_metadata "
                    "where json->'type'->>'id'='licenses'"
                )
            ).fetchall()
        except Exception:
            db.session.rollback()
            return None
        _license_ids = {row[0] for row in rows} or None
    return _license_ids


@model.over("subjects", "(^6931_)|(^650[12_][7_])|(^653[12_]_)|(^695__)|(^694__)")
@require(["a"])
@for_each_value
def subjects(self, key, value):
    """Translates subjects fields."""

    def validate_subject_scheme(subject_scheme, subfield, key):
        if not subject_scheme:
            return True

        is_cern_scheme = subject_scheme.lower() in CONTROLLED_SUBJECTS_SCHEMES

        is_recognised = subject_scheme.lower() in RECOGNISED_KEYWORD_SCHEMES
        is_freetext = key.startswith("653")
        is_euproject_info = subject_scheme.lower() in [
            "aida",
            "eucard",
            "eucard2",
            "aida-2020",
        ]

        if is_euproject_info:
            return "eu"
        if is_freetext:
            return True
        if not (is_cern_scheme or is_recognised):
            raise UnexpectedValue(field=key, subfield=subfield, value=subject_scheme)

    # subject
    val_a = value.get("a", "")

    if key.startswith("65027") and (val_a or value.get("b")):
        # A subject term in 65027a/b: when it is in the CDS controlled vocabulary it
        # is migrated like a 65017a (curators), any other term is flagged for review
        # (it will be corrected or moved to the keywords).
        # the scheme ($2) is read so that it is not reported as a missing rule
        value.get("2"), value.get("9")
        controlled = cds_controlled_subjects()
        terms = [
            term.strip()
            for term in (
                *(force_list(val_a) or ()),
                *(force_list(value.get("b")) or ()),
            )
            if term and term.strip()
        ]
        unknown = [term for term in terms if term.lower() not in controlled]
        if unknown:
            raise UnexpectedValue(
                message="Subject not in the CDS controlled vocabulary",
                field=key,
                subfield="a" if val_a else "b",
                value=unknown,
            )
        for term in terms:
            try:
                subjects(
                    self, "65017", {"a": controlled[term.lower()], "2": "SzGeCERN"}
                )
            except IgnoreKey:
                pass
        raise IgnoreKey("subjects")

    subfield = "2" if "2" in value else "9"
    scheme = value.get("2", "")
    if not scheme:
        scheme = value.get("9", "")

    if type(scheme) is not str:
        raise UnexpectedValue(field=key, subfield=subfield, value=value)

    if not scheme and key == "65017":
        # assume scheme
        scheme = "szgecern"
        # raise UnexpectedValue(field=key, subfield=subfield, value=scheme)

    scheme = scheme.lower()
    if scheme in KEYWORD_SCHEMES_TO_DROP:
        raise IgnoreKey("subjects")
    if scheme in AUTOMATIC_KEYWORD_SCHEMES:
        # the keyword was assigned automatically (e.g. bibclassify): keep the
        # keyword, drop the information about how it was assigned
        scheme = ""

    is_keyword_field = any(
        [key.startswith(x) for x in ["653", "693", "695", "694", "65027"]]
    )
    is_keyword = is_keyword_field or (
        key == "65017" and scheme in RECOGNISED_KEYWORD_SCHEMES
    )

    is_controlled_subject = key == "65017" and (scheme in CONTROLLED_SUBJECTS_SCHEMES)

    if type(val_a) is tuple:
        # sometimes keywords are stick in one tag, so they come out as tuple
        s_values = val_a
        _subjects = []
        for _value in s_values:
            try:
                subj = subjects(self, key, {"a": _value, subfield: scheme})
                _subjects += subj
            except IgnoreKey as e:
                # ignore the exceptions to pass to next keyword
                pass
        subjects_list = self.get("subjects", [])
        subjects_list += _subjects
        self["subjects"] = subjects_list
        raise IgnoreKey("subjects")
    else:
        subject_value = val_a.strip()
        if subject_value.lower() in ["xx", "other subjects"]:
            raise IgnoreKey("subjects")
        _subjects = self.get("subjects", [])
        # invalid schema = euproject info    scheme = scheme
        if validate_subject_scheme(scheme, subfield, key) == "eu":
            descriptions = self.get("additional_descriptions", [])
            b_sub = value.get("b")
            desc = {
                "description": f"{subject_value} ({b_sub})",
                "type": {"id": "technical-info"},
            }
            if desc not in descriptions:
                descriptions.append(desc)
                self["additional_descriptions"] = descriptions
            raise IgnoreKey("subjects")

        if is_controlled_subject:
            if subject_value:
                subject_value = (
                    subject_value.title()
                    .replace(" And ", " and ")
                    .replace(" In ", " in ")
                    .replace(" Of ", " of ")
                )
                subject = {
                    "id": subject_value,
                    "subject": subject_value,
                    # "scheme": "CERN", # scheme not accepted when ID is supplied
                }
                # the same term can come from 65017a and 65027b
                if subject not in _subjects:
                    _subjects.append(subject)
                self["subjects"] = _subjects
            raise IgnoreKey("subjects")

        elif is_keyword:
            if subject_value:
                subject = {
                    "subject": subject_value,
                }
                _subjects.append(subject)
                self["subjects"] = _subjects
            raise IgnoreKey("subjects")
        else:
            raise UnexpectedValue(
                "unrecognised Subject value and scheme.", field=key, value=value
            )


@model.over("custom_fields", "(^693__)")
@for_each_value
def custom_fields_693(self, key, value):
    """Translates custom fields."""
    _custom_fields = self.get("custom_fields", {})

    fields_map = {
        "cern:experiments": "e",
        "cern:accelerators": "a",
        "cern:projects": "p",
        "cern:facilities": "f",
        "cern:studies": "s",
        "cern:beams": "b",
    }

    for custom_field_name, subfield in fields_map.items():
        new_values = [v for v in force_list(value.get(subfield, "")) if v]

        facilities = [v for v in new_values if v.upper() in VALUES_AS_FACILITIES]
        if facilities:
            new_values = [
                v for v in new_values if v.upper() not in VALUES_AS_FACILITIES
            ]
            facility_field = _custom_fields.setdefault("cern:facilities", [])
            for facility in facilities:
                stored = facility.strip().upper()
                if stored not in facility_field:
                    facility_field.append(stored)

        if custom_field_name == "cern:experiments":
            studies = [v for v in new_values if v.upper() in EXPERIMENTS_AS_STUDIES]
            new_values = [
                v for v in new_values if v.upper() not in EXPERIMENTS_AS_STUDIES
            ]
            if studies:
                _custom_fields.setdefault("cern:studies", []).extend(studies)

        custom_field = _custom_fields.get(custom_field_name, [])
        custom_field += new_values
        _custom_fields[custom_field_name] = custom_field

    self["custom_fields"] = _custom_fields
    raise IgnoreKey("custom_fields")


@model.over("record_restriction", "^963__")
def record_restriction(self, key, value):
    """Translate record restriction field."""
    restr = value.get("a", "")
    parsed = StringValue(restr).parse()
    if parsed.upper() == "PUBLIC":
        raise IgnoreKey("record_restriction")
    else:
        raise ManualImportRequired(
            field=key,
            subfield="a",
            message="Record has 963__a:restricted, requires manual check",
            priority="critical",
        )


@model.over("related_identifiers", "(^037__)|(^088__)")
@for_each_value
def report_number(self, key, value):
    """Translates report_number fields."""
    identifier = value.get("a", "")
    identifier = StringValue(identifier).parse()
    existing_ids = self.get("related_identifiers", [])
    scheme = value.get("2")
    provenance = value.get("9", "")
    if (
        provenance.lower() == "arxiv"
        or identifier.startswith("arXiv:")
        or is_arxiv(identifier)
    ):
        scheme = "arxiv"
        identifier = identifier.replace("oai:arXiv.org:", "arXiv:")
        related_works = self.get("related_identifiers", [])
        new_id = {
            "scheme": scheme,
            "identifier": identifier,
            "relation_type": {"id": "isvariantformof"},
            "resource_type": {"id": "publication-other"},
        }
        if new_id not in related_works:
            related_works.append(new_id)
            self["related_identifiers"] = related_works
        raise IgnoreKey("identifiers")
    if not scheme:
        scheme = provenance
        is_hidden_report_number = scheme.upper().startswith("CERN-")
        if is_hidden_report_number:
            scheme = None
            identifier = value.get("9")
    if key == "037__" and scheme:
        if scheme.lower() == "urn":
            if not is_urn(identifier) and is_handle(identifier):
                scheme = "handle"
        if scheme.lower() == "hdl":
            scheme = "handle"
        if scheme == "arXiv:reportnumber":
            scheme = "cdsrn"
        if scheme.lower() == "submitter":
            scheme = "cdsrn"
        if (
            scheme.upper()
            in PID_SCHEMES_TO_STORE_IN_RELATED_IDENTIFIERS
            + PID_SCHEMES_TO_STORE_IN_IDENTIFIERS
        ):
            scheme = scheme.lower()
    if key == "037__" and "n" in value:
        # this means we have URN/HAL schema (only one record in thesis)
        if value.get("n", "") != "URN/HAL":
            raise UnexpectedValue(field=key, value=value, subfield="n")
        scheme = "handle"
    if (key == "037__" and not scheme) or (identifier and key == "088__"):
        # if there is no scheme, it means report number
        scheme = "cdsrn"

    # if there is no identifier it means something else was stored in __9
    if not identifier:
        if re.findall(udc_pattern, scheme):
            raise IgnoreKey("related_identifiers")
        elif scheme.upper().startswith("CM-"):
            # barcode, to drop
            raise IgnoreKey("related_identifiers")
        elif scheme.upper().startswith("P00"):
            # barcode, to drop
            raise IgnoreKey("related_identifiers")
        elif scheme.upper() == "CERN LIBRARY":
            raise IgnoreKey("related_identifiers")
        elif scheme.upper().startswith("B00"):
            raise IgnoreKey("related_identifiers")
        elif key == "088__" and scheme.upper().startswith("SC000"):
            # internal scanning/digitisation request number, to drop
            raise IgnoreKey("related_identifiers")
        elif scheme.startswith("SCOO"):
            identifier = scheme
            scheme = "other"
        else:
            raise UnexpectedValue("Missing ID value", field=key, value=value)
    if scheme == "cdsrn" and identifier:
        if EP_APPROVAL_REPORT_NUMBER_RE.match(identifier):
            cli_logger.info(
                f"[apprn] Found approval report number {identifier!r} — storing as apprn"
            )
            scheme = "apprn"

    new_id = {"scheme": scheme, "identifier": identifier}
    if scheme.upper() in PID_SCHEMES_TO_STORE_IN_IDENTIFIERS:
        existing_ids = self.get("identifiers", [])
        if new_id not in existing_ids:
            existing_ids.append(new_id)
            self["identifiers"] = existing_ids
            raise IgnoreKey("related_identifiers")
    new_id["relation_type"] = {"id": "isvariantformof"}
    new_id["resource_type"] = {"id": "publication-other"}
    if new_id in existing_ids:
        raise IgnoreKey("related_identifiers")
    return new_id


@model.over("identifiers", "^970__")
@for_each_value
def aleph_number(self, key, value):
    """Translates identifiers: ALEPH.

    Attention:  035 might contain aleph number
    https://github.com/CERNDocumentServer/cds-migrator-kit/issues/21

    If the record is migrated to the repository, it has 970__d with redirection URL.
    """
    aleph = StringValue(value.get("a")).parse()
    identifiers = self.get("identifiers")
    new_id = {"scheme": "aleph", "identifier": aleph}
    if aleph and new_id not in identifiers:
        return {"scheme": "aleph", "identifier": aleph}
    else:
        d_value = value.get("d", "").strip().lower()
        if d_value and not d_value.startswith("https://repository.cern"):
            raise UnexpectedValue(
                field=key, subfield="d", value=value, stage="transform"
            )
        raise IgnoreKey("identifiers")


@model.over("identifiers", "^035__")
@for_each_value
def identifiers(self, key, value):
    """Translates identifiers.

    Attention: might contain aleph number
    https://github.com/CERNDocumentServer/cds-migrator-kit/issues/21
    """
    id_value = StringValue(value.get("a", "")).parse()
    original_scheme = StringValue(value.get("9", "")).parse()
    scheme = original_scheme.lower()
    related_works = self.get("related_identifiers", [])
    if original_scheme.upper() in IDENTIFIERS_SCHEMES_TO_DROP:
        raise IgnoreKey("identifiers")
    # drop oai harvest info
    if id_value.startswith("oai:inspirehep.net"):
        raise IgnoreKey("identifiers")
    if scheme == "arxiv":
        id_value = id_value.replace("oai:arXiv.org:", "arXiv:")
    if scheme == "cern annual report":
        additional_descriptions = self.get("additional_descriptions", [])
        new_desc = {
            "description": f"{original_scheme} {id_value}",
            "type": {"id": "series-information"},
        }
        additional_descriptions.append(new_desc)
        self["additional_descriptions"] = additional_descriptions
        new_id = {
            "identifier": f"cern-annual-report:{id_value}",
            "scheme": "other",
            "relation_type": {"id": "ispartof"},
            "resource_type": {"id": "publication-report"},
        }
        related_works.append(new_id)
        self["related_identifiers"] = related_works
        raise IgnoreKey("identifiers")

    is_aleph_number = scheme == "cercer" or not scheme and "CERCER" in id_value

    if is_aleph_number:
        scheme = "aleph"
    elif scheme == "cds":
        scheme = "cds"
    elif scheme == "inspire":
        validate_inspire_identifier(id_value, key)

    rel_id = {"scheme": scheme, "identifier": id_value}

    if scheme == "admbul":
        scheme = "other"
        rel_id = {"scheme": scheme, "identifier": f"{original_scheme}_{id_value}"}
    if scheme == "agendamaker":
        indico_id = get_new_indico_id(id_value)
        scheme = "indico"
        rel_id = {"scheme": scheme, "identifier": str(indico_id)}
    if scheme == "zentralblatt math":
        scheme = "url"
        rel_id = {
            "scheme": scheme,
            "identifier": f"https://zbmath.org/?q=an:{id_value}",
        }

    if id_value:
        if rel_id["scheme"] in RDM_RECORDS_RELATED_IDENTIFIERS_SCHEMES.keys():
            rel_id.update(
                {
                    "relation_type": {"id": "isvariantformof"},
                    "resource_type": {"id": "publication-other"},
                }
            )
            related_works.append(rel_id)
            self["related_identifiers"] = related_works
            raise IgnoreKey("identifiers")

        elif rel_id["scheme"] in RDM_RECORDS_IDENTIFIERS_SCHEMES.keys() and (
            rel_id not in self.get("identifiers", [])
        ):
            return rel_id
        elif not scheme:
            raise IgnoreKey("identifiers")
        else:
            if "HOLALE" in id_value:
                raise IgnoreKey("identifiers")
            raise UnexpectedValue(
                field=key, value=value, subfield="9", message="Invalid scheme"
            )
    raise IgnoreKey("identifiers")


@model.over("_pids", "^0247_", override=True)
@for_each_value
def _pids(self, key, value):
    """Translates external_system_identifiers fields."""
    pid_dict = self.get("_pids", {})
    scheme = value.get("2", "").lower()
    try:
        qualifier = value.get("q", "").lower().strip()
    except AttributeError:
        raise UnexpectedValue(
            "Incorrect format of qualifier", field=key, subfield="2", stage="transform"
        )
    identifier = value.get("a")
    if not identifier:
        identifier = value.get("A")
    if not identifier:
        raise UnexpectedValue(
            "Missing identifier value", field=key, subfield="a", stage="transform"
        )
    if not scheme:
        scheme = value.get("9", "").lower()
    if not scheme:
        raise UnexpectedValue(
            "Missing identifier scheme", field=key, subfield="2", stage="transform"
        )
    is_doi_id = is_doi(identifier)
    is_handle_id = not is_doi_id and is_handle(identifier)
    if (
        not is_doi_id
        and is_handle_id
        and (scheme == "doi" or scheme == "urn/hdl" or scheme == "hdl")
    ):
        scheme = "handle"

    if is_correction_material(qualifier):
        related_identifiers = self.get("related_identifiers", [])
        new_id = {
            "identifier": identifier,
            "scheme": scheme,
            "relation_type": {"id": "issupplementedby"},
        }
        if new_id not in related_identifiers:
            related_identifiers.append(new_id)
            self["related_identifiers"] = related_identifiers
        raise IgnoreKey("_pids")

    if qualifier == "publication" or qualifier == "thesis":
        # if we have a qualifier for one of these two, we know it references
        # an external resource (checked in DB and individually on records)
        # if qualifier == ebook, it references itself, so qualifier is not needed
        # if it's a doi, we should also need to keep it as external doi
        if qualifier == "thesis":
            qualifier = "publication-thesis"
        related_works = self.get("related_identifiers", [])
        new_id = {"identifier": identifier, "scheme": scheme}
        if scheme.lower() in RDM_RECORDS_IDENTIFIERS_SCHEMES:
            identifiers = self.get("identifiers", [])
            if new_id not in identifiers:
                identifiers.append(new_id)
                self["identifiers"] = identifiers
        else:
            new_id.update(
                {
                    "relation_type": {"id": "isvariantformof"},
                    "resource_type": {"id": qualifier},
                }
            )
            if new_id not in related_works:
                related_works.append(new_id)
            self["related_identifiers"] = related_works
            if is_doi_id or scheme == "doi":
                pid_dict["doi"] = {"identifier": identifier}
                self["_pids"] = pid_dict
        raise IgnoreKey("_pids")

    if scheme.upper() in PID_SCHEMES_TO_STORE_IN_IDENTIFIERS:
        ids = self.get("identifiers", [])
        ids.append({"scheme": scheme, "identifier": identifier})
        self["identifiers"] = ids
        raise IgnoreKey("_pids")
    else:
        if scheme:
            pid_dict[scheme] = {"identifier": identifier}
        elif is_doi_id and not scheme:
            pid_dict["doi"] = {"identifier": identifier}
        else:
            raise UnexpectedValue(
                "Missing identifier scheme", field=key, subfield="2", stage="transform"
            )
        self["_pids"] = pid_dict
        raise IgnoreKey("_pids")


@model.over("creators", "^710__")
@for_each_value
def corporate_author(self, key, value):
    """Translates corporate author."""
    if "g" in value or "a" in value:
        name = value.get("g") if "g" in value else value.get("a")

        if name.strip() == "CERN. Geneva":
            name = "CERN"
        if "CERN. Geneva." in name:
            name = name.replace("CERN. Geneva.", "CERN")
        contributor = {
            "person_or_org": {
                "type": "organizational",
                "name": StringValue(name).parse(),
            },
        }
        return contributor
    if "5" in value:
        department = StringValue(value.get("5")).parse()
        departments = self.get("custom_fields", {}).get("cern:departments", [])
        if department and department not in departments:
            departments.append(department)
            self["custom_fields"]["cern:departments"] = departments
    if "b" in value:
        unit = value.get("b")
        if unit:
            _custom_fields = self.get("custom_fields", {})
            _custom_fields["cern:administrative_unit"] = unit
            self["custom_fields"] = _custom_fields

    raise IgnoreKey("contributors")


@model.over("additional_titles", "(^242__)")
@for_each_value
def additional_titles(self, key, value):
    """Translates title translations."""
    _additional_titles = self.get("additional_titles", [])
    if "a" in value:
        _additional_titles.append(
            {
                "title": clean_val("a", value, str, req=True),
                "type": {"id": "translated-title"},
                "lang": {"id": "eng"},
            }
        )
    if "b" in value:
        _additional_titles.append(
            {
                "title": clean_val("b", value, str, req=True),
                # should be translated subtitle, but we don't have it
                "type": {"id": "subtitle"},
                "lang": {"id": "eng"},
            }
        )
    if _additional_titles:
        self["additional_titles"] = _additional_titles
    raise IgnoreKey("additional_titles")


@model.over("additional_titles", "^210__")
@for_each_value
def additional_titles(self, key, value):
    """Translates the abbreviated title."""
    abbreviation = clean_val("a", value, str, req=True)
    titles = self.get("additional_titles", [])
    titles.append(
        {
            "title": abbreviation,
            "type": {"id": "other"},
        }
    )
    self["additional_titles"] = titles
    raise IgnoreKey("additional_titles")


@model.over("title", "^245__", override=True)
def title(self, key, value):
    """Translates title."""
    title = StringValue(value.get("a"))
    subtitle = StringValue(value.get("b", "")).parse()
    title.required()
    title_string = title.parse()
    alt_titles = self.get("additional_titles", [])
    if subtitle:
        alt_titles.append(
            {
                "title": subtitle,
                "type": {"id": "subtitle"},
            }
        )
        self["additional_titles"] = alt_titles
    if self.get("title") and title_string:
        alt_titles.append(
            {
                "title": title_string,
                "type": {"id": "subtitle"},
            }
        )
        self["additional_titles"] = alt_titles
        raise IgnoreKey("title")
    if title_string:
        return title_string
    raise IgnoreKey("title")


_FUNDING_MODEL_MAP = {
    "scoap3": "scoap3",
    "collective": "other-collective-models",
    "cern-rp": "cern-rp",
    "cern-apc": "cern-individual-apcs",
    "other": "other",
}


@model.over("rights", "^540__")
@for_each_value
@filter_values
def licenses(self, key, value):
    """Translates license fields.

    Handles:
      540__a — license identifier
      540__b — copyright holder (sets self["copyright"])
      540__u — license URL
      540__f — OA funding model (SCOAP3, CERN-RP, CERN-APC, Collective, Other)
    """
    ARXIV_LICENSE = "arxiv.org/licenses/nonexclusive-distrib/1.0/"
    _license = dict()
    license_url = clean_val("u", value, str)
    license_id = clean_val("a", value, str)

    if "b" in value:
        imposing = value.get("b")
        self["copyright"] = f"© {imposing}.".strip()

    # OA funding model from 540__f
    qualifier = value.get("f") or ""
    if isinstance(qualifier, tuple):
        qualifier = qualifier[0]
    qualifier = qualifier.strip().lower()
    funding_model_id = _FUNDING_MODEL_MAP.get(qualifier)
    if funding_model_id:
        _custom_fields = self.get("custom_fields", {})
        if not _custom_fields.get("cern:oa_funding_model"):
            _custom_fields["cern:oa_funding_model"] = {"id": funding_model_id}
            self["custom_fields"] = _custom_fields

    if not license_id:
        # From SIS: "f" bronze won't have any 540_a/u/3
        if qualifier == "bronze":
            raise IgnoreItem()
        # 540__f/b without a license id — side effects (funding model, copyright) already applied
        raise UnexpectedValue(
            "License title missing", field=key, subfield="a", value=value
        )

    # 2897660, 2694245, 684383
    if license_id in [
        "CC BY-NC-ND 3.0 US",
        "CC-BY-NC-ND-3.0-DE",
        "CC-BY-3.0-DE",
        "CC-BY",
    ]:
        return {
            "title": {"en": license_id},
            "link": license_url,
        }

    license_id.lower()
    is_standard_license = True
    is_arxiv = "arxiv" in license_id

    if not license_id.startswith("CC"):
        is_standard_license = False

    if is_standard_license:
        license_id = license_id.replace(" ", "-").lower()
        known_ids = existing_license_ids()
        if known_ids is not None and license_id not in known_ids:
            # without this the record would fail at the load stage with an
            # unreadable "'NoneType' object has no attribute 'id'"
            raise UnexpectedValue(
                message=(
                    f"License '{value.get('a')}' is stored incorrectly: it is not "
                    "a known license (a version is probably missing, e.g. CC-BY-4.0). "
                    "Please correct it in 540__a."
                ),
                field=key,
                subfield="a",
                value=value.get("a"),
            )
        _license = {"id": license_id}
    else:
        if is_arxiv:
            license_url = ARXIV_LICENSE
        description = clean_val("g", value, str)
        _license = {
            "title": {"en": license_id},
            "link": license_url,
            "description": {"en": description} if description else None,
        }
    return _license


@model.over("copyright", "^542__")
def copyrights(self, key, value):
    """Translate copyright."""
    holder = value.get("d", "")
    statement = value.get("f", "")
    year = value.get("g", "")
    url = value.get("u", "")

    return f"{year} © {holder}. {statement} {url}".strip()


@model.over("related_identifiers", "^8564[1_]")
@for_each_value
def urls(self, key, value, subfield="u"):
    """Translates urls field."""
    # Contains description and restriction of the url
    # sub_y = clean_val("y", value, str, default="")
    # Value of the url
    sub_u = clean_val(subfield, value, str, req=True)
    if not sub_u:
        raise UnexpectedValue(
            "Unrecognised string format or link missing.",
            field=key,
            subfield=subfield,
            value=value,
        )
    is_cds_file = False
    if all(x in sub_u for x in ["cds", ".cern.ch/record/", "/files", self["recid"]]):
        is_cds_file = True
    if is_cds_file:
        raise IgnoreKey("related_identifiers")
    else:
        p = urlparse(sub_u, "http")
        netloc = p.netloc or p.path
        path = p.path if p.netloc else ""
        if netloc.startswith("www."):
            netloc = netloc.replace("www.", "")

        p = ParseResult("http", netloc, path, *p[3:])
        return {
            "identifier": p.geturl(),
            "scheme": "url",
            "relation_type": {"id": "references"},
            "resource_type": {"id": "other"},
        }


@model.over("additional_descriptions", "^490__")
@for_each_value
def series_information(self, key, value):
    """Translate series information."""
    sub_a = value.get("a", "").strip()
    sub_v = value.get("v", "").strip()

    series = f"{sub_a}"
    if sub_v:
        series = f"{series} ({sub_v})"
    related_works = self.get("related_identifiers", [])
    ids = []
    if sub_a.lower() == "springer theses":
        new_id = {
            "identifier": "2190-5053",
            "scheme": "issn",
            "relation_type": {"id": "ispartof"},
            "resource_type": {"id": "publication-other"},
        }
        new_e_id = {
            "identifier": "2190-5053",
            "scheme": "issn",
            "relation_type": {"id": "ispartof"},
            "resource_type": {"id": "publication-other"},
        }
        ids.append(new_id)
        ids.append(new_e_id)

    if sub_a.lower() == "Springer tracts in modern physics":
        new_id = {
            "identifier": "0081-3869",
            "scheme": "issn",
            "relation_type": {"id": "ispartof"},
            "resource_type": {"id": "publication-other"},
        }
        new_e_id = {
            "identifier": "1615-0430",
            "scheme": "issn",
            "relation_type": {"id": "ispartof"},
            "resource_type": {"id": "publication-other"},
        }
        ids.append(new_id)
        ids.append(new_e_id)

    for rel_id in ids:
        if rel_id not in related_works:
            related_works.append(rel_id)

    self["related_identifiers"] = related_works
    return {"description": series, "type": {"id": "series-information"}}


@model.over("additional_descriptions", "^336__")
@for_each_value
def multiple_videos_note(self, key, value):
    """Translate the video-system's "multiple videos" cross-reference note.

    The only recognised 336__a content - any other value is unexpected and
    flagged for manual curation rather than silently dropped.
    """
    note = StringValue(value.get("a", "")).parse()
    if not note.startswith("Multiple videos have been identified with recid"):
        raise UnexpectedValue(field=key, subfield="a", value=value)
    return {"description": note, "type": {"id": "technical-info"}}


@model.over("related_identifiers", "^084__")
@for_each_value
def yellow_reports(self, key, value):
    """Translate related records - yellow reports."""
    scheme = value.get("2", "").strip()
    provenance = value.get("9", "").strip()
    try:
        identifier = value.get("a", "").strip()
    except AttributeError:
        raise UnexpectedValue(
            field=key,
            subfield="a",
            value=value,
            message="Multiple values for subfield a",
        )

    if scheme.upper() == "CERN LIBRARY":
        raise IgnoreKey("related_identifiers")
    if provenance.lower() == "pacs":
        raise IgnoreKey("related_identifiers")

    if scheme and scheme.lower() == "cern yellow report":
        new_id = {
            "identifier": identifier,
            "scheme": "cdsrn",
            "relation_type": {"id": "ispublishedin"},
            "resource_type": {"id": "publication-report"},
        }
        return new_id
    if scheme.lower() == "pacs":
        raise IgnoreKey("related_identifiers")
    if not scheme and (
        identifier.startswith("CERN-")
        or identifier.startswith("EEC-")
        or identifier.startswith("NPRC-")
        or identifier.startswith("LEP-")
    ):
        # report number
        new_id = {
            "identifier": identifier,
            "scheme": "cdsrn",
        }
        identifiers = self.get("identifiers", [])
        if new_id not in identifiers:
            identifiers.append(new_id)
            self["identifiers"] = identifiers
        raise IgnoreKey("related_identifiers")

    raise UnexpectedValue("Unknown value found.", field=key, value=value)


@model.over("related_identifiers", "^787[0_]_")
@for_each_value
def related_identifiers_787(self, key, value):
    """Translates related identifiers."""
    description = value.get("i", "").lower()
    recid = value.get("w")
    title = value.get("t")
    report_number = value.get("r")
    if not recid and not report_number:
        raise UnexpectedValue(
            "Missing related identifier",
            field=key,
            value=value,
        )
    new_id = {}
    rel_ids = self.get("related_identifiers", [])
    # 980 is applied before the other fields, so the record type is already set.
    record_resource_type = self.get("resource_type") or {"id": "other"}
    if recid and "https://cds.cern.ch/record/" in recid:
        recid = recid.replace("https://cds.cern.ch/record/", "")

    relation_map = {
        "periodical": {
            "relation_type": {"id": "ispublishedin"},
            "resource_type": {"id": "publication-periodical"},
        },
        "issue": {
            "relation_type": {"id": "ispublishedin"},
            "resource_type": {"id": "publication-periodicalissue"},
        },
        "slides": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "presentation"},
        },
        "conference paper": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-conferencepaper"},
        },
        "article": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-article"},
        },
        "paper": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-article"},
        },
        "corresponding video": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "audio"},
        },
        "bulletin article": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-periodicalarticle"},
        },
        "report": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-report"},
        },
        "addendum to": {
            "relation_type": {"id": "issupplementto"},
            "resource_type": {"id": "publication-report"},
        },
        "addendum": {
            "relation_type": {"id": "issupplementto"},
            "resource_type": {"id": "publication-report"},
        },
        "complemented by": {
            "relation_type": {"id": "issupplementedby"},
            "resource_type": {"id": "publication-report"},
        },
        "preprint": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-preprint"},
        },
        "related video": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "video"},
        },
        "companion paper": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-article"},
        },
        "book chapter": {
            "relation_type": {"id": "references"},
            "resource_type": {"id": "publication-section"},
        },
        "dataset": {
            "relation_type": {"id": "documents"},
            "resource_type": {"id": "dataset"},
        },
        "talk": {
            # Used for when an article has a related video of a talk where that article is explained/demonstrated
            "relation_type": {"id": "isdocumentedby"},
            "resource_type": {"id": "video"},
        },
        "archives": {
            "relation_type": {"id": "isvariantformof"},
            "resource_type": record_resource_type,
        },
        "is variant form of": {
            "relation_type": {"id": "isvariantformof"},
            "resource_type": {"id": "other"},
        },
        "is identical to": {
            "relation_type": {"id": "isidenticalto"},
            # shared rule: the related record can be of any type
            "resource_type": {"id": "other"},
        },
    }

    if recid:
        if description:
            if description not in relation_map.keys():
                raise UnexpectedValue(
                    f"Unexpected relation description {description}",
                    field=key,
                    value=value,
                )
            new_id = {
                "identifier": recid,
                "scheme": "cds",
                **relation_map[description],
            }
        elif not description or description not in relation_map.keys():
            new_id = {
                "identifier": recid,
                "scheme": "cds",
                "relation_type": {"id": "references"},
                "resource_type": {"id": "other"},
            }
        else:
            raise UnexpectedValue(
                f"Unexpected relation description {description}", field=key, value=value
            )

    if not recid and report_number:
        report_id = {
            "identifier": report_number,
            "scheme": "cdsrn",
            "relation_type": {"id": "references"},
            "resource_type": {"id": "other"},
        }
        if report_id not in rel_ids:
            rel_ids.append(report_id)
            self["related_identifiers"] = rel_ids
    if new_id and new_id not in rel_ids:
        return new_id

    if not recid and not report_number and title:
        raise UnexpectedValue(
            f"Related record only had a title (787[0_]_t) and no record ID or report number. Please add __w or __r. Title is {title}",
            field=key,
            value=value,
        )

    raise IgnoreKey("related_identifiers")


@model.over("related_identifiers", "^775_", override_tag=True)
@for_each_value
def related_identifiers(self, key, value):
    """Translates related identifiers."""
    recid = value.get("w")
    volume_note = value.get("n")
    rel_ids = self.get("related_identifiers", [])

    if not recid:
        raise IgnoreKey("related_identifiers")

    if volume_note:
        if not re.search(r"v\.?\s*\d+", volume_note, re.IGNORECASE):
            raise UnexpectedValue(
                "Missing volume indication in 775__n",
                field=key,
                subfield="n",
                value=value,
            )
        resource_type = {"id": "publication-book"}
    else:
        resource_type = {"id": "publication-other"}

    new_id = {
        "identifier": recid,
        "scheme": "cds",
        "relation_type": {"id": "references"},
        "resource_type": resource_type,
    }
    if new_id not in rel_ids:
        return new_id
    raise IgnoreKey("related_identifiers")


@model.over("_clc_sync", "^599__")
def sync(self, key, value):
    """Translates related identifiers."""
    sync = value.get("a")
    if sync in ["ILSSYNC", "ILSLINK"]:
        return True
    return False


@model.over("publication_date", "(^260__)", override=True)
def publication_date(self, key, value):
    """Translates publication_date field."""
    publication_date_str = value.get("c")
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


@model.over("custom_fields", "(^269__)")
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
    if type(place) is tuple:
        raise UnexpectedValue(
            message="Incorrect place format", field=key, value=place, subfield="a"
        )
    if _publisher and not self.get("publisher"):
        self["publisher"] = _publisher
    if place:
        imprint["place"] = place.rstrip(".")
    self["custom_fields"]["imprint:imprint"] = imprint

    if publication_date_str:
        try:
            # Sometimes the imprint publication date ends with a "?" to mean that it's uncertain
            # when the exact date was.
            if "?" in publication_date_str:
                publication_date_str = (
                    publication_date_str.replace("?", "").rstrip("-").strip()
                )
                self.setdefault("dates", []).append(
                    {
                        "description": "The publication date is indeterminate.",
                        "date": normalize(publication_date_str),
                        "type": {"id": "created"},
                    }
                )

            # TODO: should we still set as the main publication date if it's uncertain?
            publication_date = normalize(publication_date_str)

            self["preprint_date"] = publication_date
        except (ParserError, TypeError) as e:
            raise UnexpectedValue(
                field=key,
                value=value,
                message=f"Can't parse provided publication date. Value: {publication_date_str}",
            )
    raise IgnoreKey("custom_fields")


@model.over("internal_notes", "^595__")
@for_each_value
def note(self, key, value):
    """Translates notes."""

    def process(_note):
        if _note:
            if _note.strip().lower() in [
                "cern invenio websubmit",
                "cern eds",
                "cds",
                "lanl eds",
                "clas1",
            ]:
                return
            return {"note": _note}

    _note = force_list(value.get("a", ""))
    _note_z = force_list(value.get("z", ""))
    _note_d = force_list(value.get("d", ""))
    notes_list = _note_z + _note + _note_d
    _note_b = value.get("b", "")
    _note_c = value.get("c", "")

    is_gensbm_tag = (
        "".join(_note).strip() == "CERN Invenio WebSubmit"
        and _note_b.strip() in ("GENSBM", "GENEU")
        or _note_c.strip() == "1"
    )
    if is_gensbm_tag:
        raise IgnoreKey("internal_notes")
    elif (
        _note_b.strip() not in ("GENSBM", "GENEU")
        and "".join(_note).strip() == "CERN Invenio WebSubmit"
    ):
        raise UnexpectedValue("invalid internal notes", field=key, value=value)

    notes = self.get("internal_notes", [])
    for item in notes_list:
        res = process(item)
        if res:
            notes.append(res)

    self["internal_notes"] = notes
    raise IgnoreKey("internal_notes")


@model.over("additional_titles", "(^246_[1_])")
@for_each_value
def additional_titles(self, key, value):
    """Translates additional titles."""
    additional_desc_text = value.get("p")
    volume = value.get("n")
    if additional_desc_text:
        _additional_descriptions = self.get("additional_descriptions", [])
        _additional_descriptions.append(
            {
                "description": additional_desc_text,
                "type": {"id": "technical-info"},
            }
        )
        self["additional_descriptions"] = _additional_descriptions
    description_text = value.get("a")
    translated_subtitle = value.get("b")
    source = value.get("9")
    is_abbreviation = value.get("i") == "Abbreviation"

    if is_abbreviation:
        additional_descriptions = self.get("additional_descriptions", [])

        additional_descriptions.append(
            {
                "description": f"Abbreviation: {description_text}",
                "type": {
                    "id": "other",  # what's with the lang
                },
            }
        )
        self["additional_descriptions"] = additional_descriptions
        raise IgnoreKey("additional_titles")
    if source:
        _additional_title = {
            "title": description_text,
            "type": {
                "id": "alternative-title",
            },
        }
    else:
        _additional_title = {
            "title": description_text,
            "type": {
                "id": "translated-title",
            },
        }
    if description_text and _additional_title:
        return _additional_title
    if translated_subtitle:
        _additional_title = {
            "title": translated_subtitle,
            "type": {
                "id": "translated-title",
            },
            "lang": {"id": "eng"},
        }
        return _additional_title

    raise IgnoreKey("additional_titles")


# Helper function to validate INSPIRE identifiers
def validate_inspire_identifier(id_value, key):
    """Validate that id_value is a proper INSPIRE identifier (digits only)."""
    inspire_regexp = re.compile(r"\d+$", flags=re.I)
    if not inspire_regexp.match(id_value):
        raise UnexpectedValue(
            "Invalid INSPIRE identifier", field=key, subfield="a", stage="transform"
        )


def validate_cds_recid(recid, key, subfield="b"):
    """Validate that ``recid`` is a CDS record id (digits only).

    Some records have free text in the subfield that should hold the recid (e.g.
    a "Comments: 24 pages, ..." in 962__b). It would otherwise only fail when the
    record is loaded, with a generic "Invalid CDS identifier" on the related
    identifiers, so it is reported here with the field it comes from.
    """
    if isinstance(recid, str) and re.fullmatch(r"\d+", recid.strip()):
        return
    raise UnexpectedValue(
        message=(
            f"{key}{subfield} should contain only the CDS record id, but it "
            f"contains text: the text must be removed or moved to a note/comment "
            f"field of the record"
        ),
        field=key,
        subfield=subfield,
        value=recid,
        stage="transform",
    )


def _format_date(dt, with_day=True):
    """Format a datetime like Linux ``strftime`` (year not zero-padded).

    macOS ``%Y`` yields ``0001-01-19`` for year 1; Linux/glibc yields
    ``1-01-19``. Always use the unpadded form so both platforms match.
    """
    if with_day:
        return f"{dt.year}-{dt.month:02d}-{dt.day:02d}"
    return f"{dt.year}-{dt.month:02d}"


# Helper function
def normalize(date_str):
    """Normalize a date string to EDTF-compatible form."""
    date_str = date_str.strip()

    if date_str.count("/") == 1:  # Intervals
        return date_str
    if re.fullmatch(r"\d{4}", date_str):  # YYYY
        return date_str
    if re.fullmatch(r"\d{4}[-/]\d{2}", date_str):  # YYYY-MM
        return date_str
    if re.fullmatch(r"\d{4}[-/]\d{2}[-/]\d{2}", date_str):  # YYYY-MM-DD
        return _format_date(parse(date_str))

    dt = parse(date_str, default=datetime.datetime(1, 1, 1), dayfirst=True)

    # If the user explicitly provided a day, keep the full date because the parse() adds day if not present
    if re.search(r"\b\d{1,2}(?:st|nd|rd|th)?\b", date_str, re.IGNORECASE):
        return _format_date(dt)

    return _format_date(dt, with_day=False)
