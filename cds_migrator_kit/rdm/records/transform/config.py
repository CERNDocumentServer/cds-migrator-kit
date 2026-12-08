# -*- coding: utf-8 -*-
#
# Copyright (C) 2022 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""CDS-RDM transform config module."""

# 787 rule cannot know the record type while MARC rules are still
# running. The related-identifiers mapper replaces this with the record's
# resource type after every rule has finished.
RECORD_RESOURCE_TYPE_PLACEHOLDER = "__record__"

# filters out PIDs which we don't migrate
PIDS_SCHEMES_TO_DROP = []
# validates allowed schemes
PIDS_SCHEMES_ALLOWED = ["DOI"]

# stores the identifiers found in PIDs field in the alternative identifiers instead
PID_SCHEMES_TO_STORE_IN_IDENTIFIERS = [
    "CDSRN",
    "APPRN",  # EP committee approval report numbers e.g. CERN-EP-2026-001
]

PID_SCHEMES_TO_STORE_IN_RELATED_IDENTIFIERS = [
    "ARXIV",
    "HDL",
    "HAL",
    "HANDLE",
    "URN",
    "INIS",
    "CERCER",
]

IDENTIFIERS_SCHEMES_TO_DROP = [
    "SPIRES",
    "OSTI",
    "SLAC",
    "PROQUEST",
    "INSPEC",
    "NNT",
    "DESY",
    "WAI01",
    "KEK",
    "ATLATL",
    "HOLALE",
    "UNCOVER",
    "INTINT",
    "KEKSCAN",
    "ALIALI",
    "AIS.FOUNDATION.EXPERIMENTS",
    # Temporary import tags with no remaining meaning. The ISOLDE model
    # keeps "CERN ISOLDE" itself (see rules/isolde.py); every other model drops it.
    "CERN ISOLDE",
    "CMSCMS",
    "PRSPRS",
    "SLACCONF",
    "NSR",
]
IDENTIFIERS_VALUES_TO_DROP = "oai:arXiv.org"

CONTROLLED_SUBJECTS_SCHEMES = ["szgecern", "cern", "cds"]

RECOGNISED_KEYWORD_SCHEMES = [
    "author",
    "cms",
    "arxiv",
    "inspire",
    "spr",
    "inis",
    "lanl eds",
    "in2p3",
    "eucard",
    "inspec",
    "desy",
    "medline",
    "aip",
    "jacow",
]
KEYWORD_SCHEMES_TO_DROP = ["proquest", "disxa", "inspeq", "jinr"]
# Markers (e.g. 695__9) saying that the keyword was assigned automatically from the
# occurrences in the fulltext, not by a human. The curators confirmed the marker can be
# dropped: the keyword is migrated, without a scheme.
AUTOMATIC_KEYWORD_SCHEMES = ["bibclassify"]

ALLOWED_THESIS_COLLECTIONS = [
    "thesis",
    "publcms",
    "book",
    "aida",
    "eucard",
    "eucard2",
    "article",
    "preprint",  #
    "core",  # coming from inspire
    "clinot",
    "clicnote",
    "intnote",
    "aidathesis",
    "bookchapter",
    "eucardboo",
    "eucarddis",
    "eucard2thesis",
    "eucardacad",
    "eucard2mon",
    "cern internal note",
    "publsl",
    "yellow report",
    "report",
    "publats",
    "fermilab",
    "publit",
    "publab",
    "intnotelhcbpubl",
    "intnoteatlaspubl",
    "publlhcproj",
    "lhcprojnote",
    "aida-2020",
    "publatlas",
    "publlhcb",
    "aida-2020thesis",
]

ALLOWED_DOCUMENT_TAGS = [
    "thesis",
    "aida",
    "eucard2",
    "clinot",
    "book",
    "eucardacad",
    "cern",
    "clicnote",
    "note",
    "bookchapter",
    "legserlib",
    "e-learning",
    "indico",
    "intnotelhcbpubl",
    "report",  # these are all yellow reports in thesis
    "preprint",
    "slintnote",  # only 733805
    "aida-2020",
    "article",
    "intnoteitpubl",
    "intnoteatlaspubl",  # 455788
    # "arc012301",  # 1655788
    # "cernitarchive",  # 1655788
]

FORMER_COLLECTION_TAGS_TO_KEEP = [
    "aida",
    "eucard2",
    "eucard",
    "clinot",
    "book",
    "eucardacad",
    "clicnote",
    "note",
    "intnotelhcbpubl",
    "report",
    "slintnote",
    "aida-2020",
    "intnoteitpubl",
    "intnoteatlaspubl",
    # "arc012301",  # 1655788
    # "cernitarchive",  # 1655788
]

IGNORED_THESIS_COLLECTIONS = ["cern", "preprint", "clinot"]


udc_pattern = r"\b\d+(?:\.\d+)*-?\d*(?:\.\d+)*\b"


FILE_SUBFORMATS_TO_DROP = ["pdfa", "unstamped"]

CORRECTION_MATERIAL_TERMS = ("erratum", "addendum", "corrigendum")


def is_correction_material(value):
    """Return whether a 773__m or 0247_q value is a correction.

    ``erratum`` is matched as a substring. Addendum and corrigendum stay exact.
    """
    if not isinstance(value, str):
        return False
    normalized = value.strip().lower()
    if "erratum" in normalized:
        return True
    return normalized in CORRECTION_MATERIAL_TERMS


# Known empty/corrupt legacy PDF stub (Ghostscript zero-page placeholder).
EMPTY_PDF_CHECKSUM = "6f58aa0bfac8a909ac578c1595d55a60"

# Experiment IDs that live in the experiments MARC field but should be
# stored as studies (cern:studies) rather than experiments (cern:experiments).
EXPERIMENTS_AS_STUDIES = {
    "IS01",
    "IS01-1",
    "IS01-2",
    "IS01-3",
    "IS01-4",
    "IS01-5",
    "IS01-6",
    "IS01-7",
    "IS01-8",
    "IS01-9",
    "IS01-10",
    "IS01-11",
    "IS01-12",
    "IS01-13",
    "IS01-15",
    "IS01-16",
    "IS01-18",
    "IS01-20",
    "IS01-21",
    "IS01-22",
    "IS01-23",
    "IS01-24",
    "IS01-26",
    "IS01-28",
    "IS01-29",
    "IS01-31",
    "IS01-32",
    "IS01-35",
    "IS01-37",
    "IS01-38",
    "IS01-39",
    "IS01-40",
    "IS01-42",
    "IS01-43",
    "IS01-44",
    "IS01-45",
    "IS01-49",
    "IS01-51",
    "IS01-B",
    "IS01-C",
    "IS01-D",
    "IS01-E",
    "IS250",
    # "IS",
    # "IS02",
    "IS142",
}

# 693 values stored as facilities whichever subfield they were catalogued in.
VALUES_AS_FACILITIES = {
    "CERN ISOLDE",
}

# Legacy experiment names remapped to vocabulary ids before lookup
EXPERIMENT_ALIASES = {
    "t2k": "RE13",
    "antares": "RE6",
    "dirac": "PS212",
    "dirac ps212": "PS212",
    "harp ps214": "PS214",
    "harp": "PS214",
    "dampe": "RE29",
    "compass": "NA58",
    "compass na58": "NA58",
    "mistral is346": "IS346",
    "mistral is373": "IS373",
    "witch is433": "IS433",
    "isoltrap": "IS394",
    "is485 (rex-isolde)": "IS485",
    "charm": "ea-irrad mixed-field",
    "cern elena": "ELENA",
}

# 693__e values that are keywords rather than real experiments (curated as
# "mots clef"), mapped to subjects instead of cern:experiments
EXPERIMENTS_AS_SUBJECTS = [
    "d3",
    "r104",
    "r105a",
    "kek bf belle",
    "mipp",
    "icarus cngs2",
    "condopt",
]

# 693__a values that are keywords rather than real accelerators, mapped to
# subjects instead of cern:accelerators
ACCELERATORS_AS_SUBJECTS = ["grenoble esfr"]

# Legacy accelerator names remapped to vocabulary ids before lookup
ACCELERATOR_ALIASES = {
    "cern aa": "antiproton accumulator",
    "lhc": "CERN LHC",
}

# Public research publication resource types that are auto-included in the CERN Research community.
CERN_SCIENTIFIC_RESOURCE_TYPES = {
    "publication-dissertation",  # Already included by the migrator for thesis records.
    "publication-book",
    "publication-section",
    "publication-conferencepaper",
    "publication-conferenceproceeding",
    "publication-conferencenote",
    "publication-journal",
    "publication-article",
    "publication-preprint",
    "publication-report",
    "publication-technicalnote",
    "publication-note",
    "publication",
}
