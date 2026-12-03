# -*- coding: utf-8 -*-
#
# This file is part of Invenio.
# Copyright (C) 2015-2018 CERN.
#
# cds-migrator-kit is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Default configuration for cds-migrator-kit.

You overwrite and set instance-specific configuration by either:

- Configuration file: ``<virtualenv prefix>/var/instance/invenio.cfg``
- Environment variables: ``APP_<variable name>``
"""

import os

from invenio_app.config import APP_DEFAULT_SECURE_HEADERS


def _(x):
    """Identity function used to trigger string extraction."""
    return x


LOGGING_CONSOLE = True
LOGGING_CONSOLE_LEVEL = "DEBUG"

# Rate limiting
# =============
#: Storage for ratelimiter.
RATELIMIT_STORAGE_URL = "memory://"

# I18N
# ====
#: Default language
BABEL_DEFAULT_LANGUAGE = "en"
#: Default time zone
BABEL_DEFAULT_TIMEZONE = "Europe/Zurich"
#: Other supported languages (do not include the default language in list).
I18N_LANGUAGES = [
    # ('fr', _('French'))
]

# Base templates
# ==============
#: Global base template.
BASE_TEMPLATE = "invenio_theme/page.html"
#: Cover page base template (used for e.g. login/sign-up).
COVER_TEMPLATE = "invenio_theme/page_cover.html"
#: Footer base template.
FOOTER_TEMPLATE = "invenio_theme/footer.html"
#: Header base template.
HEADER_TEMPLATE = "invenio_theme/header.html"
#: Settings base template.
SETTINGS_TEMPLATE = "invenio_theme/page_settings.html"

# Theme configuration
# ===================
#: Site name
THEME_SITENAME = _("cds-migrator-kit")
#: Use default frontpage.
THEME_FRONTPAGE = True
#: Frontpage title.
THEME_FRONTPAGE_TITLE = _("cds-migrator-kit")
#: Frontpage template.
THEME_FRONTPAGE_TEMPLATE = "cds_migrator_kit/frontpage.html"

# Invenio-Accounts configuration
# ==============================
# Regex to validate username: https://github.com/inveniosoftware/invenio-accounts/blob/79ed7fc79c42790c53376fe02ca990c8bccfb3dd/invenio_accounts/config.py#L367-L382
ACCOUNTS_USERNAME_REGEX = r"^[a-zA-Z][a-zA-Z0-9-_]{2,255}$"

# Email configuration
# ===================
#: Email address for support.
SUPPORT_EMAIL = "info@inveniosoftware.org"
#: Disable email sending by default.
MAIL_SUPPRESS_SEND = True

# Assets
# ======
#: Static files collection method (defaults to copying files).
COLLECT_STORAGE = "flask_collect.storage.file"

# Cache
# =====
# flask caching v2.5
# https://github.com/inveniosoftware/invenio-cache/blob/master/invenio_cache/config.py#L19C1-L20C1
CACHE_TYPE = "flask_caching.backends.RedisCache"

# JSONSchemas
# ===========
#: Hostname used in URLs for local JSONSchemas.
JSONSCHEMAS_HOST = "cds-migrator-kit.com"

# Flask configuration
# ===================
# See details on
# http://flask.pocoo.org/docs/0.12/config/#builtin-configuration-values

#: Secret key - each installation (dev, production, ...) needs a separate key.
#: It should be changed before deploying.
SECRET_KEY = "CHANGE_ME"
#: Max upload size for form data via application/mulitpart-formdata.
MAX_CONTENT_LENGTH = 100 * 1024 * 1024  # 100 MiB
#: Sets cookie with the secure flag by default
SESSION_COOKIE_SECURE = True
#: Since HAProxy and Nginx route all requests no matter the host header
#: provided, the allowed hosts variable is set to localhost. In production it
#: should be set to the correct host and it is strongly recommended to only
#: route correct hosts to the application.
APP_ALLOWED_HOSTS = [
    "127.0.0.1",
    "localhost",
]
if os.environ.get("ALLOWED_HOST"):
    APP_ALLOWED_HOSTS.append(os.environ.get("ALLOWED_HOST"))
if os.environ.get("HOSTNAME"):
    APP_ALLOWED_HOSTS.append(os.environ.get("HOSTNAME"))
APP_DEFAULT_SECURE_HEADERS["force_https"] = False
APP_DEFAULT_SECURE_HEADERS["content_security_policy"] = {}

# CDS Migrator Kit
# ================
CDS_MIGRATOR_KIT_BASE_TEMPLATE = "cds_migrator_kit_records/base.html"
# Configuration overridden by env vars when deployed
base_path = os.path.dirname(os.path.realpath(__file__))
# the logs are kept with the migration data, in migration_cli/tmp/logs of the checkout
logs_dir = (
    os.path.join(os.path.dirname(base_path), "migration_cli", "tmp", "logs") + os.sep
)
CDS_MIGRATOR_KIT_LOGS_PATH = (
    os.environ.get("INVENIO_CDS_MIGRATOR_KIT_LOGS_PATH") or logs_dir
)

CDS_MIGRATOR_KIT_SITE_UI_URL = (
    os.environ.get("INVENIO_CDS_MIGRATOR_KIT_SITE_UI_URL") or "https://127.0.0.1:5000"
)

SEND_FILE_MAX_AGE_DEFAULT = 0
CACHE_TYPE = "null"
