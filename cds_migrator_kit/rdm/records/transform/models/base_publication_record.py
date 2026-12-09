"""CDS-RDM base publication migration model."""

from cds_migrator_kit.rdm.records.transform.models._config import IGNORE_SYSTEM_KEYS
from cds_migrator_kit.rdm.records.transform.models.base_record import (
    rdm_base_record_model,
)
from cds_migrator_kit.transform.overdo import CdsOverdo


class CDSRDMPublication(CdsOverdo):
    """Base XML transform model."""

    __ignore_keys__ = IGNORE_SYSTEM_KEYS


rdm_base_publication_model = CDSRDMPublication(
    bases=(rdm_base_record_model,),
    entry_point_group="cds_migrator_kit.migrator.rdm.rules.publication",
)
