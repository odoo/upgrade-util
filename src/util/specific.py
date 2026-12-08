# -*- coding: utf-8 -*-
import logging

from psycopg2.extras import Json

from .exceptions import UpgradeError
from .helpers import _validate_table
from .misc import _cached, version_gte
from .models import rename_model
from .modules import rename_module
from .orm import env
from .pg import (
    column_exists,
    column_type,
    format_query,
    parallel_execute,
    remove_constraint,
    rename_table,
    table_exists,
)
from .records import ref
from .report import add_to_migration_reports

try:
    from odoo.tools.translate import _get_translation_upgrade_queries
except ImportError:
    if version_gte("16.0"):
        raise

__all__ = [
    "dbuuid",
    "dispatch_by_dbuuid",
    "remove_custom_constraint",
    "rename_custom_column",
    "rename_custom_model",
    "rename_custom_module",
    "rename_custom_table",
    "reset_cowed_views",
    "translation2jsonb",
    "translation2jsonb_all_missing",
]

_logger = logging.getLogger(__name__)


def dbuuid(cr):
    return _dbuuids(cr)[-1]


@_cached
def _dbuuids(cr):
    cr.execute(
        """
        SELECT REPLACE(value, 'upg-neuter-', '')
          FROM ir_config_parameter
         WHERE key IN ('database.uuid', 'origin.database.uuid')
      ORDER BY key
        """
    )
    return [uuid for (uuid,) in cr.fetchall()]


def dispatch_by_dbuuid(cr, version, callbacks):
    """
    Allow to execute a migration script for a specific database only, based on its dbuuid.

    .. example::
        .. code-block:: python
            def db_yellowbird(cr, version):
                cr.execute("DELETE FROM ir_ui_view WHERE id=837")

            util.dispatch_by_dbuuid(cr, version, {
                "ef81c07aa90936a89f4e7878e2ebc634a24fcd66": db_yellowbird,
            })

    :param str version: Odoo version
    :param dict[str, function] callbacks: mapping dbuuids to the functions to run against matching dbs

    .. warning::
        - Only the first match of (icp["database.uuid"], icp["origin.database.uuid"]) in `callbacks` is executed.

    .. tip::
        - If looking to prevent a callback from running against a descendant db, one can use a noop `callback`:
        .. example::
            .. code-block:: python
                noop = lambda *args: None
                util.dispatch_by_dbuuid(cr, version, {
                    "dbuuid": noop,
                    "ancestor's dbuuid": db_yellowbird,
                })
    """
    for uuid in _dbuuids(cr):
        if uuid in callbacks:
            func = callbacks[uuid]
            _logger.info("calling dbuuid-specific function `%s`", func.__name__)
            func(cr, version)
            break


def rename_custom_model(cr, model_name, new_model_name, custom_module=None, report_details=""):
    cr.execute("SELECT 1 FROM ir_model WHERE model = %s", [model_name])
    if not cr.rowcount:
        _logger.warning("Model %r not found: skip renaming", model_name)
        return

    rename_model(cr, model_name, new_model_name, rename_table=True)
    module_details = " from module '{}'".format(custom_module) if custom_module else ""
    add_to_migration_reports(
        category="Custom models",
        message="The custom model '{model_name}'{module_details} was renamed to '{new_model_name}'. {report_details}".format(
            **locals()
        ),
    )


def rename_custom_module(cr, old_module_name, new_module_name, report_details="", author="%"):
    cr.execute("SELECT 1 FROM ir_module_module WHERE name = %s AND author ILIKE %s", [old_module_name, author])
    if not cr.rowcount:
        return

    rename_module(cr, old_module_name, new_module_name)
    _logger.warning("Custom module %r renamed to %r", old_module_name, new_module_name)
    add_to_migration_reports(
        category="Custom modules",
        message="The custom module '{old_module_name}' was renamed to '{new_module_name}'. {report_details}".format(
            **locals()
        ),
    )


def remove_custom_constraint(cr, table_name, constraint_name, report_details=""):
    remove_constraint(cr, table_name, constraint_name)
    add_to_migration_reports(
        category="Custom constraints",
        message="The custom constraint '{constraint_name}' on the '{table_name}' table has been removed. {report_details}".format(
            **locals()
        ),
    )


def rename_custom_table(
    cr,
    table_name,
    new_table_name,
    custom_module=None,
    report_details="",
):
    if not table_exists(cr, table_name):
        _logger.warning("Table %r not found: skip renaming", table_name)
        return

    rename_table(cr, table_name, new_table_name, remove_constraints=False)

    # keep m2m fields pointing to the renamed table
    if column_exists(cr, "ir_model_fields", "relation_table"):
        cr.execute(
            """
            UPDATE ir_model_fields
               SET relation_table = %s
             WHERE relation_table = %s
            """,
            [new_table_name, table_name],
        )

    module_details = " from module '{}'".format(custom_module) if custom_module else ""
    add_to_migration_reports(
        category="Custom tables/columns",
        message="The custom table '{table_name}'{module_details} was renamed to '{new_table_name}'. {report_details}".format(
            **locals()
        ),
    )


def rename_custom_column(cr, table_name, col_name, new_col_name, custom_module=None, report_details=""):
    _validate_table(table_name)
    if not column_exists(cr, table_name, col_name):
        _logger.warning("Column %r not found on table %r: skip renaming", col_name, table_name)
        return
    cr.execute('ALTER TABLE "{}" RENAME COLUMN "{}" TO "{}"'.format(table_name, col_name, new_col_name))
    module_details = " from module '{}'".format(custom_module) if custom_module else ""
    add_to_migration_reports(
        category="Custom tables/columns",
        message="The custom column '{col_name}' of the table '{table_name}'{module_details} was renamed to '{new_col_name}'."
        " {report_details}".format(**locals()),
    )


def reset_cowed_views(cr, xmlid, key=None):
    if "." not in xmlid:
        raise ValueError("Please use fully qualified name <module>.<name>")

    module, _, name = xmlid.partition(".")
    if not key:
        key = xmlid
    cr.execute(
        """
        UPDATE ir_ui_view u
           SET arch_prev = u.arch_db,
               arch_db = v.arch_db
          FROM ir_ui_view v
          JOIN ir_model_data m
            ON m.res_id = v.id AND m.model = 'ir.ui.view'
         WHERE u.key = %s
           AND m.module = %s
           AND m.name = %s
           AND u.website_id IS NOT NULL
        RETURNING u.id
        """,
        [key, module, name],
    )
    return set(sum(cr.fetchall(), ()))


def translation2jsonb_all_missing(cr):
    """Convert all missing translated fields to jsonb.

    This helper function is designed to run only in an on-premise Odoo instance
    where any unofficial modules you use are installed, after going through the
    upgrade to version 16.0.

    It will find all unofficial fields and convert translations from the
    ``_ir_translation`` table into the new JSONB format.

    Modules must be available in the environment to be loaded.

    :return: Converted fields.
    """
    if not version_gte("16.0"):
        raise UpgradeError("JSONB translations are only available from Odoo 16")
    if not table_exists(cr, "_ir_translation"):
        _logger.getChild("translation2jsonb_all_missing").info("Missing `_ir_translation` table; skip.")
        return None
    _env = env(cr)
    fields = []
    cr.execute(
        """
        SELECT STRING_TO_ARRAY(name, ','),
               ARRAY_AGG(DISTINCT lang)
          FROM _ir_translation
         WHERE type IN ('model', 'model_terms')
           AND name LIKE '%,%'
           AND lang != 'en_US'
         GROUP BY name
        """
    )
    for (mname, fname), langs in cr.fetchall():
        try:
            model = _env[mname]
            field = model._fields[fname]
        except KeyError:
            continue
        if (
            not model._auto
            or model._abstract
            or model._transient
            or not field.store
            or not field.translate
            or field.manual
        ):
            continue
        # Check if the field is already converted
        cr.execute(
            format_query(cr, "SELECT 1 FROM {} WHERE {} ?| %s LIMIT 1", model._table, fname),
            [langs],
        )
        if not cr.rowcount:
            fields.append(field)
    return translation2jsonb(cr, *fields)


def translation2jsonb(cr, *fields):
    """Convert selected translated fields to jsonb.

    Migrates translations for chosen fields, from the ``_ir_translation`` table
    into the new JSONB format.

    :param odoo.fields.Field fields: Fields to convert.
    :return: Converted fields.
    """
    if not version_gte("16.0"):
        raise UpgradeError("JSONB translations are only available from Odoo 16")
    all_cleanup_queries = []
    _logger.info("Migrating translations for fields %r", fields)
    for field in fields:
        migrate_queries, cleanup_queries = _get_translation_upgrade_queries(cr, field)
        all_cleanup_queries.extend(cleanup_queries)
        parallel_execute(cr, migrate_queries)
    parallel_execute(cr, all_cleanup_queries)
    return fields


def overwrite_arch(cr, filepath=None, xmlid=None, arch=None, view_id=None, active="auto"):
    """
    Overwrite a view arch from either a file path or a raw XML string.

    Unlike :func:`edit_view`, it does not parse XML; it writes the content as-is.

    .. note::
        ``MIG_SCRIPT_DIR`` is not provided by this library. Define it in your migration script:

        .. code-block:: python

            from pathlib import Path
            MIG_SCRIPT_DIR = Path(__file__).parent

    .. code-block:: python

        util.overwrite_arch(cr, MIG_SCRIPT_DIR / "arch/my_view.xml", "module.my_view_id")
        util.overwrite_arch(cr, xmlid="module.my_view_id", arch="<data>...</data>")

    Use either xmlid or view_id to select the target view, not both.
    Use exactly one content source: filepath or arch.

    :param filepath: optional, path to the file containing the new arch
    :param str xmlid: optional, xml_id of the view to overwrite
    :param int view_id: optional, ID of the view to overwrite
    :param str arch: optional, raw XML content to write instead of reading filepath
    :param bool or None or "auto" active: active flag value to set. Unchanged when `None`.
    """
    assert bool(xmlid) ^ bool(view_id), "You must specify either xmlid or view_id"
    assert bool(filepath) ^ bool(arch), "You must specify either filepath or arch"

    if active not in (True, False, None, "auto"):
        raise ValueError("Invalid `active` value: {!r}".format(active))
    if active == "auto":
        active = True if xmlid else None
    if xmlid:
        if "." not in xmlid:
            raise ValueError("Please use fully qualified name <module>.<name>")
        view_id = ref(cr, xmlid)
        if not view_id:
            return

    if arch is not None:
        new_arch = arch.strip()
    else:
        with open(filepath, "r", encoding="utf-8") as fh:
            new_arch = fh.read()

    arch_col = "arch_db" if version_gte("10.0") or column_exists(cr, "ir_ui_view", "arch_db") else "arch"
    jsonb_column = version_gte("17.0") or column_type(cr, "ir_ui_view", arch_col) == "jsonb"
    arch_value = Json({"en_US": new_arch}) if jsonb_column else new_arch

    set_active = ", active={}".format(bool(active)) if active is not None else ""
    cr.execute(
        "UPDATE ir_ui_view SET {arch}=%s{set_active} WHERE id=%s".format(arch=arch_col, set_active=set_active),
        [arch_value, view_id],
    )
