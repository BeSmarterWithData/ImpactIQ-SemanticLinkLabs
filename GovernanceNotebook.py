#!/usr/bin/env python
# coding: utf-8

# ## GovernanceNotebook
# 
# IMPORTANT: Before running this notebook:
# 1. Use Explorer to the left to "Add data items" and create a New Lakehouse or choose an Existing Lakehouse
# --------------------------------------------
# CONFIGURATION - No changes needed by default
# --------------------------------------------
LAKEHOUSE_SCHEMA = "dbo"          # <-- =Schema name in your attached Lakehouse - "dbo" is the typical default.
WORKSPACE_NAMES = ["All"]         # <-- ["All"] to scan and loop through all workspaces, or ["Workspace1", "Workspace2"] for specific workspaces (max 25)

# -----------------------------------
# PERFORMANCE SETTINGS
# -----------------------------------
# MAX_PARALLEL_WORKERS: Number of parallel API calls (1-20)
#     - Higher values = faster extraction but more API load
#     - Lower values = slower but gentler on API rate limits
#     - Recommended: 3-5 for most environments

MAX_PARALLEL_WORKERS = 5

# EXTRACT_MODEL_DEPENDENCIES: Extract measure/column/calc-item dependencies
#     - True = extract dependencies (slower, requires additional XMLA queries per model)
#     - False = skip dependency extraction for faster runs

EXTRACT_MODEL_DEPENDENCIES = True

# EXTRACT_REPORT_METADATA: Extract detailed report metadata via ReportWrapper
#     - True = extract pages, visuals, filters, bookmarks, etc. (slower, opens each report)
#     - False = skip report detail extraction, create empty tables only

EXTRACT_REPORT_METADATA = True

# EXTRACT_FABRIC_APP_QUERIES: Inspect saved Fabric AppBackend definitions for
# DAX queries, fragments, configured models, and direct object dependencies.
# No hosted app session or Tabular Editor installation is required.
# True scans all saved frontend scripts; False skips Fabric App extraction.
EXTRACT_FABRIC_APP_QUERIES = True

# In[0]:

# ================================
# CONFIGURATION (SHARED ACROSS ALL CELLS)
# ================================
# 
# IMPORTANT: Before running this notebook:
# 1. Attach a default Lakehouse to this notebook
# 2. Configure the settings below
# 
# LAKEHOUSE_SCHEMA: The schema name where tables will be written.
#     This defines the schema within your attached Lakehouse.
#     Must contain only alphanumeric characters and underscores.
#
# WORKSPACE_NAMES: List of workspace names to scan.
#     - ["All"] (default) - Scans all workspaces you have access to
#     - ["Workspace1"] - Scans a single workspace
#     - ["Workspace1", "Workspace2", "Workspace3"] - Scans multiple workspaces (up to 20)
#
# ================================

def install(package):
    try:
        from notebookutils import mssparkutils
        if getattr(mssparkutils.runtime.context.get(), "isForPipeline", False):
            print(f"[SKIP] Pipeline mode → not installing {package}")
            return
    except:
        pass
    
    get_ipython().run_line_magic("pip", f"install {package}")

install("semantic-link-labs")

import re

# Validate MAX_PARALLEL_WORKERS
if not isinstance(MAX_PARALLEL_WORKERS, int) or MAX_PARALLEL_WORKERS < 1 or MAX_PARALLEL_WORKERS > 20:
    raise ValueError("MAX_PARALLEL_WORKERS must be an integer between 1 and 20.")

# -----------------------------------tree
# CONFIGURATION VALIDATION
# -----------------------------------
# Validate lakehouse schema name
if not LAKEHOUSE_SCHEMA:
    raise ValueError("LAKEHOUSE_SCHEMA must be set! Please provide a valid schema name (alphanumeric and underscores only).")
    
if not re.match(r'^[a-zA-Z0-9_]+$', LAKEHOUSE_SCHEMA):
    raise ValueError(f"Invalid lakehouse schema name: '{LAKEHOUSE_SCHEMA}'. Must contain only alphanumeric characters and underscores.")

# Validate workspace names
if not isinstance(WORKSPACE_NAMES, list):
    raise ValueError("WORKSPACE_NAMES must be a list. Use ['All'] to scan all workspaces, or ['Workspace1', 'Workspace2'] for specific workspaces.")

if len(WORKSPACE_NAMES) == 0:
    raise ValueError("WORKSPACE_NAMES cannot be empty. Use ['All'] to scan all workspaces.")

if len(WORKSPACE_NAMES) > 25:
    raise ValueError("WORKSPACE_NAMES can contain at most 25 workspace names. Use ['All'] to scan all workspaces.")

# Check if scanning all workspaces (case-insensitive check for "All")
SCAN_ALL_WORKSPACES = (len(WORKSPACE_NAMES) == 1 and WORKSPACE_NAMES[0].lower() == "all")

print(f"Configuration loaded:")
print(f"  Lakehouse Schema: {LAKEHOUSE_SCHEMA}")
if SCAN_ALL_WORKSPACES:
    print(f"  Workspaces: All (scanning all accessible workspaces)")
else:
    print(f"  Workspaces: {WORKSPACE_NAMES}")
print(f"  Parallel Workers: {MAX_PARALLEL_WORKERS}")
print(f"  Extract Model Dependencies: {EXTRACT_MODEL_DEPENDENCIES}")
print(f"  Extract Report Metadata: {EXTRACT_REPORT_METADATA}")
print(f"  Extract Fabric App Queries: {EXTRACT_FABRIC_APP_QUERIES}")


# In[1]:
_iiq_registry = {}


# ================================
# POWER BI ENVIRONMENT DETAIL EXTRACTOR
# ================================
# 
# This notebook extracts comprehensive Power BI environment metadata
# using the Fabric sempy library and REST APIs, mimicking the PowerShell
# script from:
# https://github.com/chris1642/Power-BI-Backup-Impact-Analysis-Governance-Solution
#
# EXTRACTED DATA (written to lakehouse tables):
# 1. Workspaces - workspace metadata with renamed columns
# 2. FabricItems - Fabric items (excluding Reports and SemanticModels)
# 3. Datasets - dataset metadata with renamed columns
# 4. DatasetSourcesInfo - dataset data sources
# 5. DatasetRefreshHistory - dataset refresh history
# 6. DatasetRefreshSchedule - dataset refresh schedule with day/time combinations
# 7. Dataflows - dataflow metadata with renamed columns
# 8. DataflowLineage - dataflow lineage (upstream dataflows)
# 9. DataflowSourcesInfo - dataflow data sources
# 10. DataflowRefreshHistory - dataflow refresh history
# 11. Reports - report metadata with renamed columns
# 12. ReportPages - report pages with renamed columns
# 13. Apps - Power BI apps
# 14. AppReports - reports within apps
# 15. FabricApps - Fabric AppBackend query-capture status
# 16. FabricAppModels - semantic models configured for Fabric apps
# 17. FabricAppQueries - DAX queries and fragments found in saved app assets
# 18. FabricAppQueryDependencies - direct Fabric App query/object dependency edges
# 19. FabricAppQueryDependencyStatus - per-query resolution and coverage diagnostics
#
# All column names are renamed to match the PowerShell script output.
#
# PERFORMANCE OPTIMIZATIONS:
# - Batch REST API calls where possible
# - Reuse single FabricRestClient instance
# - Use efficient pandas operations for data collection
# - Parallel processing with ThreadPoolExecutor for independent API calls
# ================================

# %pip install semantic-link-labs --quiet

import time
import re
import pandas as pd
import json
import base64
import hashlib
import io
import zipfile
import html
import uuid
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from html.parser import HTMLParser
from urllib.parse import quote, urljoin, urlparse
import requests
import sempy.fabric as fabric
from sempy.fabric import FabricRestClient

EXTRACTION_TIMESTAMP = datetime.now()
REPORT_DATE = EXTRACTION_TIMESTAMP.strftime("%Y-%m-%d")
start_time = time.time()

# -----------------------------------
# Logging helpers
# -----------------------------------
def log(msg):
    print(msg, flush=True)

def elapsed_min():
    return (time.time() - start_time) / 60

# Heartbeat
import threading
heartbeat_running = True
def heartbeat():
    while heartbeat_running:
        time.sleep(1000)
        print(f"[Heartbeat] Still running… elapsed {elapsed_min():.2f} min", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# -----------------------------------
# Start banner
# -----------------------------------
log("="*80)
log("POWER BI ENVIRONMENT DETAIL EXTRACTION")
log(f"Started: {EXTRACTION_TIMESTAMP}")
log("="*80)

# ============================================
# AUTO-CREATE SCHEMA (LAKEHOUSE)
# ============================================
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
log(f"Using catalog: {CATALOG}")

schema_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}"
log(f"Ensuring lakehouse schema exists: {schema_name}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
log(f"✓ Schema is ready: {schema_name}\n")

# ==============================================================  
# CLEAR ALL OUTPUT TABLES (ENSURES NO STALE DATA FROM PRIOR RUNS)
# ==============================================================
# This creates empty tables with correct schema for ALL cells upfront.
# Each cell then overwrites with actual data when it runs.
# If a cell is skipped, the table remains empty rather than stale.

ALL_TABLE_SCHEMAS = {
    # Cell 1 tables
    "Workspaces": {"WorkspaceId": "", "WorkspaceName": "", "WorkspaceType": "", "WorkspaceCapacityId": ""},
    "FabricItems": {"WorkspaceId": "", "WorkspaceName": "", "FabricItemID": "", "FabricItemType": "", "FabricItemName": "", "FabricItemDescription": ""},
    "Datasets": {"WorkspaceId": "", "WorkspaceName": "", "DatasetId": "", "DatasetName": "", "DatasetDescription": "", "DatasetWebUrl": "", "DatasetConfiguredBy": "", "DatasetIsRefreshable": "", "DatasetTargetStorageMode": "", "DatasetCreatedDate": ""},
    "DatasetSourcesInfo": {"WorkspaceId": "", "WorkspaceName": "", "DatasetId": "", "DatasetName": "", "DatasetDatasourceType": "", "DatasetDatasourceId": "", "DatasetDatasourceGatewayId": "", "DatasetDatasourceConnectionDetails": ""},
    "DatasetRefreshHistory": {"WorkspaceId": "", "WorkspaceName": "", "DatasetId": "", "DatasetName": "", "DatasetRefreshRequestId": "", "DatasetRefreshId": "", "DatasetRefreshStartTime": "", "DatasetRefreshEndTime": "", "DatasetRefreshStatus": "", "DatasetRefreshType": ""},
    "DatasetRefreshSchedule": {"WorkspaceId": "", "WorkspaceName": "", "DatasetId": "", "DatasetName": "", "DatasetRefreshScheduleEnabled": "", "DatasetRefreshScheduleLocalTimeZoneId": "", "DatasetRefreshScheduleNotifyOption": "", "DatasetRefreshScheduleDay": "", "DatasetRefreshScheduleTime": ""},
    "Dataflows": {"WorkspaceId": "", "WorkspaceName": "", "DataflowId": "", "DataflowName": "", "DataflowDescription": "", "DataflowConfiguredBy": "", "DataflowModifiedBy": "", "DataflowModifiedDateTime": "", "DataflowJsonURL": "", "DataflowGeneration": ""},
    "DataflowLineage": {"WorkspaceId": "", "WorkspaceName": "", "DataflowId": "", "DataflowName": "", "DatasetId": "", "DatasetName": ""},
    "DataflowSourcesInfo": {"WorkspaceId": "", "WorkspaceName": "", "DataflowId": "", "DataflowName": "", "DataflowDatasourceType": "", "DataflowDatasourceId": "", "DataflowDatasourceGatewayId": "", "DataflowDatasourceConnectionDetails": ""},
    "DataflowRefreshHistory": {"WorkspaceId": "", "WorkspaceName": "", "DataflowId": "", "DataflowName": "", "DataflowRefreshRequestId": "", "DataflowRefreshId": "", "DataflowRefreshStartTime": "", "DataflowRefreshEndTime": "", "DataflowRefreshStatus": "", "DataflowRefreshType": "", "DataflowErrorInfo": ""},
    "Reports": {"WorkspaceId": "", "WorkspaceName": "", "ReportId": "", "ReportName": "", "ReportDescription": "", "ReportWebUrl": "", "ReportEmbedUrl": "", "ReportIsFromPbix": "", "ReportIsOwnedByMe": "", "ReportType": "", "format": "", "DatasetId": "", "DatasetWorkspaceId": "", "DatasetName": "", "users": "", "subscriptions": ""},
    "ReportPages": {"WorkspaceId": "", "WorkspaceName": "", "ReportId": "", "ReportName": "", "PageName": "", "PageDisplayName": "", "PageOrder": 0},
    "Apps": {"AppId": "", "AppName": "", "AppLastUpdate": "", "AppDescription": "", "AppPublishedBy": "", "AppWorkspaceId": "", "WorkspaceName": ""},
    "AppReports": {"AppId": "", "AppName": "", "AppReportId": "", "AppReportType": "", "ReportName": "", "AppReportWebUrl": "", "AppReportEmbedUrl": "", "AppReportIsOwnedByMe": "", "AppReportDatasetId": "", "ReportId": "", "WorkspaceName": ""},
    "FabricApps": {"WorkspaceId": "", "WorkspaceName": "", "AppId": "", "AppName": "", "CaptureStatus": "", "CaptureError": "", "AssetsInspected": 0, "FailedAssets": 0, "SkippedAssets": 0},
    "FabricAppModels": {"AppWorkspaceId": "", "AppWorkspaceName": "", "AppId": "", "AppName": "", "ConnectionAlias": "", "ModelWorkspaceId": "", "ModelWorkspaceName": "", "ModelId": "", "ModelName": "", "Evidence": ""},
    "FabricAppQueries": {"WorkspaceId": "", "WorkspaceName": "", "AppId": "", "AppName": "", "QuerySymbol": "", "Evidence": "", "QueryText": "", "SourceUrl": "", "ConnectionAlias": "", "ModelId": "", "ModelName": "", "ModelWorkspaceId": "", "ModelWorkspaceName": "", "ModelMappingEvidence": "", "UnexpandedSource": "", "QueryId": "", "ModelSelection": "", "RejectedModels": "", "FittingModels": ""},
    "FabricAppQueryDependencies": {"QueryId": "", "WorkspaceId": "", "WorkspaceName": "", "AppId": "", "AppName": "", "QuerySymbol": "", "ConnectionAlias": "", "ModelWorkspaceId": "", "ModelWorkspaceName": "", "ModelId": "", "ModelName": "", "ObjectName": "", "ObjectType": "", "DependsOn": "", "DependsOnType": "", "DependsOnTable": "", "DependencyKind": "", "DependencyDepth": 0, "Resolution": "", "Detail": "", "ReasonCode": "", "ExistsInOtherModels": ""},
    "FabricAppQueryDependencyStatus": {"QueryId": "", "AppId": "", "AppName": "", "QuerySymbol": "", "ModelId": "", "Status": "", "DirectObjectCount": 0, "UnresolvedCount": 0, "IncompleteCount": 0, "ModelSelection": "", "FittingModels": "", "Coverage": ""},
    # Cell 2 tables
    "ModelDetail": {"Type": "", "Table": "", "Name": "", "FormatString": "", "DisplayFolder": "", "Description": "", "IsHidden": "", "TableStorageMode": "", "Expression": "", "ModelAsOfDate": "", "ModelName": "", "ModelID": "", "WorkspaceName": "", "RelationshipFromTable": "", "RelationshipFromColumn": "", "RelationshipToTable": "", "RelationshipToColumn": "", "RelationshipStatus": "", "RelationshipFromCardinality": "", "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""},
    "ModelDependencies": {"ObjectName": "", "ObjectType": "", "DependsOn": "", "DependsOnType": "", "ModelAsOfDate": "", "ModelName": "", "ModelID": "", "WorkspaceName": ""},
    # Cell 3 tables
    "Connections": {"ReportID": "", "ModelID": "", "ReportDate": "", "ReportName": "", "Type": "", "ServerName": "", "WorkspaceName": ""},
    "Pages": {"ReportName": "", "ReportID": "", "ModelID": "", "Id": "", "Name": "", "Number": 0, "Width": 0, "Height": 0, "HiddenFlag": "", "VisualCount": 0, "Type": "", "DisplayOption": "", "DataVisualCount": 0, "VisibleVisualCount": 0, "PageFilterCount": 0, "ReportDate": "", "WorkspaceName": ""},
    "Visuals": {"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "Id": "", "Name": "", "Type": "", "DisplayType": "", "Title": "", "SubTitle": "", "AltText": "", "TabOrder": 0, "CustomVisualFlag": "", "HiddenFlag": "", "X": 0.0, "Y": 0.0, "Z": 0, "Width": 0.0, "Height": 0.0, "ObjectCount": 0, "VisualFilterCount": 0, "DataLimit": 0, "Divider": "", "RowSubTotals": "", "ColumnSubTotals": "", "DataVisual": "", "HasSparkline": "", "ParentGroup": "", "ReportDate": "", "WorkspaceName": ""},
    "Bookmarks": {"ReportName": "", "ReportID": "", "ModelID": "", "Name": "", "Id": "", "PageName": "", "PageId": "", "VisualId": "", "VisualHiddenFlag": "", "SuppressData": "", "CurrentPageSelected": "", "ApplyVisualDisplayState": "", "ApplyToAllVisuals": "", "ReportDate": "", "WorkspaceName": ""},
    "CustomVisuals": {"ReportName": "", "ReportID": "", "ModelID": "", "Name": "", "ReportDate": "", "WorkspaceName": ""},
    "ReportFilters": {"ReportName": "", "ReportID": "", "ModelID": "", "displayName": "", "TableName": "", "ObjectName": "", "ObjectType": "", "FilterType": "", "HiddenFilter": "", "LockedFilter": "", "HowCreated": "", "Used": "", "ReportDate": "", "WorkspaceName": ""},
    "PageFilters": {"ReportName": "", "ReportID": "", "ModelID": "", "PageId": "", "PageName": "", "displayName": "", "TableName": "", "ObjectName": "", "ObjectType": "", "FilterType": "", "HiddenFilter": "", "LockedFilter": "", "HowCreated": "", "Used": "", "ReportDate": "", "WorkspaceName": ""},
    "VisualFilters": {"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "VisualId": "", "TableName": "", "ObjectName": "", "ObjectType": "", "FilterType": "", "HiddenFilter": "", "LockedFilter": "", "displayName": "", "HowCreated": "", "Used": "", "ReportDate": "", "WorkspaceName": ""},
    "VisualObjects": {"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "VisualId": "", "VisualName": "", "VisualType": "", "CustomVisualFlag": "", "TableName": "", "ObjectName": "", "ObjectType": "", "Source": "", "displayName": "", "ImplicitMeasure": "", "Sparkline": "", "VisualCalc": "", "Format": "", "ReportDate": "", "WorkspaceName": ""},
    "ReportLevelMeasures": {"ReportName": "", "ReportID": "", "ModelID": "", "TableName": "", "ObjectName": "", "ObjectType": "", "Expression": "", "HiddenFlag": "", "FormatString": "", "DataType": "", "DataCategory": "", "ReportDate": "", "WorkspaceName": ""},
    "VisualInteractions": {"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "SourceVisualID": "", "TargetVisualID": "", "SourceVisualName": "", "TargetVisualName": "", "TypeID": "", "Type": "", "ReportDate": "", "WorkspaceName": ""},
    # Dataflow Detail
    "DataflowDetail": {"DataflowId": "", "DataflowName": "", "QueryName": "", "Query": "", "ReportDate": "", "WorkspaceName": "", "WorkspaceNameDataflowName": ""},
}

log("Clearing all output tables (removing stale data from prior runs)...")

def _clear_table(tbl_name_schema):
    tbl_name, tbl_schema = tbl_name_schema
    full_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{tbl_name}"
    try:
        empty_df = spark.createDataFrame(pd.DataFrame([tbl_schema])).filter("1=0")
        empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)
    except Exception as e:
        log(f"  Warning: Could not clear {tbl_name}: {e}")

from concurrent.futures import ThreadPoolExecutor
with ThreadPoolExecutor(max_workers=MAX_PARALLEL_WORKERS) as executor:
    executor.map(_clear_table, ALL_TABLE_SCHEMAS.items())

log(f"✓ All {len(ALL_TABLE_SCHEMAS)} tables cleared\n")

workspaces_info = []
fabric_items_info = []
datasets_info = []
dataset_sources_info = []
dataset_refresh_history = []
dataset_refresh_schedule = []
dataflows_info = []
dataflow_lineage = []
dataflow_sources_info = []
dataflow_refresh_history = []
reports_info = []
report_pages_info = []
apps_info = []
reports_in_app_info = []
fabric_apps_info = []
fabric_app_models_info = []
fabric_app_queries_info = []
fabric_app_query_dependencies = []
fabric_app_query_status = []

# Lookup tables
dataset_name_lookup = {}
dataflow_name_lookup = {}

# ==============================================================  
# HELPER FUNCTIONS
# ==============================================================

def safe_get(row, column, default=""):
    """Safely get value from row"""
    try:
        val = row.get(column, default)
        return val if val is not None else default
    except Exception:
        return default

def serialize_json(obj):
    """Serialize object to JSON if non-empty, otherwise return empty string"""
    if obj:
        return json.dumps(obj)
    return ""

class _FabricAppHtmlParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.script_sources = []
        self.inline_script_count = 0
        self.has_base = False
        self._inside_script = False
        self._script_has_source = False
        self._inline_parts = []

    def handle_starttag(self, tag, attrs):
        tag = tag.lower()
        if tag == "base":
            self.has_base = True
        if tag != "script":
            return
        self._inside_script = True
        self._script_has_source = False
        self._inline_parts = []
        for name, value in attrs:
            if name.lower() == "src" and value:
                self.script_sources.append(html.unescape(value))
                self._script_has_source = True

    def handle_data(self, data):
        if self._inside_script and not self._script_has_source:
            self._inline_parts.append(data)

    def handle_endtag(self, tag):
        if tag.lower() != "script" or not self._inside_script:
            return
        if not self._script_has_source and "".join(self._inline_parts).strip():
            self.inline_script_count += 1
        self._inside_script = False


FABRIC_APP_GUID_PATTERN = (
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


def _decode_javascript_string(value):
    if "\\" not in value:
        return value
    result = []
    index = 0
    escapes = {
        "n": "\n", "r": "\r", "t": "\t", "b": "\b",
        "f": "\f", "v": "\v", "0": "\0"
    }
    while index < len(value):
        if value[index] != "\\":
            result.append(value[index])
            index += 1
            continue
        index += 1
        if index >= len(value):
            raise ValueError("Incomplete JavaScript escape sequence.")
        code = value[index]
        index += 1
        if code in "\r\n":
            if code == "\r" and index < len(value) and value[index] == "\n":
                index += 1
            continue
        if code in escapes:
            if code == "0" and index < len(value) and value[index].isdigit():
                raise ValueError("Legacy octal escapes are unsupported.")
            result.append(escapes[code])
        elif code == "x":
            hex_value = value[index:index + 2]
            if not re.fullmatch(r"[0-9a-fA-F]{2}", hex_value):
                raise ValueError("Invalid JavaScript hexadecimal escape.")
            result.append(chr(int(hex_value, 16)))
            index += 2
        elif code == "u":
            if index < len(value) and value[index] == "{":
                end = value.find("}", index + 1)
                if end < 0:
                    raise ValueError("Invalid JavaScript Unicode escape.")
                hex_value = value[index + 1:end]
                if not re.fullmatch(r"[0-9a-fA-F]{1,6}", hex_value):
                    raise ValueError("Invalid JavaScript Unicode escape.")
                result.append(chr(int(hex_value, 16)))
                index = end + 1
            else:
                hex_value = value[index:index + 4]
                if not re.fullmatch(r"[0-9a-fA-F]{4}", hex_value):
                    raise ValueError("Invalid JavaScript Unicode escape.")
                result.append(chr(int(hex_value, 16)))
                index += 4
        elif code.isdigit() and code != "0":
            raise ValueError("Legacy JavaScript numeric escapes are unsupported.")
        else:
            result.append(code)
    return "".join(result)


def _fabric_app_interpolations(text):
    """Return balanced interpolation spans without executing JavaScript."""
    def skip_literal(index):
        delimiter = text[index]
        cursor = index + 1
        while cursor < len(text):
            if text[cursor] == "\\":
                cursor += 2
            elif text[cursor] == delimiter:
                return cursor + 1
            elif delimiter == "`" and text.startswith("${", cursor):
                cursor = expression_end(cursor + 2) + 1
            else:
                cursor += 1
        raise ValueError("Unterminated JavaScript literal in interpolation.")

    def expression_end(index):
        depth = 1
        while index < len(text):
            character = text[index]
            if character in "\"'`":
                index = skip_literal(index)
                continue
            if text.startswith("//", index):
                newline = text.find("\n", index + 2)
                index = len(text) if newline < 0 else newline + 1
                continue
            if text.startswith("/*", index):
                close = text.find("*/", index + 2)
                if close < 0:
                    raise ValueError("Unterminated JavaScript comment.")
                index = close + 2
                continue
            if character == "/":
                before = text[:index].rstrip()
                if not before or before[-1] in "(,=:[!&|?{};+-*%<>~^":
                    regex = re.match(
                        r"/(?:\\[^\r\n]|\[(?:\\[^\r\n]|[^\]\\\r\n])*\]|[^/\\\[\r\n])+/[a-z]*",
                        text[index:]
                    )
                    if regex:
                        index += regex.end()
                        continue
            if character == "{":
                depth += 1
            elif character == "}":
                depth -= 1
                if depth == 0:
                    return index
            index += 1
        raise ValueError("Unterminated JavaScript interpolation.")

    spans = []
    cursor = 0
    while cursor < len(text):
        start = text.find("${", cursor)
        if start < 0:
            break
        end = expression_end(start + 2)
        spans.append((start, end + 1, text[start + 2:end]))
        cursor = end + 1
    return spans


class _FabricAppBindings:
    """Scope-aware Python counterpart of the CSX template expander/import linker."""
    def __init__(self, source, tokens):
        self.source = source
        self.tokens = []
        covered = -1
        for token in sorted(tokens, key=lambda item: (item["start"], -item["end"])):
            if token["start"] < covered:
                continue
            self.tokens.append(dict(
                token, value=token["value"].encode("utf-16-le", errors="surrogatepass").decode("utf-16-le", errors="surrogatepass")
            ))
            if token["kind"] in ("string", "template", "regex"):
                covered = token["end"]
        self.close = {}
        self.open = {}
        self.blocks = {}
        stack = []
        for index, token in enumerate(self.tokens):
            self.blocks[index] = next(
                (item for item in reversed(stack) if self.value(item) == "{"), None
            )
            if token["kind"] != "punct":
                continue
            value = token["value"]
            if value in ("(", "[", "{"):
                stack.append(index)
            elif value in (")", "]", "}") and stack:
                opening = stack.pop()
                if self.value(opening) != {")": "(", "]": "[", "}": "{"}[value]:
                    raise ValueError("Unbalanced JavaScript delimiters.")
                self.close[opening] = index
                self.open[index] = opening
        self.functions = []
        self.declarations = {}
        self.imports = []
        self.exports = {}
        self.imported = {}
        self.field_catalog = sorted({
            self.value(index + 2)
            for index in range(len(self.tokens) - 2)
            if self.value(index) == "field" and self.value(index + 1) == ":"
            and self.tokens[index + 2]["kind"] == "string"
            and re.fullmatch(r"""[^\[\]'"\r\n]{1,100}""", self.value(index + 2))
        })
        self._read_functions()
        self.functions_by_body = {function["body"]: function for function in self.functions}
        self.functions_by_name_index = {
            function["name_index"]: function for function in self.functions if function["name_index"] is not None
        }
        self._read_declarations()
        self._read_modules()
        self.value_helpers = {}
        for function in self.functions:
            index = function["name_index"]
            if index is not None and self._is_value_function(function):
                self.value_helpers[self.value(index)] = function

    def value(self, index):
        return self.tokens[index]["value"] if index is not None and 0 <= index < len(self.tokens) else ""

    def ranges(self, start, end):
        parts = []
        cursor = start
        part = start
        while cursor < end:
            if cursor in self.close:
                cursor = self.close[cursor] + 1
                continue
            if self.value(cursor) == ",":
                parts.append((part, cursor))
                part = cursor + 1
            cursor += 1
        if part < end:
            parts.append((part, end))
        return parts

    def expression_end(self, start):
        cursor = start
        while cursor < len(self.tokens):
            if cursor in self.close:
                cursor = self.close[cursor] + 1
                continue
            if self.tokens[cursor]["kind"] == "punct" and self.value(cursor) in (",", ";", ")", "]", "}"):
                break
            cursor += 1
        return cursor

    def _read_functions(self):
        seen = set()
        for index, token in enumerate(self.tokens):
            parameter_start = parameter_end = body = None
            name_index = None
            if token["kind"] == "word" and token["value"] == "function":
                opening = index + 1
                if self.value(opening) == "*":
                    opening += 1
                if self.value(opening) != "(":
                    name_index = opening
                    opening += 1
                if opening in self.close and self.value(opening) == "(":
                    parameter_start, parameter_end = opening + 1, self.close[opening]
                    body = parameter_end + 1
            elif token["kind"] == "punct" and token["value"] == "=>":
                if self.value(index - 1) == ")" and index - 1 in self.open:
                    opening = self.open[index - 1]
                    parameter_start, parameter_end = opening + 1, index - 1
                    if self.value(opening - 1) == "=":
                        name_index = opening - 2
                elif index > 0 and self.tokens[index - 1]["kind"] == "word":
                    parameter_start, parameter_end = index - 1, index
                    if self.value(index - 2) == "=":
                        name_index = index - 3
                body = index + 1
            elif (
                token["kind"] == "word" and self.value(index + 1) == "("
                and token["value"] not in {"if", "for", "while", "switch", "with"}
                and index + 1 in self.close
                and self.value(self.close[index + 1] + 1) == "{"
            ):
                parameter_start, parameter_end = index + 2, self.close[index + 1]
                body = parameter_end + 1
            if parameter_start is None or body is None or body >= len(self.tokens) or body in seen:
                continue
            seen.add(body)
            end = self.close.get(body) if self.value(body) == "{" else self.expression_end(body)
            if end is None:
                continue
            parameters = []
            for first, last in self.ranges(parameter_start, parameter_end):
                parameters.append(
                    self.value(first) if self.tokens[first]["kind"] == "word"
                    and (first + 1 == last or self.value(first + 1) == "=") else ""
                )
            function = {
                "body": body, "end": end, "parameters": parameters,
                "start": self.tokens[parameter_start - 1 if parameter_start else 0]["start"],
                "stop": self.tokens[min(end, len(self.tokens) - 1)]["end"],
                "name_index": name_index
            }
            self.functions.append(function)
            for cursor in range(parameter_start, parameter_end):
                if self.tokens[cursor]["kind"] == "word":
                    self._declare(self.value(cursor), function["start"], function["stop"], None)

    def _declare(self, name, start, end, binding):
        self.declarations.setdefault(name, []).append((start, end, binding))

    def _scope(self, index, function_scoped=False):
        position = self.tokens[index]["start"]
        if function_scoped:
            scopes = [function for function in self.functions if function["start"] <= position <= function["stop"]]
            if scopes:
                function = min(scopes, key=lambda item: item["stop"] - item["start"])
                return function["start"], function["stop"]
        elif self.blocks[index] in self.close:
            opening = self.blocks[index]
            return self.tokens[opening]["start"], self.tokens[self.close[opening]]["end"]
        return 0, len(self.source) + 1

    def _literal(self, start, end):
        while start < end and self.value(start) == "(" and self.close.get(start) == end - 1:
            start += 1
            end -= 1
        if start + 1 == end and self.tokens[start]["kind"] in ("string", "template"):
            return self.value(start)
        return None

    def _function_binding(self, function):
        body, end = function["body"], function["end"]
        text = self._literal(body, end)
        if self.value(body) == "{":
            pieces = []
            cursor = body + 1
            while cursor < end:
                nested = self.functions_by_body.get(cursor)
                if nested and nested is not function:
                    cursor = nested["end"] + 1
                    continue
                if self.tokens[cursor]["kind"] != "word" or self.value(cursor) != "return":
                    cursor += 1
                    continue
                stop = min(self.expression_end(cursor + 1), end)
                scan = cursor + 1
                while scan < stop:
                    token = self.tokens[scan]
                    if scan in self.close:
                        scan = self.close[scan] + 1
                        continue
                    if token["kind"] == "template" or (
                        token["kind"] == "string"
                        and re.search(r"(?<![\w.])[A-Z][A-Z0-9.]{2,}\s*\(|\[[A-Za-z_][^\]]*\]", token["value"])
                    ):
                        pieces.append(token["value"])
                    scan += 1
                cursor = stop + 1
            text = " ".join(pieces) if pieces else None
        if text is None:
            return None
        return {
            "kind": "function", "text": text, "parameters": function["parameters"],
            "position": self.tokens[body]["start"], "home": self
        }

    def _read_declarations(self):
        declared = set()
        for index, token in enumerate(self.tokens):
            if token["kind"] != "word" or token["value"] not in ("const", "let", "var", "class", "function"):
                continue
            keyword = token["value"]
            cursor = index + 1
            if self.value(cursor) == "*":
                cursor += 1
            if keyword in ("const", "let", "var") and self.value(cursor) in ("{", "[") and cursor in self.close:
                start, end = self._scope(cursor, keyword == "var")
                for item in self.tokens[cursor + 1:self.close[cursor]]:
                    if item["kind"] == "word":
                        self._declare(item["value"], start, end, None)
                continue
            while cursor < len(self.tokens) and self.tokens[cursor]["kind"] == "word":
                if cursor in declared:
                    break
                declared.add(cursor)
                name = self.value(cursor)
                start, end = self._scope(cursor, keyword in ("var", "function"))
                binding = None
                function = self.functions_by_name_index.get(cursor)
                stop = cursor + 1
                if function:
                    binding = self._function_binding(function)
                    stop = function["end"] + (self.value(function["body"]) == "{")
                elif self.value(cursor + 1) == "=":
                    stop = self.expression_end(cursor + 2)
                    text = self._literal(cursor + 2, stop)
                    if text is not None:
                        binding = {"kind": "constant", "text": text, "position": token["start"], "home": self}
                    elif stop == cursor + 3 and self.tokens[cursor + 2]["kind"] == "word":
                        binding = {"kind": "alias", "name": self.value(cursor + 2), "position": self.tokens[cursor]["start"], "home": self}
                self._declare(name, start, end, binding)
                if keyword not in ("const", "let", "var") or self.value(stop) != ",":
                    break
                cursor = stop + 1
        for index, token in enumerate(self.tokens):
            if index in declared or token["kind"] != "word" or token["value"] not in self.declarations:
                continue
            if self.value(index - 1) == "." or self.value(index + 1) != "=":
                continue
            declarations = self.declarations[token["value"]]
            visible = [(end - start, entry) for entry, (start, end, _) in enumerate(declarations) if start <= token["start"] <= end]
            if visible:
                _, entry = min(visible)
                start, end, _ = declarations[entry]
                declarations[entry] = (start, end, None)

    def _read_modules(self):
        for index, token in enumerate(self.tokens):
            if token["kind"] != "word" or token["value"] not in ("import", "export"):
                continue
            exporting = token["value"] == "export"
            if self.value(index + 1) == "{" and index + 1 in self.close:
                close = self.close[index + 1]
                provider = self.value(close + 2) if self.value(close + 1) == "from" else ""
                for start, end in self.ranges(index + 2, close):
                    name = self.value(start)
                    alias = self.value(start + 2) if self.value(start + 1) == "as" else name
                    if exporting:
                        self.exports[alias] = name
                        if provider:
                            self.imports.append((name, name, provider))
                    elif provider:
                        self.imports.append((alias, name, provider))
            elif exporting and self.value(index + 1) in ("const", "let", "var", "function", "class"):
                name = self.value(index + 2)
                self.exports[name] = name

    def _is_value_function(self, function):
        body, end = function["body"], function["end"]
        ranges = [(body, end)]
        if self.value(body) == "{":
            ranges = [
                (index + 1, min(self.expression_end(index + 1), end))
                for index in range(body + 1, end) if self.value(index) == "return"
                and self.tokens[index]["kind"] == "word"
            ]
        if not ranges:
            return False
        for start, stop in ranges:
            tokens = self.tokens[start:stop]
            arithmetic = (
                any(token["value"] in ("*", "+", "-", "/", "%", "Math", "Date", "Number") for token in tokens)
                and not any(token["kind"] in ("string", "template", "regex") for token in tokens)
            )
            escaping = (
                self.value(start) in function["parameters"] and self.value(start + 1) == "."
                and self.value(start + 2) in ("replace", "replaceAll")
                and self.close.get(start + 3) == stop - 1
            )
            if not arithmetic and not escaping:
                return False
        return True

    def is_value_expression(self, expression, text, position):
        trimmed = expression.strip()
        single_call = False
        opening = trimmed.find("(")
        if opening > 0 and trimmed.endswith(")"):
            try:
                self._split_arguments(trimmed[opening + 1:-1])
                single_call = True
            except ValueError:
                single_call = False
        if single_call and re.fullmatch(r"(?:Math\.[A-Za-z]+|[A-Za-z_$][\w$]*\.(?:replace|replaceAll))\([\s\S]*\)", trimmed):
            return True
        helper = re.fullmatch(r"([A-Za-z_$][\w$]*)\([\s\S]*\)", trimmed)
        if single_call and helper and helper[1] in self.value_helpers:
            function = self.value_helpers[helper[1]]
            index = function["name_index"]
            start, end = self._scope(index)
            declarations = [item for item in self.declarations.get(helper[1], ()) if item[0] <= position <= item[1]]
            if start <= position <= end and len(declarations) == 1:
                return True
        if "`" in expression:
            return False
        occurrences = list(re.finditer(re.escape("${" + expression + "}"), text))
        return bool(occurrences) and all(
            text[:match.start()].rstrip().endswith("{") and text[match.end():].lstrip().startswith("}")
            for match in occurrences
        )

    def lookup(self, name, position, active=frozenset()):
        key = (id(self), name, position)
        if key in active:
            return None
        candidates = [item for item in self.declarations.get(name, ()) if item[0] <= position <= item[1]]
        if not candidates:
            return self.imported.get(name)
        width = min(end - start for start, end, _ in candidates)
        closest = [binding for start, end, binding in candidates if end - start == width]
        if len(closest) != 1 or closest[0] is None:
            return None
        binding = closest[0]
        if binding["kind"] == "alias":
            return binding["home"].lookup(binding["name"], binding["position"], active | {key})
        return binding

    def expand(self, text, position, depth=0, active=frozenset(), arguments=None):
        if depth >= 4:
            return text
        arguments = arguments or {}
        parts = []
        cursor = 0
        for start, end, expression in _fabric_app_interpolations(text):
            parts.append(text[cursor:start])
            replacement = self.resolve(expression, position, depth, active, arguments)
            parts.append(text[start:end] if replacement is None else replacement)
            cursor = end
        parts.append(text[cursor:])
        return "".join(parts)

    def resolve(self, expression, position, depth, active, arguments):
        name = expression.strip()
        if name in arguments:
            return arguments[name]
        literal_pattern = r"""(?:"(?:\\[\s\S]|[^"\\])*"|'(?:\\[\s\S]|[^'\\])*')"""
        if re.fullmatch(literal_pattern, name):
            return _decode_javascript_string(name[1:-1])
        identifier = re.fullmatch(r"[A-Za-z_$][\w$]*", name)
        call = re.fullmatch(r"([A-Za-z_$][\w$]*)\s*\(([\s\S]*)\)", name)
        values = None
        if call:
            try:
                values = self._split_arguments(call[2])
            except ValueError:
                call = None
        if identifier or call:
            symbol = name if identifier else call[1]
            binding = self.lookup(symbol, position)
            key = (id(self), symbol)
            if binding is None or key in active or depth >= 4:
                return None
            scope = arguments if identifier and binding["home"] is self else {}
            if call:
                if binding["kind"] != "function":
                    return None
                if len(values) > len(binding["parameters"]):
                    return None
                for parameter, value in zip(binding["parameters"], values):
                    value = value.strip()
                    if value in arguments:
                        value = arguments[value]
                    elif re.fullmatch(literal_pattern, value):
                        value = _decode_javascript_string(value[1:-1])
                    else:
                        value = "${" + value + "}"
                    scope[parameter] = value
            elif binding["kind"] != "constant":
                return None
            return binding["home"].expand(binding["text"], binding["position"], depth + 1, active | {key}, scope)
        # Preserve conditionals, but expose DAX returned by helpers in their branches.
        if depth >= 3:
            return None
        changed = False

        def inline(match):
            nonlocal changed
            if not match.group("call"):
                return match[0]
            resolved = self.resolve(match["call"], position, depth + 1, active, arguments)
            if resolved is None:
                return match[0]
            changed = True
            return "`" + resolved.replace("\\", "\\\\").replace("`", "\\`") + "`"

        expanded = re.sub(
            r'''"(?:\\[\s\S]|[^"\\])*"|'(?:\\[\s\S]|[^'\\])*'|`(?:\\[\s\S]|[^`\\])*`'''
            r'''|/(?:\\[^\r\n]|\[(?:\\[^\r\n]|[^\]\\\r\n])*\]|[^/\\\[\r\n])+/[a-z]*'''
            r'''|(?P<call>(?<![\w$.])[A-Za-z_$][\w$]*\([^()]*\))''',
            inline, expression
        )
        return "${" + expanded + "}" if changed else None

    @staticmethod
    def _split_arguments(text):
        parts = []
        stack = []
        quote_character = ""
        start = 0
        cursor = 0
        while cursor < len(text):
            character = text[cursor]
            if quote_character:
                if character == "\\":
                    cursor += 2
                    continue
                if character == quote_character:
                    quote_character = ""
            elif character in "\"'`":
                quote_character = character
            elif character in "([{":
                stack.append(character)
            elif character in ")]}":
                if not stack:
                    raise ValueError("Unbalanced JavaScript call arguments.")
                stack.pop()
            elif character == "," and not stack:
                parts.append(text[start:cursor])
                start = cursor + 1
            cursor += 1
        if stack or quote_character:
            raise ValueError("Unbalanced JavaScript call arguments.")
        if text.strip():
            parts.append(text[start:])
        return parts

    def finish(self, catalog):
        for query in catalog["queries"]:
            query["text"] = self.expand(query["text"], query["start"]).strip()
            query["expressions"] = [expression for _, _, expression in _fabric_app_interpolations(query["text"])]
            if not query["expressions"] and query["evidence"] == "DynamicTemplate":
                query["evidence"] = "StaticCandidate"
            values = []
            notes = []
            nested_expressions = [
                nested for expression in query["expressions"]
                for _, _, nested in _fabric_app_interpolations(expression)
            ]
            for expression in query["expressions"] + nested_expressions:
                trimmed = expression.strip()
                context = query["text"] if expression in query["expressions"] else "\n".join(query["expressions"])
                if self.is_value_expression(expression, context, query["start"]):
                    values.append(expression)
                    continue
                if expression in nested_expressions:
                    continue
                head = re.match(r"[A-Za-z_$][\w$]*", trimmed)
                names = ([head[0]] if head else []) + re.findall(r"(?<![\w$.])([A-Za-z_$][\w$]*)\s*\(", trimmed)
                for name in names:
                    if len(notes) >= 6:
                        break
                    if name in {"Math", "Date", "String", "Number", "Boolean", "Object", "Array", "JSON"} or re.fullmatch(r"[A-Z][A-Z0-9_.]*", name):
                        continue
                    declaration = self.lookup(name, query["start"])
                    detail = "could not be expanded statically"
                    if declaration is None:
                        detail = "is runtime, shadowed, or has no unambiguous static declaration"
                    note = name + " " + detail
                    if note not in notes:
                        notes.append(note)
            query["valueExpressions"] = values
            query["unexpandedSource"] = " || ".join(notes)[:3000]
        catalog["constants"] = {
            name: binding["text"]
            for name in self.declarations
            for binding in [self.lookup(name, 0)]
            if binding and binding["kind"] == "constant" and re.fullmatch(r"'(?:[^']|'')+'", binding["text"])
        }
        catalog["fieldCatalog"] = self.field_catalog
        catalog["_bindings"] = self
        return catalog


def _link_fabric_app_catalogs(assets):
    by_uri = {asset["uri"]: asset for asset in assets}
    linked = set()
    building = set()

    def link(asset):
        uri = asset["uri"]
        if "_source" in asset:
            asset["catalog"] = _extract_fabric_app_catalog(asset.pop("_source"))
        bindings = asset["catalog"]["_bindings"]
        if uri in linked or uri in building:
            return bindings
        building.add(uri)
        for local, name, relative in bindings.imports:
            provider = by_uri.get(urljoin(uri, relative))
            if provider is None or local in bindings.declarations:
                continue
            provider_bindings = link(provider)
            exported = provider_bindings.exports.get(name)
            if exported:
                binding = provider_bindings.lookup(exported, 0)
                if binding:
                    bindings.imported[local] = binding
        building.remove(uri)
        linked.add(uri)
        bindings.finish(asset["catalog"])
        return bindings

    for asset in assets:
        if "_bindings" in asset["catalog"]:
            link(asset)


def _fabric_app_needs_parsing(source):
    escapes = re.compile(r"\\(?:u\{[0-9a-fA-F]{1,6}\}|u[0-9a-fA-F]{4}|x[0-9a-fA-F]{2}|[\s\S])")
    text = escapes.sub(lambda match: _decode_javascript_string(match[0]), source)
    if re.search(r"\b(?:EVALUATE|DEFINE)\b(?=\s|/\*|--|\$\{|['\"(\[])", text, re.IGNORECASE):
        return True
    if re.search(r"\b(?:semanticModels|field)[\"']?\s*:", text, re.IGNORECASE):
        return True
    literals = re.finditer(r'''"((?:\\[\s\S]|[^"\\\r\n])*)"|'((?:\\[\s\S]|[^'\\\r\n])*)'|`((?:\\[\s\S]|[^`\\])*)`''', source)
    for literal in literals:
        candidate = next(value for value in literal.groups() if value is not None)
        if "[" not in candidate and not re.search(r"\\[ux]", candidate):
            continue
        candidate = escapes.sub(lambda match: _decode_javascript_string(match[0]), candidate)
        if (
            re.fullmatch(r"\[[A-Za-z_][^\]\r\n]*\]", candidate)
            and not re.search(r"""^\[object\s|["'=\\<>]""", candidate)
        ) or re.search(r"'[^'\r\n]+'\s*\[", candidate) or (
            re.search(r"(?<![\w'\]])\[[A-Za-z_][^\]\r\n]*\]", candidate)
            and re.search(r"(?<![\w.])[A-Z][A-Z0-9.]{2,}\s*\(", candidate)
        ):
            return True
    return False


def _extract_fabric_app_catalog(source):
    """Extract literals and connection routes, then expand statically known templates."""
    # .NET offsets and bounded prefix searches count UTF-16 code units.
    source = "".join(
        character if ord(character) <= 0xFFFF else
        chr(0xD800 + ((ord(character) - 0x10000) >> 10))
        + chr(0xDC00 + ((ord(character) - 0x10000) & 0x3FF))
        for character in source
    )
    queries = []
    query_count = fragment_count = 0
    script_references = set()
    tokens = []
    lex = re.compile(
        r'''(?P<space>\s+)|(?P<comment>//[^\r\n]*|/\*[\s\S]*?\*/)'''
        r'''|(?P<string>"(?:\\[\s\S]|[^"\\\r\n])*"|'(?:\\[\s\S]|[^'\\\r\n])*')'''
        r'''|(?P<word>[a-zA-Z_$][\w$]*)|(?P<number>\d+(?:\.\d+)?)'''
        r'''|(?P<punct>=>|\+\+|--|&&|\|\||\?\?|[^\s])'''
    )
    regex_literal = re.compile(
        r"/(?:\\[^\r\n]|\[(?:\\[^\r\n]|[^\]\\\r\n])*\]|[^/\\\[\r\n])+/[a-z]*"
    )
    template_chunk = re.compile(r"(?:[^`\\$]+|\\(?:\r\n|[\s\S])|\$(?!\{))+")
    regex_prefix_tokens = {
        "(", "[", "{", ",", ":", ";", "=", "=>", "!", "?", "&&", "||",
        "??", "+", "-", "*", "/", "%", "&", "|", "^", "~", "<", ">",
        "return", "throw", "case", "typeof", "void", "delete", "yield"
    }

    def add_literal(start, end, text, expressions):
        nonlocal query_count, fragment_count
        if (
            not expressions
            and re.match(
                r"^(?:\.{0,2}/|https://)\S+\.m?js(?:\?\S*)?$",
                text,
                re.IGNORECASE
            )
        ):
            script_references.add(text)
        query_start = r"^(?:\s+|(?://|--)[^\r\n]*(?:\r?\n|$)|/\*[\s\S]*?\*/)*"
        is_query = bool(re.match(query_start + r"(?:EVALUATE|DEFINE)\b", text, re.IGNORECASE))
        if not is_query and expressions and text.lstrip().startswith("${"):
            remaining = text.lstrip()
            for expression in expressions:
                marker = "${" + expression + "}"
                if not remaining.startswith(marker):
                    break
                remaining = remaining[len(marker):].lstrip()
            is_query = bool(re.match(query_start + r"(?:EVALUATE|DEFINE|VAR)\b", remaining, re.IGNORECASE))
        fragment_evidence = ""
        if not is_query and len(text) > 2 and "[" in text:
            if not expressions and re.fullmatch(r"\[[A-Za-z_][^\]\r\n]*\]", text):
                artifact = re.fullmatch(
                    r"""\[(?:object [A-Za-z]\w*|null|undefined|NaN|Infinity|Circular|Object|Array|Function|Symbol|Getter|Setter|Getter/Setter|[a-z0-9]+(?:[-.][a-z0-9]+)+|[^\]]*["'=\\<>][^\]]*)\]""",
                    text
                )
                if not artifact:
                    fragment_evidence = "ConfigExpression"
            elif len(text) > 20 and (
                re.search(r"'[^'\r\n]+'\[[^\]\r\n]+\]", text)
                or (re.search(r"(?<![\w'\]])\[[A-Za-z_][^\]\r\n]*\]", text)
                    and re.search(r"(?<![\w.])[A-Z][A-Z0-9.]{2,}\s*\(|\b(?:EVALUATE|DEFINE|VAR)\b", text))
            ):
                fragment_evidence = "DaxFragment"
        if not is_query and not fragment_evidence:
            return
        prefix = source[max(0, start - 300):start]
        owner_match = re.search(
            r"(?:(?:function\s+(?P<function>[\w$]+)\([^{}]*\)\s*\{\s*return\s*)|"
            r"(?:(?:const|let|var)\s+(?P<variable>[\w$]+)\s*=\s*))$",
            prefix
        )
        symbol = ""
        if owner_match:
            symbol = owner_match.group("function") or owner_match.group("variable") or ""
        if not symbol:
            if is_query:
                query_count += 1
                symbol = f"query_{query_count}"
            else:
                fragment_count += 1
                symbol = f"fragment_{fragment_count}"
        elif is_query:
            query_count += 1
        queries.append({
            "symbol": symbol,
            "evidence": fragment_evidence or ("DynamicTemplate" if expressions else "StaticCandidate"),
            "text": text.strip(),
            "expressions": expressions,
            "start": start,
            "end": end,
            "line": 0,
            "column": 0,
            "literalSource": source[start:end],
            "builderSource": None,
            "enclosingExpression": None,
        })

    def scan_code(index, until_brace=False, depth=1):
        if depth > 128:
            raise ValueError("JavaScript nesting limit exceeded.")
        brace_depth = 0
        regex_allowed = True
        while index < len(source):
            start = index
            match = lex.match(source, index)
            if match is None:
                raise ValueError("Could not scan JavaScript token.")
            value = match.group()
            index = match.end()
            if match.lastgroup in ("space", "comment"):
                continue
            if value == "}" and until_brace and brace_depth == 0:
                return index
            if value == "{":
                brace_depth += 1
            if value == "}":
                brace_depth -= 1
            if match.lastgroup == "string":
                text = _decode_javascript_string(value[1:-1])
                tokens.append({"kind": "string", "value": text, "start": start, "end": index})
                add_literal(start, index, text, [])
                regex_allowed = False
                continue
            if value in ('"', "'"):
                raise ValueError("Unterminated JavaScript string.")
            if value == "`":
                parts = []
                expressions = []
                closed = False
                while index < len(source):
                    chunk = template_chunk.match(source, index)
                    if chunk:
                        normalized = chunk.group().replace("\r\n", "\n").replace("\r", "\n")
                        parts.append(_decode_javascript_string(normalized))
                        index = chunk.end()
                    elif source[index] == "`":
                        index += 1
                        closed = True
                        break
                    elif source.startswith("${", index):
                        expression_start = index + 2
                        index = scan_code(expression_start, True, depth + 1)
                        expression = source[expression_start:index - 1]
                        expressions.append(expression)
                        parts.append("${" + expression + "}")
                    else:
                        raise ValueError("Unsupported JavaScript template.")
                if not closed:
                    raise ValueError("Unterminated JavaScript template.")
                text = "".join(parts)
                tokens.append({"kind": "template", "value": text, "start": start, "end": index})
                add_literal(start, index, text, expressions)
                regex_allowed = False
                continue
            if value == "/" and regex_allowed:
                literal = regex_literal.match(source, start)
                if literal is None:
                    raise ValueError("Unterminated or unsupported JavaScript regular expression.")
                index = literal.end()
                tokens.append({"kind": "regex", "value": "", "start": start, "end": index})
                regex_allowed = False
                continue
            tokens.append({
                "kind": "word" if match.lastgroup == "word" else "punct",
                "value": value,
                "start": start,
                "end": index
            })
            regex_allowed = value.lower() in regex_prefix_tokens
        if until_brace:
            raise ValueError("Unterminated JavaScript template expression.")
        return index

    scan_code(0)
    bindings = _FabricAppBindings(source, tokens)
    # Retain lexer emission order, including interpolation tokens before their template.
    top_level_tokens = tokens

    def read_object(index, depth=0):
        if depth > 8 or index >= len(tokens) or tokens[index]["value"] != "{":
            raise ValueError("Unsupported model configuration.")
        index += 1
        result = {}
        while index < len(tokens) and tokens[index]["value"] != "}":
            key = tokens[index]
            if key["kind"] not in ("word", "string") or key["value"] in result:
                raise ValueError("Nonliteral or duplicate configuration property.")
            index += 1
            if index >= len(tokens) or tokens[index]["value"] != ":":
                raise ValueError("Unsupported configuration property.")
            index += 1
            if index >= len(tokens):
                raise ValueError("Incomplete configuration.")
            if tokens[index]["kind"] == "string":
                result[key["value"]] = tokens[index]["value"]
                index += 1
            elif tokens[index]["value"] == "{":
                result[key["value"]], index = read_object(index, depth + 1)
            else:
                raise ValueError("Nonliteral model configuration.")
            if index < len(tokens) and tokens[index]["value"] == ",":
                index += 1
            elif index >= len(tokens) or tokens[index]["value"] != "}":
                raise ValueError("Unsupported configuration expression.")
        if index >= len(tokens):
            raise ValueError("Unterminated configuration object.")
        return result, index + 1

    mappings = []
    for token_index in range(len(tokens) - 2):
        if (
            tokens[token_index]["value"].lower() != "semanticmodels"
            or tokens[token_index + 1]["value"] != ":"
            or tokens[token_index + 2]["value"] != "{"
        ):
            continue
        try:
            configuration, _ = read_object(token_index + 2)
        except ValueError as error:
            log(f"    Static Fabric app configuration skipped at offset {tokens[token_index]['start']}: {error}")
            continue
        for alias, model in configuration.items():
            if (
                isinstance(model, dict)
                and isinstance(model.get("workspaceId"), str)
                and isinstance(model.get("itemId"), str)
                and re.fullmatch(FABRIC_APP_GUID_PATTERN, model["workspaceId"])
                and re.fullmatch(FABRIC_APP_GUID_PATTERN, model["itemId"])
            ):
                mappings.append({
                    "connectionAlias": alias,
                    "modelWorkspaceId": model["workspaceId"],
                    "modelId": model["itemId"],
                    "evidence": "StaticConfiguration"
                })

    queries.sort(key=lambda query: query["start"])
    line = 1
    line_start = 0
    scan_offset = 0
    for query in queries:
        while scan_offset < query["start"]:
            newline = source.find("\n", scan_offset)
            if newline < 0 or newline >= query["start"]:
                break
            line += 1
            line_start = newline + 1
            scan_offset = line_start
        query["line"] = line
        query["column"] = query["start"] - line_start + 1

    def matching_token(open_index, open_value, close_value):
        depth = 0
        for candidate_index in range(open_index, len(top_level_tokens)):
            value = top_level_tokens[candidate_index]["value"]
            if value == open_value:
                depth += 1
            elif value == close_value:
                depth -= 1
                if depth == 0:
                    return candidate_index
        return -1

    function_ranges = []
    for token_index in range(len(top_level_tokens) - 4):
        if (
            top_level_tokens[token_index]["value"].lower() != "function"
            or top_level_tokens[token_index + 1]["kind"] != "word"
        ):
            continue
        open_parenthesis = token_index + 2
        while (
            open_parenthesis < len(top_level_tokens)
            and top_level_tokens[open_parenthesis]["value"] != "("
        ):
            open_parenthesis += 1
        if open_parenthesis >= len(top_level_tokens):
            continue
        close_parenthesis = matching_token(open_parenthesis, "(", ")")
        if close_parenthesis < 0:
            continue
        open_brace = close_parenthesis + 1
        while open_brace < len(top_level_tokens) and top_level_tokens[open_brace]["value"] != "{":
            open_brace += 1
        if open_brace >= len(top_level_tokens):
            continue
        close_brace = matching_token(open_brace, "{", "}")
        if close_brace < 0:
            continue
        parameters = [
            token["value"]
            for token in top_level_tokens[open_parenthesis + 1:close_parenthesis]
            if token["kind"] == "word"
        ]
        function_ranges.append({
            "name": top_level_tokens[token_index + 1]["value"],
            "parameters": parameters,
            "start_index": token_index,
            "open_index": open_brace,
            "close_index": close_brace,
            "start": top_level_tokens[token_index]["start"],
            "end": top_level_tokens[close_brace]["end"]
        })

    for token_index in range(len(top_level_tokens) - 6):
        if (
            top_level_tokens[token_index]["kind"] != "word"
            or top_level_tokens[token_index + 1]["value"] != "="
            or top_level_tokens[token_index + 2]["value"] != "("
        ):
            continue
        open_parenthesis = token_index + 2
        close_parenthesis = matching_token(open_parenthesis, "(", ")")
        if (
            close_parenthesis < 0
            or close_parenthesis + 2 >= len(top_level_tokens)
            or top_level_tokens[close_parenthesis + 1]["value"] != "=>"
        ):
            continue
        body_open = close_parenthesis + 2
        opening_token = top_level_tokens[body_open]["value"]
        closing_token = {"(": ")", "{": "}", "[": "]"}.get(opening_token)
        if not closing_token:
            continue
        body_close = matching_token(body_open, opening_token, closing_token)
        if body_close < 0:
            continue
        parameters = [
            token["value"]
            for token in top_level_tokens[open_parenthesis + 1:close_parenthesis]
            if token["kind"] == "word"
        ]
        function_ranges.append({
            "name": top_level_tokens[token_index]["value"],
            "parameters": parameters,
            "start_index": token_index,
            "open_index": body_open,
            "close_index": body_close,
            "start": top_level_tokens[token_index]["start"],
            "end": top_level_tokens[body_close]["end"]
        })

    def call_arguments(open_parenthesis):
        arguments = []
        argument_start = open_parenthesis + 1
        round_depth = square_depth = curly_depth = 0
        for token_index in range(argument_start, len(top_level_tokens)):
            value = top_level_tokens[token_index]["value"]
            if value == "(":
                round_depth += 1
            elif value == ")":
                if round_depth == 0 and square_depth == 0 and curly_depth == 0:
                    arguments.append((argument_start, token_index))
                    return arguments
                round_depth -= 1
            elif value == "[":
                square_depth += 1
            elif value == "]":
                square_depth -= 1
            elif value == "{":
                curly_depth += 1
            elif value == "}":
                curly_depth -= 1
            elif (
                value == ","
                and round_depth == 0
                and square_depth == 0
                and curly_depth == 0
            ):
                arguments.append((argument_start, token_index))
                argument_start = token_index + 1
        return arguments

    def resolve_alias(token):
        if (
            token["kind"] == "string"
            and re.fullmatch(r"[A-Za-z_$][\w$]*", token["value"])
        ):
            return token["value"]
        if token["kind"] == "word":
            binding = bindings.lookup(token["value"], token["start"])
            if binding and binding["kind"] == "constant" and re.fullmatch(r"[A-Za-z_$][\w$]*", binding["text"]):
                return binding["text"]
        return ""

    _fa_cache = {}

    def _fa_build():
        import heapq
        from bisect import bisect_right
        ranges = list(function_ranges)
        boundaries = sorted({function["start"] for function in ranges} | {function["end"] + 1 for function in ranges})
        by_start = sorted(range(len(ranges)), key=lambda i: ranges[i]["start"])
        heap = []
        winners = []
        pending = 0
        for boundary in boundaries:
            while pending < len(by_start) and ranges[by_start[pending]]["start"] <= boundary:
                i = by_start[pending]
                heapq.heappush(heap, (ranges[i]["end"] - ranges[i]["start"], i))
                pending += 1
            while heap and ranges[heap[0][1]]["end"] < boundary:
                heapq.heappop(heap)
            winners.append(ranges[heap[0][1]] if heap else None)
        _fa_cache["state"] = (len(function_ranges), boundaries, winners, bisect_right)

    def function_at(position):
        state = _fa_cache.get("state")
        if state is None or state[0] != len(function_ranges):
            _fa_build()
            state = _fa_cache["state"]
        if not isinstance(position, int):
            matches = [function for function in function_ranges if function["start"] <= position <= function["end"]]
            return min(matches, key=lambda function: function["end"] - function["start"]) if matches else None
        _, boundaries, winners, bisect_right = state
        slot = bisect_right(boundaries, position) - 1
        return winners[slot] if slot >= 0 else None

    dependencies_by_function = {}

    def function_dependencies(function):
        if function is None:
            return {}
        key = function["start"]
        if key in dependencies_by_function:
            return dependencies_by_function[key]
        dependencies = {}
        index = function["open_index"] + 1
        while index < function["close_index"] - 2:
            if top_level_tokens[index]["value"].lower() not in ("const", "let", "var"):
                index += 1
                continue
            cursor = index + 1
            while cursor < function["close_index"] - 1:
                if (
                    top_level_tokens[cursor]["kind"] != "word"
                    or top_level_tokens[cursor + 1]["value"] != "="
                ):
                    break
                name = top_level_tokens[cursor]["value"]
                expression_start = cursor + 2
                expression_end = expression_start
                round_depth = square_depth = curly_depth = 0
                while expression_end < function["close_index"]:
                    value = top_level_tokens[expression_end]["value"]
                    if value == "(":
                        round_depth += 1
                    elif value == ")":
                        round_depth -= 1
                    elif value == "[":
                        square_depth += 1
                    elif value == "]":
                        square_depth -= 1
                    elif value == "{":
                        curly_depth += 1
                    elif value == "}":
                        curly_depth -= 1
                    if (
                        round_depth == 0
                        and square_depth == 0
                        and curly_depth == 0
                        and value in (",", ";")
                    ):
                        break
                    expression_end += 1
                dependencies[name.casefold()] = {
                    token["value"]
                    for token in top_level_tokens[expression_start:expression_end]
                    if token["kind"] == "word"
                }
                if (
                    expression_end >= function["close_index"]
                    or top_level_tokens[expression_end]["value"] == ";"
                ):
                    index = expression_end
                    break
                cursor = expression_end + 1
            index += 1
        dependencies_by_function[key] = dependencies
        return dependencies

    def expression_end(start, limit):
        end = start
        round_depth = square_depth = curly_depth = 0
        while end < limit:
            value = top_level_tokens[end]["value"]
            if value == "(":
                round_depth += 1
            elif value == ")":
                if round_depth == 0 and square_depth == 0 and curly_depth == 0:
                    break
                round_depth -= 1
            elif value == "[":
                square_depth += 1
            elif value == "]":
                square_depth -= 1
            elif value == "{":
                curly_depth += 1
            elif value == "}":
                if round_depth == 0 and square_depth == 0 and curly_depth == 0:
                    break
                curly_depth -= 1
            if (
                round_depth == 0
                and square_depth == 0
                and curly_depth == 0
                and value == ","
            ):
                break
            end += 1
        return end

    query_owners = {}
    owner_by_start = {}
    query_aliases = {}
    for query in queries:
        owner_function = function_at(query["start"])
        owner = owner_function["name"] if owner_function else query["symbol"]
        if owner_function is None:
            for index in range(2, len(tokens)):
                if tokens[index]["start"] != query["start"] or tokens[index]["kind"] not in ("string", "template"):
                    continue
                if tokens[index - 1]["value"] == "=" and tokens[index - 2]["kind"] == "word":
                    owner = tokens[index - 2]["value"]
                break
            if owner.lower().startswith("query_"):
                prefix = source[max(0, query["start"] - 500):query["start"]]
                declaration = re.search(r"(?:(?:const|let|var)\s+|,)\s*(?P<name>[a-zA-Z_$][\w$]*)\s*=\s*$", prefix)
                if declaration:
                    owner = declaration["name"]
            if owner.lower().startswith("query_"):
                prefix = source[max(0, query["start"] - 20000):query["start"]]
                declarations = list(re.finditer(r"function\s+(?P<name>[a-zA-Z_$][\w$]*)\s*\(", prefix))
                if declarations:
                    owner = declarations[-1]["name"]
        query_owners.setdefault(owner.casefold(), []).append(query)
        owner_by_start[query["start"]] = owner
        query_aliases[query["start"]] = set()

    def add_expression_route(alias, start, end, function):
        if not alias or start >= end:
            return
        pending = [
            token["value"]
            for token in top_level_tokens[start:end]
            if token["kind"] == "word"
        ]
        for token in top_level_tokens[start:end]:
            for query in queries:
                if token["start"] <= query["start"] and query["end"] <= token["end"]:
                    query_aliases[query["start"]].add(alias)
        dependencies = function_dependencies(function)
        seen = set()
        while pending:
            symbol = pending.pop()
            if symbol in seen:
                continue
            seen.add(symbol)
            for query in query_owners.get(symbol.casefold(), ()):
                query_aliases[query["start"]].add(alias)
            pending.extend(dependencies.get(symbol.casefold(), ()))

    def parameter_index(function, name):
        parameters = function["parameters"]
        return parameters.index(name) if name in parameters else -1

    wrapper_parameter_routes = {}
    parameterized_model_routes = {}
    for function in function_ranges:
        limit = function["close_index"]
        for index in range(function["open_index"] + 1, limit - 5):
            alias = ""
            alias_parameter_index = -1
            query_start = -1
            route_property = tokens[index]["value"].lower()
            if route_property in ("connection", "model") and tokens[index + 1]["value"] == ":":
                alias_token = tokens[index + 2]
                alias = resolve_alias(alias_token)
                if not alias and route_property == "model" and alias_token["kind"] == "word":
                    alias_parameter_index = parameter_index(function, alias_token["value"])
                query_property = "dax" if route_property == "model" else "query"
                for property_index in range(index + 3, min(limit, index + 40)):
                    if tokens[property_index]["value"].lower() == query_property and tokens[property_index + 1]["value"] == ":":
                        query_start = property_index + 2
                        break
            elif route_property == "semanticmodel" and tokens[index + 1]["value"] == "(":
                alias = resolve_alias(tokens[index + 2])
                if (
                    alias and tokens[index + 3]["value"] == ")"
                    and tokens[index + 4]["value"] == "."
                    and tokens[index + 5]["value"].lower() == "query"
                    and tokens[index + 6]["value"] == "("
                ):
                    query_start = index + 7
            if (not alias and alias_parameter_index < 0) or query_start < 0:
                continue
            query_end = expression_end(query_start, limit)
            query_parameter_index = -1
            if query_end == query_start + 1 and tokens[query_start]["kind"] == "word":
                query_parameter_index = parameter_index(function, tokens[query_start]["value"])
            if alias:
                add_expression_route(alias, query_start, query_end, function)
                if query_parameter_index >= 0:
                    wrapper_parameter_routes.setdefault(function["name"].casefold(), {})[query_parameter_index] = alias
            else:
                parameterized_model_routes.setdefault(function["name"].casefold(), []).append({
                    "alias_parameter": alias_parameter_index,
                    "query_start": query_start,
                    "query_end": query_end,
                    "query_parameter": query_parameter_index,
                    "function": function,
                })

    for index in range(len(tokens) - 2):
        name = tokens[index]["value"].casefold()
        if (
            tokens[index + 1]["value"] != "("
            or (index > 0 and tokens[index - 1]["value"].lower() == "function")
            or (name not in parameterized_model_routes and name not in wrapper_parameter_routes)
        ):
            continue
        arguments = call_arguments(index + 1)
        caller = function_at(tokens[index]["start"])
        for route in parameterized_model_routes.get(name, ()):
            if route["alias_parameter"] >= len(arguments):
                continue
            start, end = arguments[route["alias_parameter"]]
            if end != start + 1:
                continue
            alias = resolve_alias(tokens[start])
            if not alias:
                continue
            if 0 <= route["query_parameter"] < len(arguments):
                start, end = arguments[route["query_parameter"]]
                add_expression_route(alias, start, end, caller)
            else:
                add_expression_route(alias, route["query_start"], route["query_end"], route["function"])
        for argument_index, alias in wrapper_parameter_routes.get(name, {}).items():
            if argument_index < len(arguments):
                start, end = arguments[argument_index]
                add_expression_route(alias, start, end, caller)

    def extend_connection_routes():
        # Rayfin hooks may forward (query, connection = default) through several
        # wrappers. Keep the two arguments paired at each call site.
        functions = {function["start"]: function for function in function_ranges}
        parents = {}
        parameters = {}
        summaries = {}
        declarations = {}
        builders = {}

        def scope_at(position):
            function = function_at(position)
            return function["start"] if function else None

        for key, function in functions.items():
            containers = [
                candidate for candidate in function_ranges
                if candidate["start"] < key and function["end"] <= candidate["end"]
            ]
            parent = min(containers, key=lambda candidate: candidate["end"] - candidate["start"]) if containers else None
            parents[key] = parent["start"] if parent else None
            builders.setdefault((parents[key], function["name"]), []).append(key)
            opening = function["start_index"] + 2
            if tokens[opening]["value"] != "(":
                continue
            parsed_parameters = []
            for start, end in call_arguments(opening):
                if start == end:
                    continue
                if tokens[start]["kind"] != "word" or (end > start + 1 and tokens[start + 1]["value"] != "="):
                    break
                parsed_parameters.append((
                    tokens[start]["value"],
                    (start + 2, end) if end > start + 1 else None,
                ))
            else:
                parameters[key] = parsed_parameters
                summaries[key] = set()

        def value_end(start):
            stack = []
            for index in range(start, len(tokens)):
                token = tokens[index]
                if token["kind"] != "punct":
                    continue
                value = token["value"]
                if not stack and value in (",", ";", ")", "]", "}"):
                    return index
                if value in ("(", "[", "{"):
                    stack.append(value)
                elif value in (")", "]", "}"):
                    if stack:
                        stack.pop()
            return len(tokens)

        for index in range(1, len(tokens) - 2):
            if (
                tokens[index]["kind"] == "word"
                and tokens[index + 1]["value"] == "="
                and tokens[index - 1]["value"] in ("const", "let", "var", ",")
            ):
                scope = scope_at(tokens[index]["start"])
                if scope is not None and index < functions[scope]["open_index"]:
                    continue
                declarations[(scope, tokens[index]["value"])] = (index + 2, value_end(index + 2))

        def lookup(name, scope, table):
            while True:
                if (scope, name) in table:
                    return scope, table[(scope, name)]
                if scope is None:
                    return None, None
                scope = parents[scope]

        queries_by_builder = {}
        for query in queries:
            owner = scope_at(query["start"])
            if owner is not None:
                queries_by_builder.setdefault(owner, set()).add(("query", query["start"]))

        def evaluate(start, end, scope, kind, seen=frozenset()):
            if start >= end:
                return set()
            expression = tokens[start:end]
            if kind == "alias":
                if len(expression) != 1:
                    return set()
                token = expression[0]
                if token["kind"] == "string":
                    return {("alias", token["value"])} if re.fullmatch(r"[A-Za-z_$][\w$]*", token["value"]) else set()
            result = set()
            if kind == "query":
                for token in expression:
                    if token["kind"] in ("string", "template"):
                        result.update(
                            ("query", query["start"]) for query in queries
                            if token["start"] <= query["start"] and query["end"] <= token["end"]
                        )
            for index in range(start, end):
                token = tokens[index]
                if token["kind"] != "word" or (index > start and tokens[index - 1]["value"] in (".", "?.")):
                    continue
                name = token["value"]
                param_names = [param[0] for param in parameters.get(scope, ())]
                if name in param_names:
                    result.add(("parameter", param_names.index(name)))
                    continue
                declaration_scope, declaration = lookup(name, scope, declarations)
                if declaration is not None:
                    key = (declaration_scope, name, kind)
                    if key not in seen:
                        result.update(evaluate(*declaration, declaration_scope, kind, seen | {key}))
                    continue
                if kind == "query" and index + 1 < end and tokens[index + 1]["value"] == "(":
                    _, candidates = lookup(name, scope, builders)
                    if candidates and len(candidates) == 1:
                        result.update(queries_by_builder.get(candidates[0], ()))
            return result

        # Only infer this extension from a connection/query object with a
        # parameterized connection, not arbitrary two-argument function calls.
        for index in range(len(tokens) - 4):
            if tokens[index]["value"] != "{" or tokens[index]["kind"] != "punct":
                continue
            scope = scope_at(tokens[index]["start"])
            if scope not in parameters:
                continue
            end = matching_token(index, "{", "}")
            if end < 0:
                continue
            properties = {}
            cursor = index + 1
            while cursor < end:
                if tokens[cursor]["kind"] not in ("word", "string"):
                    break
                name = tokens[cursor]["value"]
                if cursor + 1 < end and tokens[cursor + 1]["value"] == ":":
                    start = cursor + 2
                    stop = min(value_end(start), end)
                else:
                    start, stop = cursor, cursor + 1
                if name in properties:
                    break
                properties[name] = (start, stop)
                cursor = stop
                if cursor < end and tokens[cursor]["value"] == ",":
                    cursor += 1
                elif cursor != end:
                    break
            else:
                if "connection" not in properties or "query" not in properties:
                    continue
                aliases = evaluate(*properties["connection"], scope, "alias")
                query_values = evaluate(*properties["query"], scope, "query")
                for alias in aliases:
                    if alias[0] == "parameter":
                        summaries[scope].update((alias, query_value) for query_value in query_values)

        calls = []
        wrapper_names = {functions[key]["name"] for key in parameters}
        for index in range(len(tokens) - 2):
            token = tokens[index]
            if (
                token["kind"] != "word" or token["value"] not in wrapper_names
                or tokens[index + 1]["value"] != "("
                or (index > 0 and tokens[index - 1]["value"] in ("function", ".", "?."))
            ):
                continue
            scope = scope_at(token["start"])
            _, candidates = lookup(token["value"], scope, builders)
            if candidates and len(candidates) == 1 and candidates[0] in summaries:
                calls.append((scope, candidates[0], call_arguments(index + 1)))

        def bind(value, arguments, caller, callee, kind):
            if value[0] != "parameter":
                return {value}
            index = value[1]
            if index < len(arguments):
                start, end = arguments[index]
                if start < end and not (end == start + 1 and tokens[start]["value"] == "undefined"):
                    return evaluate(start, end, caller, kind)
            default = parameters[callee][index][1]
            return evaluate(*default, parents[callee], kind) if default else set()

        changed = True
        while changed:
            changed = False
            for caller, callee, arguments in calls:
                for alias, query_value in tuple(summaries[callee]):
                    for actual_alias in bind(alias, arguments, caller, callee, "alias"):
                        for actual_query in bind(query_value, arguments, caller, callee, "query"):
                            if actual_alias[0] == "alias" and actual_query[0] == "query":
                                query_aliases[actual_query[1]].add(actual_alias[1])
                            elif caller in summaries:
                                route = (actual_alias, actual_query)
                                if route not in summaries[caller]:
                                    summaries[caller].add(route)
                                    changed = True

    extend_connection_routes()

    for query in queries:
        aliases = query_aliases[query["start"]]
        prefix = source[max(0, query["start"] - 500):query["start"]]
        model_matches = list(re.finditer(
            r'''model\s*:\s*["'](?P<route>[a-zA-Z_$][\w$]*)["']\s*,\s*dax\s*:\s*$''', prefix
        ))
        if model_matches:
            aliases.add(model_matches[-1]["route"])
        wrapper_matches = list(re.finditer(
            r'''(?<![\w$])[a-zA-Z_$][\w$]*\s*\(\s*["'](?P<route>[a-zA-Z_$][\w$]*)["']\s*,''', prefix
        ))
        heuristic_fallback = not aliases
        if heuristic_fallback and wrapper_matches:
            aliases.add(wrapper_matches[-1]["route"])
        owner = owner_by_start[query["start"]]
        if heuristic_fallback and owner and not owner.lower().startswith("query_"):
            owner_pattern = r"(?<![\w$])" + re.escape(owner) + r"(?![\w$])"
            for match in re.finditer(
                owner_pattern + r'''\s*\(\s*["'](?P<route>[a-zA-Z_$][\w$]*)["']\s*,''', source
            ):
                aliases.add(match["route"])
            for call in re.finditer(owner_pattern + r"\s*\(", source):
                prefix = source[max(0, call.start() - 600):call.start()]
                assignments = list(re.finditer(r"(?P<symbol>[a-zA-Z_$][\w$]*)\s*=", prefix))
                if not assignments:
                    continue
                symbol = re.escape(assignments[-1]["symbol"])
                for match in re.finditer(
                    r'''connection\s*:\s*["'](?P<route>[a-zA-Z_$][\w$]*)["']\s*,\s*query\s*:\s*'''
                    + symbol + r"(?![\w$])", source
                ):
                    aliases.add(match["route"])
        query["connectionAliases"] = sorted(aliases, key=str.casefold)

    def unicode_text(value):
        return value.encode("utf-16-le", errors="surrogatepass").decode(
            "utf-16-le", errors="surrogatepass"
        )

    for query in queries:
        for field in ("text", "literalSource"):
            query[field] = unicode_text(query[field])
        query["expressions"] = [unicode_text(value) for value in query["expressions"]]
    catalog = {
        "queries": queries,
        "scriptReferences": sorted(unicode_text(value) for value in script_references),
        "modelMappings": mappings
    }
    return bindings.finish(catalog)


def _fabric_rest_json(client, path):
    response = client.get(path)
    if response.status_code != 200:
        raise RuntimeError(f"Fabric request failed with HTTP {response.status_code}: {path}")
    if len(response.content) > 20 * 1024 * 1024:
        raise RuntimeError(f"Fabric response exceeded the 20 MB limit: {path}")
    return response.json()


def _get_fabric_app_definition(client, workspace_id, app_id):
    endpoint = f"v1/workspaces/{workspace_id}/items/{app_id}/getDefinition"
    response = client.post(endpoint, json={})
    if response.status_code == 202:
        location = response.headers.get("Location", "")
        if not location and response.headers.get("x-ms-operation-id"):
            location = "v1/operations/" + response.headers["x-ms-operation-id"]
        operation = urlparse(location)
        operation_host = (operation.hostname or "").lower()
        allowed_host = operation_host == "api.fabric.microsoft.com" or operation_host.endswith(".analysis.windows.net")
        if (
            operation.scheme not in ("", "https")
            or operation.scheme and not operation.netloc
            or operation.netloc and not allowed_host
            or operation.username is not None or operation.password is not None
            or operation.port not in (None, 443)
            or operation.query or operation.fragment
        ):
            raise ValueError("Unexpected Fabric operation URL.")
        # Regional Location headers identify public API operations; never forward credentials to their host.
        operation_path = operation.path.strip("/")
        if not re.fullmatch(r"v1/operations/" + FABRIC_APP_GUID_PATTERN, operation_path):
            raise ValueError("Missing or invalid Fabric operation location.")
        deadline = time.monotonic() + 360
        while True:
            delay = max(1, int(response.headers.get("Retry-After", "3")))
            if time.monotonic() + delay >= deadline:
                raise TimeoutError("Fabric App definition export timed out.")
            time.sleep(delay)
            response = client.get(operation_path)
            if response.status_code != 200:
                raise RuntimeError(f"Fabric operation failed with HTTP {response.status_code}.")
            status = response.json().get("status")
            if status == "Succeeded":
                response = client.get(operation_path + "/result")
                break
            if status not in ("NotStarted", "Running"):
                raise RuntimeError(f"Fabric App definition export ended with status {status!r}.")
    if response.status_code != 200:
        raise RuntimeError(f"Fabric App definition export failed with HTTP {response.status_code}.")
    parts = response.json().get("definition", {}).get("parts")
    if not isinstance(parts, list) or not parts:
        raise ValueError("Fabric App definition has no parts.")
    return parts


def _fabric_app_part_path(value):
    value = value.replace("\\", "/")
    if not value or any(
        not segment or segment in (".", "..") or re.search(r'[:\x00-\x1f]', segment)
        for segment in value.split("/")
    ):
        raise ValueError(f"Unsafe Fabric App definition path: {value!r}.")
    return value


def _fabric_app_definition_files(parts):
    files = {}
    seen = set()
    total_size = 0

    def add(path, content):
        nonlocal total_size
        path = _fabric_app_part_path(path)
        if path.casefold() in seen:
            raise ValueError(f"Duplicate Fabric App definition path: {path}.")
        seen.add(path.casefold())
        total_size += len(content)
        if len(content) > 64 * 1024 * 1024 or total_size > 256 * 1024 * 1024:
            raise ValueError("Fabric App definition exceeds the 64 MB part or 256 MB total limit.")
        files[path] = content

    for part in parts:
        if part.get("payloadType") != "InlineBase64":
            raise ValueError(f"Unsupported Fabric App payload type: {part.get('payloadType')!r}.")
        add(part["path"], base64.b64decode(part["payload"], validate=True))
    for name in ("static-app", "static"):
        archive_path = f"frontend/{name}.zip"
        if archive_path not in files:
            continue
        with zipfile.ZipFile(io.BytesIO(files.pop(archive_path))) as archive:
            for entry in archive.infolist():
                if entry.is_dir():
                    continue
                relative = _fabric_app_part_path(entry.filename)
                if entry.file_size > 64 * 1024 * 1024 or total_size + entry.file_size > 256 * 1024 * 1024:
                    raise ValueError("Expanded Fabric App frontend exceeds the definition size limit.")
                add(f"frontend/{name}/{relative}", archive.read(entry))
    return files


def _fabric_app_configured_models(text):
    """Read the explicit connector-mapping subset used by the PowerShell extractor."""
    def scalar(value):
        value = value.strip()
        if value.startswith('"'):
            match = re.fullmatch(r'("(?:\\.|[^"\\])*")\s*(?:#.*)?', value)
            if not match:
                raise ValueError("Unsupported quoted connector value.")
            return json.loads(match[1])
        if value.startswith("'"):
            match = re.fullmatch(r"'((?:''|[^'])*)'\s*(?:#.*)?", value)
            if not match:
                raise ValueError("Unsupported quoted connector value.")
            return match[1].replace("''", "'")
        value = re.sub(r"\s+#.*$", "", value).strip()
        if not value or re.match(r"""[&*!|>{}\[\],%@`"'#]|.*:\s""", value):
            raise ValueError("Unsupported connector scalar, merge, or anchor.")
        return value

    lines = text.splitlines()
    headers = [
        (index, match[1].strip())
        for index, line in enumerate(lines)
        for match in [re.match(r"""^(?:connectors|"connectors"|'connectors')\s*:(.*)$""", line)]
        if match
    ]
    if len(headers) != 1:
        raise ValueError("Expected exactly one connectors section in rayfin.yml.")
    header, header_value = headers[0]
    header_value = re.sub(r"\s+#.*$", "", header_value).strip()
    if header_value and header_value != "{}" and not header_value.startswith("#"):
        raise ValueError("Expected an indented connectors mapping.")
    connectors = {}
    alias_indent = None
    current = None
    pair_pattern = re.compile(r"""^( *)(("(?:\\.|[^"\\])*"|'(?:''|[^'])*'|[^:#"']+?))\s*:\s*(.*)$""")
    for line in lines[header + 1:]:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line[0].isspace():
            break
        if re.match(r"^\s*\t", line) or header_value == "{}":
            raise ValueError("Unsupported connector indentation.")
        pair = pair_pattern.match(line)
        if not pair:
            indent = len(line) - len(line.lstrip(" "))
            if current and current["indent"] is not None and indent > current["indent"]:
                continue
            raise ValueError("Unsupported connector mapping structure.")
        indent, key, value = len(pair[1]), scalar(pair[2]), pair[4].strip()
        if key == "<<":
            raise ValueError("Connector merges are not supported.")
        if alias_indent is None:
            alias_indent = indent
        if indent == alias_indent:
            if (value and not value.startswith("#")) or key in connectors:
                raise ValueError(f"Unsupported or duplicate connector {key!r}.")
            current = {"type": "", "config": {}, "indent": None, "config_indent": None, "active": "", "seen": set()}
            connectors[key] = current
        elif current is None or indent < alias_indent:
            raise ValueError("Unsupported connector indentation.")
        else:
            if current["indent"] is None:
                current["indent"] = indent
            if indent < current["indent"]:
                raise ValueError("Unsupported connector property indentation.")
            if indent == current["indent"]:
                current["active"] = key
                if key in ("connector", "config"):
                    if key in current["seen"]:
                        raise ValueError(f"Duplicate connector property {key!r}.")
                    current["seen"].add(key)
                if key == "connector":
                    current["type"] = scalar(value)
                elif key == "config" and value and value != "{}" and not value.startswith("#"):
                    raise ValueError("Expected an indented connector config mapping.")
            elif current["active"] == "config":
                if current["config_indent"] is None:
                    current["config_indent"] = indent
                if indent == current["config_indent"] and key in ("itemId", "workspaceId"):
                    if key in current["config"]:
                        raise ValueError(f"Duplicate connector config property {key!r}.")
                    current["config"][key] = scalar(value)
    mappings = []
    for alias, connector in connectors.items():
        if not connector["type"]:
            raise ValueError(f"Connector {alias!r} has no explicit type.")
        if connector["type"] != "fabric-semanticmodel":
            continue
        config = connector["config"]
        identifiers = [config.get(key, "") for key in ("itemId", "workspaceId")]
        if not all(re.fullmatch(FABRIC_APP_GUID_PATTERN, value) and uuid.UUID(value).int for value in identifiers):
            raise ValueError(f"Semantic-model connector {alias!r} requires valid itemId and workspaceId.")
        mappings.append({
            "connectionAlias": alias, "modelId": identifiers[0].lower(),
            "modelWorkspaceId": identifiers[1].lower(), "evidence": "SavedConnectorConfiguration"
        })
    return mappings


def _map_fabric_app_queries(queries, models):
    """Canonicalize uniquely matched aliases before candidate filtering and model mapping."""
    configured_aliases = {model["ConnectionAlias"] for model in models}
    if configured_aliases:
        aliases_by_case = {}
        for alias in configured_aliases:
            aliases_by_case.setdefault(alias.casefold(), []).append(alias)
        groups = {}
        for query in queries:
            alias = query["ConnectionAlias"]
            if alias and alias not in configured_aliases:
                matches = aliases_by_case.get(alias.casefold(), [])
                if len(matches) == 1:
                    query["ConnectionAlias"] = matches[0]
            key = "\0".join(query[field] for field in ("SourceUrl", "QuerySymbol", "QueryText"))
            groups.setdefault(key.casefold(), []).append(query)
        queries = []
        for candidates in groups.values():
            valid = [
                query for query in candidates
                if query["ConnectionAlias"] and query["ConnectionAlias"] in configured_aliases
            ]
            if valid:
                unique_candidates = {}
                for query in valid:
                    unique_candidates.setdefault(query["ConnectionAlias"], query)
                queries.extend(unique_candidates.values())
            else:
                candidates[0]["ConnectionAlias"] = ""
                queries.append(candidates[0])

    unique_models = {}
    for model in models:
        fields = ("ConnectionAlias", "ModelId", "ModelWorkspaceId")
        if all(model[field] for field in fields):
            key = tuple(model[field].casefold() for field in fields)
            unique_models.setdefault(key, model)
    configured_models = list(unique_models.values())
    for query in queries:
        alias = query["ConnectionAlias"]
        matches = (
            [model for model in configured_models if model["ConnectionAlias"] == alias]
            if alias else configured_models
        )
        mapping = matches[0] if len(matches) == 1 else None
        query["ModelMappingEvidence"] = (
            ("ConnectionAlias" if alias else "SingleConfiguredModel") if mapping else ""
        )
        if mapping:
            query["ConnectionAlias"] = mapping["ConnectionAlias"]
        for field in ("ModelId", "ModelName", "ModelWorkspaceId", "ModelWorkspaceName"):
            query[field] = mapping[field] if mapping else ""
    return queries


def _fabric_app_dax_references(query):
    text = query["QueryText"]
    expressions = query.get("TemplateExpressions", [])
    value_expressions = set(query.get("TemplateValueExpressions", []))
    constants = query.get("TemplateConstants", {})
    fragment = query["Evidence"] in ("DaxFragment", "ConfigExpression")
    marker = "__ImpactIQDynamicExpression__"
    while marker in text:
        marker += "_"

    def expand_expression(expression, depth=0):
        name = expression.strip()
        if name in value_expressions:
            return " 0 "
        if name in constants:
            return constants[name]
        pieces = []
        nesting = 0
        cursor = 0
        while depth < 4 and cursor < len(expression):
            character = expression[cursor]
            if character in "\"'`":
                end = cursor + 1
                while end < len(expression):
                    if expression[end] == "\\":
                        end += 2
                    elif expression.startswith("${", end) and character == "`":
                        spans = _fabric_app_interpolations(expression[end:])
                        if not spans:
                            raise ValueError("Invalid nested JavaScript interpolation.")
                        end += spans[0][1]
                    elif expression[end] == character:
                        break
                    else:
                        end += 1
                if end >= len(expression):
                    raise ValueError("Unterminated JavaScript branch literal.")
                body = expression[cursor + 1:end]
                if nesting == 0:
                    if character == "`":
                        for start, stop, nested in reversed(_fabric_app_interpolations(body)):
                            body = body[:start] + expand_expression(nested, depth + 1) + body[stop:]
                        pieces.append(_decode_javascript_string(body))
                    else:
                        body = _decode_javascript_string(body)
                        if re.search(r"(?<![\w.])[A-Z][A-Z0-9.]{2,}\s*\(|(?<![\w'\]])\[[A-Za-z_][^\]]*\]", body):
                            pieces.append(body)
                cursor = end + 1
                continue
            if character in "([{":
                nesting += 1
            elif character in ")]}":
                nesting -= 1
            cursor += 1
        return " " + " ".join(pieces) + " " if pieces else marker

    for expression in sorted(expressions, key=len, reverse=True):
        text = text.replace("${" + expression + "}", expand_expression(expression))
    if (expressions or query["Evidence"] == "DynamicTemplate") and "${" in text:
        raise ValueError("A JavaScript interpolation could not be separated from the DAX.")
    lexer = re.compile(
        r'(?P<space>\s+)|(?P<comment>//[^\r\n]*|--[^\r\n]*|/\*[\s\S]*?\*/)'
        r'|(?P<string>"(?:[^"]|"")*")|(?P<table>\'(?:[^\']|\'\')*\')'
        r'|(?P<field>\[(?:[^\]]|\]\])*\])|(?P<word>[^\W\d][\w.]*)'
        r'|(?P<number>\d+(?:\.\d+)?)|(?P<punct>[^\s])'
    )
    tokens = []
    position = 0
    while position < len(text):
        match = lexer.match(text, position)
        if match is None:
            raise ValueError(f"Invalid DAX token at position {position}.")
        position = match.end()
        kind, value = match.lastgroup, match[0]
        if kind in ("space", "comment"):
            continue
        if kind == "punct" and value in ('"', "'", "["):
            if fragment:
                continue
            raise ValueError(f"Unterminated DAX identifier or string at position {match.start()}.")
        if value == "/" and text[position:position + 1] == "*":
            raise ValueError("Unterminated DAX comment.")
        if kind in ("string", "table", "field"):
            delimiter = {"string": '"', "table": "'", "field": "]"}[kind]
            value = value[1:-1].replace(delimiter * 2, delimiter)
        tokens.append((kind, value))

    def token(index):
        return tokens[index] if 0 <= index < len(tokens) else ("", "")

    def word(index):
        return token(index)[1].casefold()

    variables = set()
    local_measures = set()
    definitions = set()
    for index, (kind, value) in enumerate(tokens):
        if kind != "word":
            continue
        if value.casefold() == "var" and token(index + 1)[0] == "word":
            variables.add(word(index + 1))
        if value.casefold() in ("column", "table", "function") and index > 0 and word(index - 1) != "(":
            raise ValueError("Query-scoped COLUMN/TABLE/FUNCTION definitions require engine validation.")
        if value.casefold() == "measure" and token(index + 2)[0] == "field":
            local_measures.add(("", word(index + 2)))
            local_measures.add((word(index + 1), word(index + 2)))
            definitions.update((index + 1, index + 2))
    depths = []
    depth = 0
    for kind, value in tokens:
        depths.append(depth)
        if kind == "punct":
            depth += int(value in ("(", "{")) - int(value in (")", "}"))
    variable_ranges = {}
    for index in range(len(tokens) - 3):
        if token(index)[0] != "word" or word(index) != "var" or word(index + 2) != "=":
            continue
        end = index + 3
        while end < len(tokens):
            if depths[end] < depths[index] or (
                depths[end] == depths[index]
                and ((token(end)[0] == "word" and word(end) in ("var", "return", "evaluate")) or word(end) in (")", "}"))
            ):
                break
            end += 1
        variable_ranges.setdefault(word(index + 1), []).append((index + 3, end))

    def reachable(start, end):
        ranges = [(start, end)]
        seen = set()
        cursor = 0
        while cursor < len(ranges):
            first, last = ranges[cursor]
            cursor += 1
            for index in range(first, last):
                name = word(index)
                candidates = variable_ranges.get(name, [])
                if token(index)[0] == "word" and name not in seen and len(candidates) == 1:
                    seen.add(name)
                    ranges.extend(candidates)
        return ranges

    reserved = set((
        "DEFINE EVALUATE VAR MEASURE RETURN ORDER BY ASC DESC IN NOT AND OR TRUE FALSE INTEGER STRING DOUBLE BOOLEAN "
        "DATETIME CURRENCY VARIANT BLANK DAY WEEK MONTH QUARTER YEAR SECOND MINUTE HOUR SKIP DENSE BOTH NONE ONEWAY "
        "ONEWAY_LEFTFILTERSRIGHT ONEWAY_RIGHTFILTERSLEFT DEFAULT FIRST LAST KEEP IGNORE STRICT RELAXED EXTENDING PRECISE "
        "BLANKS ANCHORED START AT ABS REL"
    ).casefold().split())
    iterators = set("FILTER SUMX AVERAGEX MINX MAXX COUNTX COUNTAX PRODUCTX CONCATENATEX ADDCOLUMNS SELECTCOLUMNS RANKX GENERATE".casefold().split())
    table_first = iterators | set("COUNTROWS VALUES DISTINCT ALL ALLNOBLANKROW ALLSELECTED ALLEXCEPT REMOVEFILTERS SUMMARIZE GROUPBY CALCULATETABLE RELATEDTABLE TREATAS".casefold().split())
    all_table_args = set("UNION INTERSECT EXCEPT CROSSJOIN GENERATE GENERATEALL NATURALINNERJOIN NATURALLEFTOUTERJOIN".casefold().split())
    aliases = {}
    frames = []
    references = []
    output_ranges = []
    ordering = False
    opaque = bool(expressions and marker in text)
    for index, (kind, value) in enumerate(tokens):
        previous_kind, previous = token(index - 1)
        next_kind, next_value = token(index + 1)
        lowered = value.casefold()
        if kind == "word" and lowered == "evaluate":
            ordering = False
            end = index + 1
            while end < len(tokens) and not (depths[end] == 0 and token(end)[0] == "word" and word(end) in ("order", "evaluate")):
                end += 1
            output_ranges = reachable(index + 1, end)
        if kind == "word" and lowered == "by" and previous.casefold() == "order":
            ordering = True
        if kind == "punct" and value == "(":
            frame = {"function": previous.casefold(), "argument": 0, "braces": 0, "table": "", "inputs": set(), "start": index, "end": -1}
            frames.append(frame)
            if frame["function"] == "generateseries":
                aliases.setdefault("value", []).append(frame)
            continue
        if kind == "punct" and value == ")":
            if not frames:
                if fragment:
                    continue
                raise ValueError("Unbalanced DAX parentheses.")
            frames.pop()["end"] = index
            continue
        frame = frames[-1] if frames else None
        if frame and kind == "punct":
            if value == "{":
                frame["braces"] += 1
                if previous_kind == "punct" and previous in ("(", ","):
                    constructor_depth = 0
                    for end in range(index, len(tokens)):
                        if token(end)[0] != "punct":
                            continue
                        constructor_depth += int(word(end) == "{") - int(word(end) == "}")
                        if constructor_depth == 0:
                            aliases.setdefault("value", []).append({"start": index, "end": end})
                            break
            elif value == "}":
                frame["braces"] -= 1
            elif value == "," and frame["braces"] == 0:
                frame["argument"] += 1
        if frame and frame["argument"] == 0 and previous == "(" and kind in ("table", "word") and next_value != "(":
            if lowered not in variables:
                frame["table"] = value
        if kind == "word" and lowered in variables and next_value != "(" and previous.casefold() != "var":
            for active in frames:
                if active["argument"] == 0:
                    active["inputs"].add(lowered)
        if frame and kind == "string" and frame["braces"] == 0 and previous in ("(", ","):
            function, argument = frame["function"], frame["argument"]
            if (
                (function in ("row", "datatable") and argument % 2 == 0)
                or (function in ("selectcolumns", "addcolumns") and argument % 2 == 1)
                or function in ("summarize", "summarizecolumns", "groupby", "rollupaddissubtotal")
            ):
                aliases.setdefault(lowered, []).append(frame)
        if index in definitions:
            continue
        if next_kind != "field" and (
            kind == "table" or (
                kind == "word" and lowered not in reserved and lowered not in variables
                and next_value != "(" and previous.casefold() != "var" and not re.fullmatch(r"__[A-Z][A-Z0-9_]*__", value)
            )
        ):
            required = previous_kind == "word" and previous.casefold() == "evaluate"
            if frame and previous_kind == "punct" and previous in ("(", ","):
                required = required or (
                    frame["argument"] == 0 and frame["function"] in table_first
                    or frame["function"] in all_table_args
                    or frame["function"] == "topn" and frame["argument"] == 1
                )
            if not (expressions and value == marker and not required) and not (fragment and kind != "table"):
                references.append({
                    "kind": "Table" if kind == "table" or required else "PossibleTable",
                    "table": value, "name": "", "context": "", "alias": False,
                    "dynamic": bool(expressions and marker in value), "local": opaque and kind == "word"
                })
        if kind != "field":
            continue
        qualified = previous_kind in ("table", "word") and previous.casefold() not in reserved
        table = previous if qualified else ""
        if (table.casefold(), lowered) in local_measures:
            continue
        context = next((active["table"] for active in reversed(frames) if active["table"] and active["function"] in iterators), "")
        visible = False
        if not qualified and lowered in aliases:
            visible_ranges = list(output_ranges) if ordering else []
            if not ordering:
                for active in frames:
                    visible_ranges.append((active["start"], index))
                    for variable in active["inputs"]:
                        if len(variable_ranges.get(variable, [])) == 1:
                            visible_ranges.extend(reachable(*variable_ranges[variable][0]))
            visible = any(
                definition["end"] >= 0 and definition["end"] < index
                and any(first <= definition["start"] and definition["end"] <= last for first, last in visible_ranges)
                for definition in aliases[lowered]
            )
        references.append({
            "kind": "Field", "table": table, "name": value, "context": context, "alias": visible,
            "dynamic": bool(expressions and (marker in table or marker in value)), "local": opaque and not table
        })
    if frames and not fragment:
        raise ValueError("Unbalanced DAX parentheses.")
    for reference in list(references):
        if reference["kind"] == "Field" and reference["table"] and marker not in reference["table"] and reference["name"] == marker:
            references.extend({
                "kind": "Field", "table": reference["table"], "name": candidate,
                "context": "", "alias": False, "dynamic": False, "local": False, "catalog": True
            } for candidate in query.get("TemplateFieldCatalog", []))
    return references


def _fabric_app_query_dependencies(queries, model_objects, app_models, datasets):
    """Resolve direct references only within each app's configured workspace/model pairs."""
    fragments = ("DaxFragment", "ConfigExpression")

    def model_key(row):
        return (row.get("ModelWorkspaceId", "").casefold(), row.get("ModelId", "").casefold())

    def app_key(row):
        return (row.get("AppWorkspaceId", row.get("WorkspaceId", "")).casefold(), row["AppId"].casefold())

    scopes = {}
    configured = set()
    for mapping in app_models:
        key = model_key(mapping)
        if all(key):
            scopes.setdefault(app_key(mapping), []).append(mapping)
            configured.add(key)
    dataset_workspaces = {}
    for dataset in datasets:
        dataset_workspaces.setdefault(dataset["DatasetId"].casefold(), set()).add(dataset["WorkspaceId"].casefold())
    models = {}
    for row in model_objects:
        object_type = row.get("Type", "")
        if object_type.endswith("Column"):
            object_type = "Column"
        if object_type not in ("Table", "Column", "Measure") or not row.get("ModelID"):
            continue
        model_id = row["ModelID"].casefold()
        workspace_id = row.get("ModelWorkspaceId") or row.get("WorkspaceId", "")
        if not workspace_id and len(dataset_workspaces.get(model_id, ())) == 1:
            workspace_id = next(iter(dataset_workspaces[model_id]))
        key = (workspace_id.casefold(), model_id)
        if key not in configured:
            continue
        model = models.setdefault(key, {"objects": {}, "fields": {}, "names": {}, "name": row.get("ModelName", "")})
        table, name = row.get("Table", ""), row.get("Name", "")
        object_key = (object_type, table.casefold(), name.casefold())
        object_row = {"key": object_key, "type": object_type, "table": table, "name": name}
        model["objects"][object_key] = object_row
        if object_type in ("Column", "Measure"):
            model["fields"][(table.casefold(), name.casefold())] = object_row
            model["names"].setdefault((object_type, name.casefold()), {})[object_key] = object_row

    def resolve(reference, key):
        model = models.get(key)
        if not model or reference["dynamic"]:
            return None
        table, name = reference["table"].casefold(), reference["name"].casefold()
        if reference["kind"] in ("Table", "PossibleTable"):
            return model["objects"].get(("Table", table, table))
        if not table and reference["alias"]:
            return None
        if table:
            return model["fields"].get((table, name))
        candidates = dict(model["names"].get(("Measure", name), {}))
        column_key = ("Column", reference["context"].casefold(), name)
        if reference["context"] and column_key in model["objects"]:
            candidates[column_key] = model["objects"][column_key]
        return next(iter(candidates.values())) if len(candidates) == 1 else None

    def references(query):
        return _fabric_app_dax_references(query)

    def explicit_references(refs):
        explicit = [
            reference for reference in refs
            if not reference["dynamic"] and not reference["local"] and not reference.get("catalog")
            and not reference["table"].startswith("__")
            and (reference["kind"] == "Table" or reference["kind"] == "Field" and (reference["table"] or not reference["alias"]))
        ]
        explicit.extend(
            dict(reference, kind="Table", name="", dynamic=False)
            for reference in refs if reference["kind"] == "Field" and reference["dynamic"]
            and reference["table"] and "__ImpactIQDynamicExpression__" not in reference["table"]
            and not reference.get("catalog")
        )
        return explicit

    def fit(refs, key):
        matched = missing = 0
        for reference in refs:
            if resolve(reference, key):
                matched += 1
            elif reference["kind"] == "Table" or reference["table"]:
                missing += 1
        return matched, missing

    def fits(refs, key, evidence):
        matched, missing = fit(refs, key)
        return not missing and (evidence != "ConfigExpression" or matched > 0)

    def candidates(query):
        unique = {}
        for mapping in scopes.get(app_key(query), []):
            key = model_key(mapping)
            if key in models and (not query["ConnectionAlias"] or mapping["ConnectionAlias"] == query["ConnectionAlias"]):
                unique.setdefault(key, mapping)
        return unique

    def mapped_copy(query, mapping):
        copy = dict(query)
        for field in ("ConnectionAlias", "ModelId", "ModelName", "ModelWorkspaceId", "ModelWorkspaceName"):
            copy[field] = mapping[field]
        copy["ModelMappingEvidence"] = "ObjectMatch"
        return copy

    def label(key):
        return models.get(key, {}).get("name") or "/".join(key)

    def others(reference, key, query):
        if reference["dynamic"] or reference["local"]:
            return []
        keys = dict.fromkeys(model_key(mapping) for mapping in scopes.get(app_key(query), []))
        return [label(other) for other in keys if other != key and resolve(reference, other)][:5]

    items = []
    for query in queries:
        try:
            refs = references(query)
            parse_error = ""
        except ValueError as error:
            refs, parse_error = [], str(error)
        explicit = explicit_references(refs)
        variants = [query]
        partial = False
        if not all(model_key(query)) and not parse_error:
            available = candidates(query)
            chosen = {
                key: mapping for key, mapping in available.items()
                if fit(explicit, key)[0] > 0 and fits(explicit, key, query["Evidence"])
            }
            if not chosen and query["Evidence"] not in fragments:
                chosen = {key: mapping for key, mapping in available.items() if fit(explicit, key)[0] > 0}
                partial = bool(chosen)
            if chosen:
                variants = [mapped_copy(query, mapping) for mapping in chosen.values()]
        group = tuple(query[field] for field in ("WorkspaceId", "AppId", "SourceUrl", "QuerySymbol", "Evidence", "QueryText"))
        for variant in variants:
            key = model_key(variant)
            scope_keys = {model_key(mapping) for mapping in scopes.get(app_key(variant), [])}
            items.append({
                "query": variant, "key": key, "configured": key in scope_keys,
                "refs": refs, "explicit": explicit, "error": parse_error,
                "group": group, "partial": partial, "drop": False, "selection": "",
                "rejected": "", "fitting": "", "unlinked": False
            })
    groups = {}
    for item in items:
        groups.setdefault(item["group"], []).append(item)
    for group in groups.values():
        available = [item for item in group if item["configured"] and item["key"] in models and not item["error"]]
        if not available:
            continue
        query = available[0]["query"]
        explicit = available[0]["explicit"]
        keys = list(dict.fromkeys(item["key"] for item in available))
        fitting = [key for key in keys if fits(explicit, key, query["Evidence"])]
        rejected = [key for key in keys if key not in fitting]
        selection = (
            "NoCandidateFits" if not fitting else "" if len(keys) < 2 else
            "AmbiguousModel" if not rejected else "ObjectMatch" if len(fitting) == 1 else "ObjectMatchMultiple"
        )
        for item in available:
            item["selection"] = "PartialMatch" if item["partial"] else selection
            item["rejected"] = "; ".join(label(key) for key in rejected) if fitting else ""
            item["drop"] = bool(fitting and item["key"] in rejected)
        if not fitting and query["Evidence"] in fragments:
            homes = {
                model_key(mapping): mapping for mapping in scopes.get(app_key(query), [])
                if model_key(mapping) in models and fit(explicit, model_key(mapping))[0] > 0
                and fits(explicit, model_key(mapping), query["Evidence"])
            }
            if len(homes) == 1:
                mapping = next(iter(homes.values()))
                available[0].update(
                    query=mapped_copy(query, mapping), key=model_key(mapping),
                    selection="ReassignedByObjectMatch", rejected="; ".join(label(key) for key in keys)
                )
                for extra in available[1:]:
                    extra["drop"] = True
        unlinked_seen = False
        for item in available:
            if item["drop"]:
                continue
            if query["Evidence"] == "ConfigExpression" and not any(
                resolve(reference, model_key(mapping))
                for reference in explicit for mapping in scopes.get(app_key(query), [])
            ):
                item["drop"] = unlinked_seen
                item["unlinked"] = True
                unlinked_seen = True
            if not fits(explicit, item["key"], query["Evidence"]):
                item["fitting"] = "; ".join(
                    label(key) for key in dict.fromkeys(model_key(mapping) for mapping in scopes.get(app_key(query), []))
                    if key != item["key"] and key in models and fit(explicit, key)[0] > 0 and fits(explicit, key, query["Evidence"])
                )
    exported, edges, statuses = [], [], []
    incomplete_reasons = {"RuntimeIdentifier", "UnexpandedTemplate", "FragmentContext", "OtherModelBranch"}
    for item in items:
        if item["drop"]:
            continue
        query, key = item["query"], item["key"]
        identity = [query[field] for field in (
            "WorkspaceId", "AppId", "SourceUrl", "QuerySymbol", "ConnectionAlias",
            "ModelWorkspaceId", "ModelId", "QueryText"
        )]
        query_id = hashlib.sha256(json.dumps(identity, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
        public = {field: query.get(field, default) for field, default in ALL_TABLE_SCHEMAS["FabricAppQueries"].items()}
        public.update(QueryId=query_id, ModelSelection=item["selection"], RejectedModels=item["rejected"], FittingModels=item["fitting"])
        exported.append(public)
        status = "ResolvedStaticReferences"
        reason = detail = ""
        if not all(key):
            status, reason, detail = "MissingModelMapping", "NoModelMapping", "The query has no unambiguous semantic-model mapping."
        elif not item["configured"]:
            status, reason, detail = "MissingModelMapping", "ModelNotConfigured", "The exact workspace/model pair is not configured for this app."
        elif key not in models:
            status, reason, detail = "MissingModelMetadata", "MissingModelMetadata", "No model-object metadata was extracted for this exact workspace/model pair."
        refs = item["refs"]
        unlinked = item["unlinked"] or (
            query["Evidence"] == "ConfigExpression" and not all(key)
            and not any(others(reference, ("", ""), query) for reference in refs)
        )
        if unlinked:
            status = "UnlinkedConfigExpression"
        direct = set()
        seen_edges = set()
        unresolved = incomplete = 0
        if not unlinked:
            if item["error"]:
                refs = [{"kind": "Invalid", "table": "", "name": "", "context": "", "alias": False, "dynamic": False, "local": False}]
            elif detail and not refs:
                refs = [{"kind": "Field", "table": "", "name": "", "context": "", "alias": False, "dynamic": False, "local": False}]
            for reference in refs:
                target = resolve(reference, key) if not detail and not item["error"] else None
                if reference.get("catalog") and not target:
                    continue
                if not target and reference["kind"] == "Field" and not reference["table"] and reference["alias"]:
                    continue
                edge_reason, edge_detail, other_models = "", "", []
                if target is None:
                    if item["error"]:
                        edge_reason, edge_detail = "ParseError", item["error"]
                    elif detail:
                        edge_reason, edge_detail = reason, detail
                    elif reference["dynamic"]:
                        edge_reason = "RuntimeIdentifier"
                    elif reference["local"]:
                        edge_reason = "UnexpandedTemplate"
                    elif reference["kind"] in ("Table", "PossibleTable"):
                        edge_reason = "TableMissing"
                    elif reference["table"]:
                        table = reference["table"].casefold()
                        edge_reason = "FieldMissing" if ("Table", table, table) in models[key]["objects"] else "TableMissing"
                    else:
                        candidate_count = len(models[key]["names"].get(("Measure", reference["name"].casefold()), {}))
                        candidate_count += int(("Column", reference["context"].casefold(), reference["name"].casefold()) in models[key]["objects"])
                        edge_reason = (
                            "AmbiguousReference" if candidate_count > 1 else
                            "FragmentContext" if query["Evidence"] == "DaxFragment" else "UnqualifiedNotFound"
                        )
                    if item["partial"] and edge_reason in ("TableMissing", "FieldMissing", "UnqualifiedNotFound"):
                        edge_reason = "OtherModelBranch"
                    other_models = others(reference, key, query)
                    if not edge_detail:
                        edge_detail = {
                            "RuntimeIdentifier": "The table or field name is chosen at runtime; no model object was guessed.",
                            "UnexpandedTemplate": "This name may be defined by an unexpanded JavaScript fragment.",
                            "FragmentContext": "An unqualified fragment name may be a row-context or generated column.",
                            "OtherModelBranch": "This inferred candidate model matches only part of the query.",
                            "AmbiguousReference": "More than one model object matches this unqualified name; no object was guessed."
                        }.get(edge_reason, f"Reference {reference['table']!r}[{reference['name']}] was not found in model {label(key)!r}.")
                    if other_models:
                        edge_detail += " The exact reference exists in: " + "; ".join(other_models) + "."
                    target = {
                        "type": "Table" if reference["kind"] in ("Table", "PossibleTable") else "Unknown",
                        "table": reference["table"], "name": reference["name"] or reference["table"]
                    }
                kind = "Catalog field reference" if reference.get("catalog") else "Direct query reference"
                edge_key = (target["type"], target["table"].casefold(), target["name"].casefold(), kind)
                if edge_key in seen_edges:
                    continue
                seen_edges.add(edge_key)
                if edge_reason:
                    unresolved += 1
                    incomplete += int(edge_reason in incomplete_reasons)
                    if item["partial"]:
                        continue
                elif kind == "Direct query reference":
                    direct.add(edge_key)
                edge = {field: query[field] for field in (
                    "WorkspaceId", "WorkspaceName", "AppId", "AppName", "QuerySymbol",
                    "ConnectionAlias", "ModelWorkspaceId", "ModelWorkspaceName", "ModelId", "ModelName"
                )}
                edge.update(
                    QueryId=query_id, ObjectName=query["QuerySymbol"], ObjectType="Query",
                    DependsOn=target["name"], DependsOnType=target["type"], DependsOnTable=target["table"],
                    DependencyKind=kind, DependencyDepth=1, Resolution="Unresolved" if edge_reason else "Resolved",
                    Detail=edge_detail, ReasonCode=edge_reason, ExistsInOtherModels="; ".join(other_models)
                )
                edges.append(edge)
            if not detail:
                status = (
                    "UnresolvedReferences" if unresolved > incomplete else
                    "PartialFragment" if query["Evidence"] in fragments else
                    "PartialDynamicTemplate" if query["Evidence"] == "DynamicTemplate" else
                    "PartialComposition" if unresolved else "ResolvedStaticReferences"
                )
        coverage = (
            "A bracketed name that matches no object in this app's configured models with available metadata. No dependency was recorded."
            if unlinked else
            "Inferred candidate model: only metadata-matched dependencies are listed. Unmatched/runtime references are omitted from edges but counted. This is not a confirmed execution mapping."
            if item["partial"] else
            "Direct metadata-matched query references only. Measure/formula dependencies and inferred home tables are excluded. Runtime JavaScript and unvisited assets are not proven by this extract."
        )
        statuses.append({
            "QueryId": query_id, "AppId": query["AppId"], "AppName": query["AppName"],
            "QuerySymbol": query["QuerySymbol"], "ModelId": query["ModelId"], "Status": status,
            "DirectObjectCount": len(direct), "UnresolvedCount": unresolved, "IncompleteCount": incomplete,
            "ModelSelection": item["selection"], "FittingModels": item["fitting"], "Coverage": coverage
        })
    return exported, edges, statuses


def _capture_fabric_app_queries(app_item, dataset_lookup, workspace_lookup):
    workspace_id = app_item["WorkspaceId"]
    workspace_name = app_item["WorkspaceName"]
    app_id = app_item["FabricItemID"]
    app_name = app_item["FabricItemName"]
    capture = {
        "WorkspaceId": workspace_id,
        "WorkspaceName": workspace_name,
        "AppId": app_id,
        "AppName": app_name,
        "CaptureStatus": "Failed",
        "CaptureError": "",
        "AssetsInspected": 0,
        "FailedAssets": 0,
        "SkippedAssets": 0
    }
    queries = []
    mappings = []
    warnings = []
    files = {}
    models = []
    stage = "Definition export"
    fabric_client = FabricRestClient()
    try:
        files = _fabric_app_definition_files(
            _get_fabric_app_definition(fabric_client, workspace_id, app_id)
        )
        try:
            mappings = _fabric_app_configured_models(files["rayfin.yml"].decode("utf-8-sig"))
        except Exception as error:
            warnings.append(f"Saved connector configuration could not be read: {error}")
        stage = "Saved frontend parsing"
        frontend = next((
            prefix for prefix in ("frontend/static-app/", "frontend/static/")
            if any(path.startswith(prefix) for path in files)
        ), None)
        if frontend is None:
            raise ValueError("No saved static-app or static frontend was found. Hosted assets will not be downloaded.")
        if frontend + "index.html" in files:
            parser = _FabricAppHtmlParser()
            parser.feed(files[frontend + "index.html"].decode("utf-8-sig"))
            capture["FailedAssets"] += parser.inline_script_count + int(parser.has_base)
            if parser.inline_script_count or parser.has_base:
                warnings.append("Inline scripts and HTML base URLs require manual review.")
        scripts = sorted(
            (path for path in files if path.startswith(frontend) and path.lower().endswith((".js", ".mjs"))),
            key=str.casefold
        )
        assets = []
        for path in scripts:
            capture["AssetsInspected"] += 1
            try:
                if len(files[path]) > 20 * 1024 * 1024:
                    raise ValueError("Script exceeds the 20 MB asset limit.")
                content = files[path].decode("utf-8-sig")
                if re.match(r"^\s*(?:<!doctype\s+html|<html\b)", content, re.IGNORECASE):
                    raise RuntimeError("Expected JavaScript but received HTML.")
                asset = {
                    "uri": "https://fabric-app.invalid/" + quote(path[len(frontend):], safe="/"),
                    "path": path, "catalog": {"queries": [], "constants": {}, "fieldCatalog": []}
                }
                if _fabric_app_needs_parsing(content):
                    asset["catalog"] = _extract_fabric_app_catalog(content)
                else:
                    asset["_source"] = content
                assets.append(asset)
            except Exception as error:
                capture["FailedAssets"] += 1
                warnings.append(f"Saved script {path!r} could not be inspected: {error}")
        try:
            _link_fabric_app_catalogs(assets)
        except Exception as error:
            warnings.append(f"Imported templates could not be linked across saved scripts: {error}")
        for asset in assets:
            catalog = asset["catalog"]
            for query in catalog["queries"]:
                for alias in query["connectionAliases"] or [""]:
                    queries.append({
                        "WorkspaceId": workspace_id, "WorkspaceName": workspace_name,
                        "AppId": app_id, "AppName": app_name, "QuerySymbol": query["symbol"],
                        "Evidence": query["evidence"], "QueryText": query["text"],
                        "SourceUrl": f"fabric-definition://{workspace_id}/{app_id}/" + quote(asset["path"], safe="/"),
                        "ConnectionAlias": alias, "ModelId": "", "ModelName": "",
                        "ModelWorkspaceId": "", "ModelWorkspaceName": "", "ModelMappingEvidence": "",
                        "UnexpandedSource": query["unexpandedSource"],
                        "TemplateExpressions": query["expressions"],
                        "TemplateValueExpressions": query["valueExpressions"],
                        "TemplateConstants": catalog["constants"],
                        "TemplateFieldCatalog": catalog["fieldCatalog"]
                    })
        if not queries:
            warnings.append("No DAX literals were found in inspected scripts; this does not prove absence of queries.")
    except Exception as error:
        warnings.append(f"{stage} failed: {error}")
    try:
        unique_mappings = {}
        for mapping in mappings:
            if not all(mapping[field] for field in ("connectionAlias", "modelWorkspaceId", "modelId")):
                continue
            key = (
                mapping["connectionAlias"],
                mapping["modelWorkspaceId"],
                mapping["modelId"],
                mapping["evidence"],
            )
            unique_mappings.setdefault(key, mapping)
        resolved_workspaces = {key.lower(): value for key, value in workspace_lookup.items()}
        resolved_datasets = {tuple(part.lower() for part in key): value for key, value in dataset_lookup.items()}
        for mapping in unique_mappings.values():
            model_workspace_id = mapping["modelWorkspaceId"]
            model_id = mapping["modelId"]
            if model_workspace_id not in resolved_workspaces:
                try:
                    workspace_metadata = _fabric_rest_json(
                        fabric_client, f"v1/workspaces/{model_workspace_id}"
                    )
                    if (
                        workspace_metadata.get("id", "").lower() == model_workspace_id.lower()
                        and workspace_metadata.get("displayName")
                    ):
                        resolved_workspaces[model_workspace_id] = workspace_metadata["displayName"]
                except Exception as error:
                    warnings.append(
                        f"Could not resolve model workspace {model_workspace_id}: {error}"
                    )
            dataset_key = (model_workspace_id, model_id)
            if dataset_key not in resolved_datasets:
                try:
                    model_metadata = _fabric_rest_json(
                        fabric_client,
                        f"v1/workspaces/{model_workspace_id}/items/{model_id}"
                    )
                    if (
                        model_metadata.get("id", "").lower() == model_id.lower()
                        and model_metadata.get("type") == "SemanticModel"
                        and model_metadata.get("displayName")
                    ):
                        resolved_datasets[dataset_key] = model_metadata["displayName"]
                except Exception as error:
                    warnings.append(
                        f"Could not resolve semantic model {model_id}: {error}"
                    )
            models.append({
                "AppWorkspaceId": workspace_id,
                "AppWorkspaceName": workspace_name,
                "AppId": app_id,
                "AppName": app_name,
                "ConnectionAlias": mapping["connectionAlias"],
                "ModelWorkspaceId": model_workspace_id,
                "ModelWorkspaceName": resolved_workspaces.get(model_workspace_id, ""),
                "ModelId": model_id,
                "ModelName": resolved_datasets.get(dataset_key, ""),
                "Evidence": mapping["evidence"]
            })

        queries = _map_fabric_app_queries(queries, models)
        if not models:
            warnings.append("No semantic-model targets were discovered in the saved connector configuration; query model fields remain blank.")
    except Exception as error:
        warnings.append(f"Model mapping failed: {error}")
    capture["SkippedAssets"] = capture["FailedAssets"]
    capture["CaptureStatus"] = ("Partial" if models or queries else "Failed") if warnings else "StaticAssetsInspected"
    capture["CaptureError"] = " ".join(warnings)
    return capture, models, queries

# ==============================================================  
# PARALLEL API HELPERS FOR PERFORMANCE
# ==============================================================
# These helpers enable parallel fetching of dataset details
# which significantly reduces total extraction time.

# Use the configured parallel worker setting
MAX_WORKERS = MAX_PARALLEL_WORKERS

def fetch_dataset_details(client, ws_id, ws_name, dataset_id, dataset_name):
    """Fetch dataset sources, refresh history, and refresh schedule in parallel"""
    sources = []
    refreshes = []
    schedules = []
    errors = []
    
    # Fetch dataset sources
    try:
        datasources_url = f"v1.0/myorg/groups/{ws_id}/datasets/{dataset_id}/datasources"
        response = client.get(datasources_url)
        if response.status_code == 200:
            for datasource in response.json().get('value', []):
                sources.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DatasetId": dataset_id,
                    "DatasetName": dataset_name,
                    "DatasetDatasourceType": datasource.get("datasourceType", ""),
                    "DatasetDatasourceId": datasource.get("datasourceId", ""),
                    "DatasetDatasourceGatewayId": datasource.get("gatewayId", ""),
                    "DatasetDatasourceConnectionDetails": serialize_json(datasource.get("connectionDetails"))
                })
    except Exception as e:
        errors.append(f"datasources: {e}")
    
    # Fetch dataset refresh history
    try:
        refresh_url = f"v1.0/myorg/groups/{ws_id}/datasets/{dataset_id}/refreshes"
        response = client.get(refresh_url)
        if response.status_code == 200:
            for refresh in response.json().get('value', []):
                refreshes.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DatasetId": dataset_id,
                    "DatasetName": dataset_name,
                    "DatasetRefreshRequestId": refresh.get("requestId", ""),
                    "DatasetRefreshId": refresh.get("id", ""),
                    "DatasetRefreshStartTime": refresh.get("startTime", ""),
                    "DatasetRefreshEndTime": refresh.get("endTime", ""),
                    "DatasetRefreshStatus": refresh.get("status", ""),
                    "DatasetRefreshType": refresh.get("refreshType", "")
                })
    except Exception as e:
        errors.append(f"refresh history: {e}")
    
    # Fetch dataset refresh schedule
    try:
        schedule_url = f"v1.0/myorg/groups/{ws_id}/datasets/{dataset_id}/refreshSchedule"
        response = client.get(schedule_url)
        if response.status_code == 200:
            schedule_data = response.json()
            
            # Get base properties
            enabled = schedule_data.get("enabled", False)
            timezone = schedule_data.get("localTimeZoneId", "")
            notify_option = schedule_data.get("notifyOption", "")
            
            # Get days and times arrays, with fallback to [None] if empty/missing
            days = schedule_data.get("days", [])
            if not days:
                days = [None]
            
            times = schedule_data.get("times", [])
            if not times:
                times = [None]
            
            # Create separate rows for each day-time combination (cross join)
            for day in days:
                for time in times:
                    schedules.append({
                        "WorkspaceId": ws_id,
                        "WorkspaceName": ws_name,
                        "DatasetId": dataset_id,
                        "DatasetName": dataset_name,
                        "DatasetRefreshScheduleEnabled": str(bool(enabled)),
                        "DatasetRefreshScheduleLocalTimeZoneId": timezone,
                        "DatasetRefreshScheduleNotifyOption": notify_option,
                        "DatasetRefreshScheduleDay": day if day else "",
                        "DatasetRefreshScheduleTime": time if time else ""
                    })
    except Exception as e:
        # Log error but continue - not all datasets have refresh schedules configured
        errors.append(f"refresh schedule: {e}")
    
    return sources, refreshes, schedules, errors

def fetch_dataflow_details(client, ws_id, ws_name, dataflow_id, dataflow_name):
    """Fetch dataflow sources and refresh history in parallel"""
    sources = []
    refreshes = []
    errors = []
    
    # Fetch dataflow sources
    try:
        sources_url = f"v1.0/myorg/groups/{ws_id}/dataflows/{dataflow_id}/datasources"
        response = client.get(sources_url)
        if response.status_code == 200:
            for source in response.json().get('value', []):
                sources.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DataflowId": dataflow_id,
                    "DataflowName": dataflow_name,
                    "DataflowDatasourceType": source.get("datasourceType", ""),
                    "DataflowDatasourceId": source.get("datasourceId", ""),
                    "DataflowDatasourceGatewayId": source.get("gatewayId", ""),
                    "DataflowDatasourceConnectionDetails": serialize_json(source.get("connectionDetails"))
                })
    except Exception as e:
        errors.append(f"datasources: {e}")
    
    # Fetch dataflow refresh history (transactions)
    try:
        refresh_url = f"v1.0/myorg/groups/{ws_id}/dataflows/{dataflow_id}/transactions"
        response = client.get(refresh_url)
        if response.status_code == 200:
            for refresh in response.json().get('value', []):
                refreshes.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DataflowId": dataflow_id,
                    "DataflowName": dataflow_name,
                    "DataflowRefreshRequestId": refresh.get("requestId", ""),
                    "DataflowRefreshId": refresh.get("id", ""),
                    "DataflowRefreshStartTime": refresh.get("startTime", ""),
                    "DataflowRefreshEndTime": refresh.get("endTime", ""),
                    "DataflowRefreshStatus": refresh.get("status", ""),
                    "DataflowRefreshType": refresh.get("refreshType", ""),
                    "DataflowErrorInfo": serialize_json(refresh.get("errorInfo"))
                })
    except Exception as e:
        errors.append(f"refresh history: {e}")
    
    return sources, refreshes, errors

# ==============================================================  
# GET WORKSPACES
# ==============================================================

log("Fetching workspaces...")
workspaces_df = fabric.list_workspaces()

if not SCAN_ALL_WORKSPACES:
    workspaces_df = workspaces_df[workspaces_df["Name"].isin(WORKSPACE_NAMES)]
    if workspaces_df.empty:
        raise ValueError(f"No workspaces found matching: {WORKSPACE_NAMES}")
    log(f"Filtering to workspaces: {WORKSPACE_NAMES}")

log(f"Workspace count: {len(workspaces_df)}")

# Build workspaces_info with renamed columns
for _, ws_row in workspaces_df.iterrows():
    workspaces_info.append({
        "WorkspaceId": safe_get(ws_row, "Id"),
        "WorkspaceName": safe_get(ws_row, "Name"),
        "WorkspaceType": safe_get(ws_row, "Type"),
        "WorkspaceCapacityId": safe_get(ws_row, "Capacity Id")
    })

log(f"✓ Workspaces collected: {len(workspaces_info)}\n")

# ==============================================================  
# EXTRACT ENVIRONMENT METADATA
# ==============================================================

# Create a single REST client instance to reuse
client = FabricRestClient()

for ws_info in workspaces_info:
    ws_name = ws_info["WorkspaceName"]
    ws_id = ws_info["WorkspaceId"]
    
    log(f"\nProcessing workspace: {ws_name} | Elapsed: {elapsed_min():.2f} min")

    # -------------------- DATASETS (with parallel detail fetching) --------------------
    try:
        log(f"  Fetching datasets...")
        datasets_df = fabric.list_datasets(workspace=ws_name)
        
        if datasets_df is not None and not datasets_df.empty:
            log(f"  Datasets found: {len(datasets_df)}")
            
            # Collect dataset basic info first
            dataset_tasks = []
            for _, ds_row in datasets_df.iterrows():
                dataset_id = safe_get(ds_row, "Dataset ID")
                dataset_name = safe_get(ds_row, "Dataset Name")
                
                # Store in lookup
                dataset_name_lookup[dataset_id] = dataset_name
                
                datasets_info.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DatasetId": dataset_id,
                    "DatasetName": dataset_name,
                    "DatasetDescription": safe_get(ds_row, "Description"),
                    "DatasetWebUrl": safe_get(ds_row, "Web URL"),
                    "DatasetConfiguredBy": safe_get(ds_row, "Configured By"),
                    "DatasetIsRefreshable": str(bool(safe_get(ds_row, "Is Refreshable", False))),
                    "DatasetTargetStorageMode": safe_get(ds_row, "Target Storage Mode"),
                    "DatasetCreatedDate": safe_get(ds_row, "Created Date")
                })
                
                dataset_tasks.append((dataset_id, dataset_name))
            
            # Fetch dataset details in parallel
            log(f"  Fetching dataset details in parallel (max {MAX_WORKERS} workers)...")
            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                futures = {
                    executor.submit(fetch_dataset_details, client, ws_id, ws_name, ds_id, ds_name): (ds_id, ds_name)
                    for ds_id, ds_name in dataset_tasks
                }
                for future in as_completed(futures):
                    try:
                        sources, refreshes, schedules, errors = future.result()
                        dataset_sources_info.extend(sources)
                        dataset_refresh_history.extend(refreshes)
                        dataset_refresh_schedule.extend(schedules)
                        if errors:
                            ds_id, ds_name = futures[future]
                            for err in errors:
                                log(f"    Warning ({ds_name}): {err}")
                    except Exception as e:
                        ds_id, ds_name = futures[future]
                        log(f"    Error fetching details for {ds_name}: {e}")
        else:
            log(f"  No datasets found")
            
    except Exception as e:
        log(f"  ERROR fetching datasets: {e}")

    # -------------------- DATAFLOWS (with parallel detail fetching) --------------------
    try:
        log(f"  Fetching dataflows...")
        dataflows_url = f"v1.0/myorg/groups/{ws_id}/dataflows"
        response = client.get(dataflows_url)
        
        if response.status_code == 200:
            dataflows = response.json().get('value', [])
            log(f"  Dataflows found: {len(dataflows)}")
            
            # Collect dataflow basic info first
            dataflow_tasks = []
            for dataflow in dataflows:
                dataflow_id = dataflow.get("objectId", "")
                dataflow_name = dataflow.get("name", "")
                
                # Store in lookup
                if dataflow_id:
                    dataflow_name_lookup[dataflow_id] = dataflow_name
                
                dataflows_info.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DataflowId": dataflow_id,
                    "DataflowName": dataflow_name,
                    "DataflowDescription": dataflow.get("description", ""),
                    "DataflowConfiguredBy": dataflow.get("configuredBy", ""),
                    "DataflowModifiedBy": dataflow.get("modifiedBy", ""),
                    "DataflowModifiedDateTime": dataflow.get("modifiedDateTime", ""),
                    "DataflowJsonURL": dataflow.get("modelUrl", ""),
                    "DataflowGeneration": dataflow.get("generation", "")
                })
                
                dataflow_tasks.append((dataflow_id, dataflow_name))
            
            # Fetch dataflow details in parallel
            if dataflow_tasks:
                log(f"  Fetching dataflow details in parallel (max {MAX_WORKERS} workers)...")
                with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                    futures = {
                        executor.submit(fetch_dataflow_details, client, ws_id, ws_name, df_id, df_name): (df_id, df_name)
                        for df_id, df_name in dataflow_tasks
                    }
                    for future in as_completed(futures):
                        try:
                            sources, refreshes, errors = future.result()
                            dataflow_sources_info.extend(sources)
                            dataflow_refresh_history.extend(refreshes)
                            if errors:
                                df_id, df_name = futures[future]
                                for err in errors:
                                    log(f"    Warning ({df_name}): {err}")
                        except Exception as e:
                            df_id, df_name = futures[future]
                            log(f"    Error fetching details for {df_name}: {e}")
        else:
            log(f"  No dataflows found")
    except Exception as e:
        log(f"  ERROR fetching dataflows: {e}")

    # -------------------- FABRIC ITEMS --------------------
    try:
        log(f"  Fetching Fabric items...")
        items_url = f"v1/workspaces/{ws_id}/items"
        response = client.get(items_url)
        
        if response.status_code == 200:
            items = response.json().get('value', [])
            # Filter out Reports and SemanticModels as they're handled separately
            filtered_items = [item for item in items if item.get('type') not in ['Report', 'SemanticModel']]
            
            log(f"  Fabric items found: {len(filtered_items)}")
            
            for item in filtered_items:
                fabric_items_info.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "FabricItemID": item.get("id", ""),
                    "FabricItemType": item.get("type", ""),
                    "FabricItemName": item.get("displayName", ""),
                    "FabricItemDescription": item.get("description", "")
                })
        else:
            log(f"  No Fabric items found")
    except Exception as e:
        log(f"  ERROR fetching Fabric items: {e}")

    # -------------------- REPORTS (REST, with parallel page fetching) --------------------
    # Uses the raw Power BI REST API (like the PowerShell script) so EVERY report
    # field is captured - including isFromPbix, isOwnedByMe, format, datasetWorkspaceId
    # and passthrough fields (users, subscriptions) - rather than the curated subset
    # returned by fabric.list_reports().
    try:
        log(f"  Fetching reports...")
        reports_value = []
        reports_resp = client.get(f"v1.0/myorg/groups/{ws_id}/reports")
        if reports_resp.status_code == 200:
            reports_value = reports_resp.json().get("value", [])

        if reports_value:
            log(f"  Reports found: {len(reports_value)}")

            # Collect report info and page tasks
            page_tasks = []
            for rpt in reports_value:
                report_id = rpt.get("id", "")
                report_name = rpt.get("name", "")
                dataset_id = rpt.get("datasetId", "")

                # Get dataset name from lookup
                dataset_name = dataset_name_lookup.get(dataset_id, "Unknown Dataset")

                reports_info.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "ReportId": report_id,
                    "ReportName": report_name,
                    "ReportDescription": rpt.get("description", ""),
                    "ReportWebUrl": rpt.get("webUrl", ""),
                    "ReportEmbedUrl": rpt.get("embedUrl", ""),
                    "ReportIsFromPbix": str(bool(rpt.get("isFromPbix", False))),
                    "ReportIsOwnedByMe": str(bool(rpt.get("isOwnedByMe", False))),
                    "ReportType": rpt.get("reportType", ""),
                    "format": rpt.get("format", ""),
                    "DatasetId": dataset_id,
                    "DatasetWorkspaceId": rpt.get("datasetWorkspaceId", ""),
                    "DatasetName": dataset_name,
                    "users": serialize_json(rpt.get("users")),
                    "subscriptions": serialize_json(rpt.get("subscriptions"))
                })

                page_tasks.append((report_id, report_name))
            
            # Fetch all report pages in parallel
            def fetch_report_pages(task):
                rpt_id, rpt_name = task
                pages = []
                try:
                    pages_url = f"v1.0/myorg/groups/{ws_id}/reports/{rpt_id}/pages"
                    pages_response = client.get(pages_url)
                    if pages_response.status_code == 200:
                        for page in pages_response.json().get('value', []):
                            pages.append({
                                "WorkspaceId": ws_id,
                                "WorkspaceName": ws_name,
                                "ReportId": rpt_id,
                                "ReportName": rpt_name,
                                "PageName": page.get("name", ""),
                                "PageDisplayName": page.get("displayName", ""),
                                "PageOrder": page.get("order", 0)
                            })
                except Exception as e:
                    log(f"    ERROR fetching pages for {rpt_name}: {e}")
                return pages
            
            if page_tasks:
                log(f"  Fetching report pages in parallel (max {MAX_WORKERS} workers)...")
                with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                    for pages_result in executor.map(fetch_report_pages, page_tasks):
                        report_pages_info.extend(pages_result)
        else:
            log(f"  No reports found")
            
    except Exception as e:
        log(f"  ERROR fetching reports: {e}")

    log(f"✓ Finished workspace: {ws_name}")

# ==============================================================  
# APPS AND APP REPORTS
# ==============================================================

log("\n" + "="*80)
log("Fetching Apps and App Reports")
log("="*80)

try:
    apps_url = "v1.0/myorg/apps"
    response = client.get(apps_url)
    
    if response.status_code == 200:
        apps = response.json().get('value', [])
        log(f"Apps found: {len(apps)}")
        
        # Filter to only apps in our workspaces (create list once)
        workspace_ids = [ws['WorkspaceId'] for ws in workspaces_info]
        # Create workspace ID to name lookup
        workspace_name_lookup = {ws['WorkspaceId']: ws['WorkspaceName'] for ws in workspaces_info}
        
        # Collect app info and app report tasks
        app_report_tasks = []
        for app in apps:
            app_workspace_id = app.get("workspaceId", "")
            
            if app_workspace_id in workspace_ids:
                app_id = app.get("id", "")
                app_name = app.get("name", "")
                app_workspace_name = workspace_name_lookup.get(app_workspace_id, "")
                
                apps_info.append({
                    "AppId": app_id,
                    "AppName": app_name,
                    "AppLastUpdate": app.get("lastUpdate", ""),
                    "AppDescription": app.get("description", ""),
                    "AppPublishedBy": app.get("publishedBy", ""),
                    "AppWorkspaceId": app_workspace_id,
                    "WorkspaceName": app_workspace_name
                })
                
                app_report_tasks.append((app_id, app_name, app_workspace_name))
        
        # Fetch app reports in parallel
        def fetch_app_reports(task):
            a_id, a_name, a_ws_name = task
            reports = []
            try:
                app_reports_url = f"v1.0/myorg/apps/{a_id}/reports"
                app_reports_response = client.get(app_reports_url)
                if app_reports_response.status_code == 200:
                    for report in app_reports_response.json().get('value', []):
                        reports.append({
                            "AppId": a_id,
                            "AppName": a_name,
                            "AppReportId": report.get("id", ""),
                            "AppReportType": report.get("reportType", ""),
                            "ReportName": report.get("name", ""),
                            "AppReportWebUrl": report.get("webUrl", ""),
                            "AppReportEmbedUrl": report.get("embedUrl", ""),
                            "AppReportIsOwnedByMe": str(bool(report.get("isOwnedByMe", False))),
                            "AppReportDatasetId": report.get("datasetId", ""),
                            "ReportId": report.get("originalReportObjectId", ""),
                            "WorkspaceName": a_ws_name
                        })
            except Exception as e:
                log(f"  ERROR fetching app reports for {a_name}: {e}")
            return reports
        
        if app_report_tasks:
            log(f"Fetching app reports in parallel (max {MAX_WORKERS} workers)...")
            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                for app_reports_result in executor.map(fetch_app_reports, app_report_tasks):
                    reports_in_app_info.extend(app_reports_result)
                    
    else:
        log(f"No apps found or unable to fetch apps")
        
except Exception as e:
    log(f"ERROR fetching apps: {e}")

# ==============================================================  
# DATAFLOW LINEAGE
# ==============================================================

log("\n" + "="*80)
log("Fetching Dataflow Lineage")
log("="*80)

for ws_info in workspaces_info:
    ws_name = ws_info["WorkspaceName"]
    ws_id = ws_info["WorkspaceId"]
    
    try:
        lineage_url = f"v1.0/myorg/groups/{ws_id}/dataflows/upstreamDataflows"
        response = client.get(lineage_url)
        
        if response.status_code == 200:
            lineage_items = response.json().get('value', [])
            
            for lineage in lineage_items:
                dataflow_id = lineage.get("dataflowObjectId", "")
                dataset_id = lineage.get("datasetObjectId", "")
                
                dataflow_lineage.append({
                    "WorkspaceId": ws_id,
                    "WorkspaceName": ws_name,
                    "DataflowId": dataflow_id,
                    "DataflowName": dataflow_name_lookup.get(dataflow_id, "Unknown Dataflow"),
                    "DatasetId": dataset_id,
                    "DatasetName": dataset_name_lookup.get(dataset_id, "Unknown Dataset")
                })
    except Exception as e:
        log(f"  Could not fetch dataflow lineage for {ws_name}: {e}")

log("✓ Dataflow lineage collection complete")

# ==============================================================  
# FABRIC APP QUERIES AND MODEL MAPPINGS
# ==============================================================

log("\n" + "="*80)
log("Fetching Fabric App Queries and Model Mappings")
log("="*80)

fabric_app_items = [
    item for item in fabric_items_info
    if item["FabricItemType"] == "AppBackend"
]

if not EXTRACT_FABRIC_APP_QUERIES:
    log("Fabric app query extraction is disabled")
elif not fabric_app_items:
    log("No Fabric AppBackend items found")
else:
    fabric_app_dataset_lookup = {
        (dataset["WorkspaceId"], dataset["DatasetId"]): dataset["DatasetName"]
        for dataset in datasets_info
    }
    fabric_app_workspace_lookup = {
        workspace["WorkspaceId"]: workspace["WorkspaceName"]
        for workspace in workspaces_info
    }
    log(
        f"Extracting queries from {len(fabric_app_items)} Fabric apps "
        f"(max {MAX_WORKERS} workers)..."
    )
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(
                _capture_fabric_app_queries,
                app_item,
                fabric_app_dataset_lookup,
                fabric_app_workspace_lookup
            ): app_item
            for app_item in fabric_app_items
        }
        for future in as_completed(futures):
            app_item = futures[future]
            try:
                capture, models, queries = future.result()
            except Exception as e:
                capture = {
                    "WorkspaceId": app_item["WorkspaceId"],
                    "WorkspaceName": app_item["WorkspaceName"],
                    "AppId": app_item["FabricItemID"],
                    "AppName": app_item["FabricItemName"],
                    "CaptureStatus": "Failed",
                    "CaptureError": f"Unexpected extraction failure: {e}",
                    "AssetsInspected": 0,
                    "FailedAssets": 0,
                    "SkippedAssets": 0
                }
                models = []
                queries = []
            fabric_apps_info.append(capture)
            fabric_app_models_info.extend(models)
            fabric_app_queries_info.extend(queries)
            log(
                f"  {capture['CaptureStatus']}: {capture['WorkspaceName']} ~ "
                f"{capture['AppName']} ({len(queries)} queries, {len(models)} models)"
            )
            if capture["CaptureError"]:
                log(f"    {capture['CaptureError']}")

# ==============================================================
# WRITE TO LAKEHOUSE
# ==============================================================

fabric_app_export_queries, fabric_app_query_dependencies, fabric_app_query_status = _fabric_app_query_dependencies(
    fabric_app_queries_info, [], fabric_app_models_info, datasets_info
)

log("\n" + "="*80)
log("Writing output to Lakehouse")
log("="*80)

def write_table(data, name):
    full_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"
    _iiq_registry[name] = ("c1", data, len(data) if data else 0)
    
    if not data:
        if name in ("FabricAppQueries", "FabricAppQueryDependencies", "FabricAppQueryDependencyStatus"):
            empty_df = spark.createDataFrame(pd.DataFrame([ALL_TABLE_SCHEMAS[name]])).filter("1=0")
            empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)
            log(f"Cleared empty Fabric App output: {full_name}\n")
            return
        log(f"No data for {name}, skipping (already cleared at startup)\n")
        return

    # Convert to pandas DataFrame first for proper type handling, then to Spark
    pandas_df = pd.DataFrame(data)
    df = spark.createDataFrame(pandas_df)

    log(f"Writing {len(data)} rows → {full_name}")

    df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)

    log(f"✓ Wrote table: {full_name}\n")

_iiq_write_table_c1 = write_table
# Write all tables
from concurrent.futures import ThreadPoolExecutor as _IIQ_WPool
_iiq_write_jobs = [
    (workspaces_info, "Workspaces"),
    (fabric_items_info, "FabricItems"),
    (datasets_info, "Datasets"),
    (dataset_sources_info, "DatasetSourcesInfo"),
    (dataset_refresh_history, "DatasetRefreshHistory"),
    (dataset_refresh_schedule, "DatasetRefreshSchedule"),
    (dataflows_info, "Dataflows"),
    (dataflow_lineage, "DataflowLineage"),
    (dataflow_sources_info, "DataflowSourcesInfo"),
    (dataflow_refresh_history, "DataflowRefreshHistory"),
    (reports_info, "Reports"),
    (report_pages_info, "ReportPages"),
    (apps_info, "Apps"),
    (reports_in_app_info, "AppReports"),
    (fabric_apps_info, "FabricApps"),
    (fabric_app_models_info, "FabricAppModels"),
    (fabric_app_export_queries, "FabricAppQueries"),
    (fabric_app_query_dependencies, "FabricAppQueryDependencies"),
    (fabric_app_query_status, "FabricAppQueryDependencyStatus"),
]
with _IIQ_WPool(max_workers=MAX_PARALLEL_WORKERS) as _iiq_wex:
    _iiq_wfut = [_iiq_wex.submit(write_table, _d, _n) for _d, _n in _iiq_write_jobs]
    for _f in _iiq_wfut:
        _f.result()

# ==============================================================  
# END
# ==============================================================

heartbeat_running = False

log("\n" + "="*80)
log("PROCESS COMPLETE")
log(f"Finished at: {datetime.now()}")
log(f"Total runtime: {elapsed_min():.2f} minutes")
log("="*80)


# In[2]:


# ================================
# FABRIC MODEL METADATA EXTRACTOR (TOMWrapper)
# WITH AUTO-SCHEMA CREATION
# ================================

# %pip install semantic-link-labs --quiet

import time, re, pandas as pd
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import sempy.fabric as fabric
from sempy_labs.tom import TOMWrapper
from sempy_labs._model_dependencies import get_model_calc_dependencies

# Same algorithm and result as sempy_labs._model_dependencies.get_model_calc_dependencies (semantic-link-labs 0.17.1),
# using dictionary lookups and one concat instead of per-row DataFrame filtering and per-row concatenation.
# Falls back to the library function for any other installed version.
import pandas as _iiq_pd
from importlib.metadata import version as _iiq_version
from sempy_labs._helper_functions import format_dax_object_name as _iiq_fdon

_iiq_orig_gmcd = get_model_calc_dependencies

_IIQ_DEP_QUERY = """
        SELECT
            [TABLE] AS [Table Name],
            [OBJECT] AS [Object Name],
            [OBJECT_TYPE] AS [Object Type],
            [EXPRESSION] AS [Expression],
            [REFERENCED_TABLE] AS [Referenced Table],
            [REFERENCED_OBJECT] AS [Referenced Object],
            [REFERENCED_OBJECT_TYPE] AS [Referenced Object Type]
        FROM $SYSTEM.DISCOVER_CALC_DEPENDENCY
        """


def _iiq_expand_dependencies(dep):
    df = dep.copy()
    objs = {"Measure", "Calc Column", "Calculation Item", "Calc Table"}
    ot = df["Object Type"].tolist()
    rot = df["Referenced Object Type"].tolist()
    tn = df["Table Name"].tolist()
    on = df["Object Name"].tolist()
    ex = df["Expression"].tolist()
    rt = df["Referenced Table"].tolist()
    ro = df["Referenced Object"].tolist()
    fon = df["Full Object Name"].tolist()
    rfn = df["Referenced Full Object Name"].tolist()
    size = len(df)

    visited = set(zip(fon, rfn, ot, rot))
    by_object = {}
    for i in range(size):
        # a missing value never equals anything in the original boolean filters, so such rows are never matched
        if not (_iiq_pd.isna(fon[i]) or _iiq_pd.isna(ot[i])):
            by_object.setdefault((fon[i], ot[i]), []).append(i)

    pending = [
        (tn[i], on[i], ot[i], ex[i], ro[i], fon[i], rfn[i], rot[i])
        for i in range(size) if rot[i] in objs
    ]

    new_rows = []
    while pending:
        following = []
        for (r_tn, r_on, r_ot, r_ex, r_ro, r_fon, r_rfn, r_rot) in pending:
            if _iiq_pd.isna(r_rfn) or _iiq_pd.isna(r_rot):
                continue
            batch = []
            for j in by_object.get((r_rfn, r_rot), ()):
                pair = (r_fon, rfn[j], r_ot, rot[j])
                if pair in visited:
                    continue
                visited.add(pair)
                batch.append([r_tn, r_on, r_ot, r_ex, rt[j], ro[j], rot[j], r_fon, rfn[j], r_ro])
                if rot[j] in objs:
                    following.append((r_tn, r_on, r_ot, r_ex, ro[j], r_fon, rfn[j], rot[j]))
            if batch:
                # The original builds a DataFrame per processed row and drops any column that is entirely
                # missing in it, so such columns come back as float NaN after the concat.
                for column in range(10):
                    if all(_iiq_pd.isna(row[column]) for row in batch):
                        for row in batch:
                            row[column] = float("nan")
                new_rows.extend(batch)
        pending = following

    if new_rows:
        new_df = _iiq_pd.DataFrame(new_rows, columns=[
            "Table Name", "Object Name", "Object Type", "Expression", "Referenced Table", "Referenced Object",
            "Referenced Object Type", "Full Object Name", "Referenced Full Object Name", "Parent Node",
        ])
        df = _iiq_pd.concat([df, new_df], ignore_index=True)
    return df


def _iiq_gmcd(dataset, workspace=None):
    try:
        same_version = _iiq_version("semantic-link-labs") == "0.17.1"
    except Exception:
        same_version = False
    if not same_version:
        return _iiq_orig_gmcd(dataset=dataset, workspace=workspace)
    dep = fabric.evaluate_dax(dataset=dataset, workspace=workspace, dax_string=_IIQ_DEP_QUERY)
    dep["Object Type"] = dep["Object Type"].str.replace("_", " ").str.title()
    dep["Referenced Object Type"] = dep["Referenced Object Type"].str.replace("_", " ").str.title()
    dep["Full Object Name"] = _iiq_fdon(dep["Table Name"], dep["Object Name"])
    dep["Referenced Full Object Name"] = _iiq_fdon(dep["Referenced Table"], dep["Referenced Object"])
    dep["Parent Node"] = dep["Object Name"]
    return _iiq_expand_dependencies(dep)


get_model_calc_dependencies = _iiq_gmcd


# Uses shared configuration from Cell 0: LAKEHOUSE_SCHEMA, WORKSPACE_NAMES, SCAN_ALL_WORKSPACES, MAX_PARALLEL_WORKERS

EXTRACTION_TIMESTAMP = datetime.now()
REPORT_DATE = EXTRACTION_TIMESTAMP.strftime("%Y-%m-%d")
start_time = time.time()

# -----------------------------------
# Logging helpers
# -----------------------------------
def log(msg):
    print(msg, flush=True)

def elapsed_min():
    return (time.time() - start_time) / 60

# Heartbeat
import threading
heartbeat_running = True
def heartbeat():
    while heartbeat_running:
        time.sleep(1000)
        print(f"[Heartbeat] Still running… elapsed {elapsed_min():.2f} min", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# -----------------------------------
# Start banner
# -----------------------------------
log("="*80)
log("FABRIC MODEL METADATA EXTRACTION")
log(f"Started: {EXTRACTION_TIMESTAMP}")
log("="*80)

# ============================================
# AUTO-CREATE SCHEMA (LAKEHOUSE)
# ============================================
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
log(f"Using catalog: {CATALOG}")

schema_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}"
log(f"Ensuring lakehouse schema exists: {schema_name}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
log(f"✓ Schema is ready: {schema_name}\n")

# ==============================================================  


# ==============================================================  
# COLLECTIONS & SCHEMA TEMPLATES
# ==============================================================
# Each collection includes a template row that defines the schema.
# This ensures empty tables can be created with correct column structure.

all_model_details = [{
    "Type": "",
    "Table": "",
    "Name": "",
    "FormatString": "",
    "DisplayFolder": "",
    "Description": "",
    "IsHidden": "",
    "TableStorageMode": "",
    "Expression": "",
    "ModelAsOfDate": "",
    "ModelName": "",
    "ModelID": "",
    "WorkspaceName": "",
    "RelationshipFromTable": "",
    "RelationshipFromColumn": "",
    "RelationshipToTable": "",
    "RelationshipToColumn": "",
    "RelationshipStatus": "",
    "RelationshipFromCardinality": "",
    "RelationshipToCardinality": "",
    "RelationshipCrossFilteringBehavior": ""
}]

# Schema template for model dependencies
# Based on the Measure Dependency Extract Script.csx from:
# https://github.com/chris1642/Power-BI-Backup-Impact-Analysis-Governance-Solution
all_model_dependencies = [{
    "ObjectName": "",
    "ObjectType": "",
    "DependsOn": "",
    "DependsOnType": "",
    "ModelAsOfDate": "",
    "ModelName": "",
    "ModelID": "",
    "WorkspaceName": ""
}]

# ==============================================================  
# HELPER FUNCTIONS
# ==============================================================

def format_dax_object_name(table_name, object_name):
    """Format a DAX object name as 'TableName'[ObjectName]"""
    return f"'{table_name}'[{object_name}]"

def get_dependency_name(dep_obj):
    """
    Get the formatted name of a dependency object based on its type.
    
    Args:
        dep_obj: The TOM object representing the dependency
    
    Returns:
        str: The formatted dependency name
    """
    dep_type = str(dep_obj.ObjectType)
    
    if dep_type in ["Measure", "Column"]:
        return format_dax_object_name(dep_obj.Parent.Name, dep_obj.Name)
    elif dep_type == "Table":
        return f"'{dep_obj.Name}'"
    else:
        return dep_obj.Name

def get_friendly_error_message(error, context=""):
    """
    Parse error messages and return user-friendly descriptions.
    
    Args:
        error: The exception or error message string
        context: Optional context for the error message (e.g., "opening model", "accessing workspace")
    
    Returns:
        str: User-friendly error message
    """
    error_msg = str(error)
    context_suffix = f" {context}" if context else ""
    
    # Check for common error patterns
    if "does not have permission" in error_msg or "Discover method" in error_msg:
        return f"Insufficient permissions{context_suffix}"
    elif "session" in error_msg.lower() and ("timeout" in error_msg.lower() or "expired" in error_msg.lower() or "cannot be found" in error_msg.lower()):
        return f"Session timeout or connection lost{context_suffix}"
    elif "database is empty" in error_msg.lower():
        return "Database is empty (staging lakehouse or no data)"
    elif "'NoneType' object has no attribute" in error_msg:
        return "Model connection may have been lost"
    else:
        return str(error)

# ==============================================================  
# GET WORKSPACES
# ==============================================================

workspaces_df = fabric.list_workspaces()

if not SCAN_ALL_WORKSPACES:
    workspaces_df = workspaces_df[workspaces_df["Name"].isin(WORKSPACE_NAMES)]
    if workspaces_df.empty:
        raise ValueError(f"No workspaces found matching: {WORKSPACE_NAMES}")
    log(f"Filtering to workspaces: {WORKSPACE_NAMES}")

log(f"Workspace count: {len(workspaces_df)}")
log("")

# ==============================================================  
# MODEL METADATA EXTRACTION (PARALLELIZED)
# ==============================================================


def _iiq_build_dep_index(tom, dependencies):
    # Same lookups TOMWrapper.depends_on repeats for every object, computed once per model.
    from sempy_labs._helper_functions import format_dax_object_name as _iiq_fdon
    rows = {}
    names = ("Object Type", "Table Name", "Object Name", "Referenced Object Type",
             "Referenced Object", "Referenced Full Object Name", "Referenced Table")
    for ot, tn, on, rt, ro, rfn, rtb in zip(*[dependencies[c].tolist() for c in names]):
        e = rows.get((ot, tn, on))
        if e is None:
            e = rows[(ot, tn, on)] = ([], [], [])
        if rt == "Measure":
            e[0].append(ro)
        if rt in ("Column", "Calc Column"):
            e[1].append(rfn)
        if rt in ("Table", "Calc Table"):
            e[2].append(rtb)
    meas_pos, col_pos, tbl_pos = {}, {}, {}
    for i, m in enumerate(tom.all_measures()):
        meas_pos.setdefault(m.Name, []).append((i, m))
    for i, c in enumerate(tom.all_columns()):
        col_pos.setdefault(_iiq_fdon(c.Parent.Name, c.Name), []).append((i, c))
    for i, t in enumerate(tom.model.Tables):
        tbl_pos.setdefault(t.Name, []).append((i, t))
    return rows, meas_pos, col_pos, tbl_pos

def _iiq_depends_on(index, obj):
    import Microsoft.AnalysisServices.Tabular as _IIQ_TOM
    rows, meas_pos, col_pos, tbl_pos = index
    ot = obj.ObjectType
    name = obj.Name
    if ot == _IIQ_TOM.ObjectType.CalculationItem:
        parent = obj.Parent.Table.Name
    else:
        parent = obj.Parent.Name
    if ot == _IIQ_TOM.ObjectType.Table:
        parent = name
        types = ["Table", "Calc Table"]
    elif ot == _IIQ_TOM.ObjectType.Column:
        types = ["Column", "Calc Column"]
    elif ot == _IIQ_TOM.ObjectType.CalculationItem:
        types = ["Calculation Item"]
    else:
        types = [str(ot)]
    meas, cols, tbls = set(), set(), set()
    for t in types:
        e = rows.get((t, parent, name))
        if e:
            meas.update(e[0]); cols.update(e[1]); tbls.update(e[2])
    out = []
    for names, pos in ((meas, meas_pos), (cols, col_pos), (tbls, tbl_pos)):
        hit = []
        for n in names:
            hit.extend(pos.get(n, ()))
        hit.sort(key=lambda p: p[0])
        out.extend(o for _, o in hit)
    return out

def extract_single_model(ws_name, model_name, model_id, report_date):
    """Extract all metadata for a single model. Returns (details, dependencies, error_msg).
    Includes retry logic for session timeout errors on dependency extraction."""
    details = []
    dependencies = []
    log_msgs = []

    t0 = time.time()

    try:
        tom = TOMWrapper(dataset=model_name, workspace=ws_name, readonly=True)
    except Exception as e:
        return details, dependencies, f"ERROR opening model {model_name}: {get_friendly_error_message(e)}"

    measures = []
    calc_columns = []
    calc_items = []

    # -------------------- Tables --------------------
    try:
        tables = tom.model.Tables
        log_msgs.append(f"    Tables: {len(tables)}")
        for t in tables:
            storage_mode = ""
            if t.Partitions.Count > 0:
                for p in t.Partitions:
                    if hasattr(p, 'Mode'):
                        storage_mode = p.Mode.ToString()
                    break
            details.append({
                "Type": "Table", "Table": t.Name, "Name": t.Name,
                "FormatString": "", "DisplayFolder": "", "Description": "",
                "IsHidden": str(t.IsHidden), "TableStorageMode": storage_mode,
                "Expression": "", "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Tables: {e}")

    # -------------------- Calculation Groups --------------------
    try:
        calc_groups = list(tom.all_calculation_groups())
        log_msgs.append(f"    Calculation Groups: {len(calc_groups)}")
        for cg in calc_groups:
            details.append({
                "Type": "CalculationGroup", "Table": cg.Name, "Name": cg.Name,
                "FormatString": "", "DisplayFolder": "",
                "Description": cg.Description if cg.Description else "",
                "IsHidden": str(cg.IsHidden), "TableStorageMode": "",
                "Expression": "", "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Calculation Groups: {e}")

    # -------------------- Calculation Items --------------------
    try:
        extracted_calc_items = list(tom.all_calculation_items())
        log_msgs.append(f"    Calculation Items: {len(extracted_calc_items)}")
        for ci in extracted_calc_items:
            parent_table_name = ""
            try:
                if hasattr(ci, 'Parent') and ci.Parent and hasattr(ci.Parent, 'Name'):
                    parent_table_name = ci.Parent.Name
                elif hasattr(ci, 'CalculationGroup') and ci.CalculationGroup and hasattr(ci.CalculationGroup, 'Name'):
                    parent_table_name = ci.CalculationGroup.Name
            except Exception:
                parent_table_name = "Unknown"
            details.append({
                "Type": "CalculationItem", "Table": parent_table_name, "Name": ci.Name,
                "FormatString": "", "DisplayFolder": "",
                "Description": ci.Description if ci.Description else "",
                "IsHidden": "", "TableStorageMode": "",
                "Expression": ci.Expression if ci.Expression else "",
                "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
        calc_items = extracted_calc_items
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Calculation Items: {e}")

    # -------------------- Columns --------------------
    try:
        columns = list(tom.all_columns())
        log_msgs.append(f"    Columns: {len(columns)}")
        for col in columns:
            details.append({
                "Type": "Column", "Table": col.Table.Name, "Name": col.Name,
                "FormatString": col.FormatString if col.FormatString else "",
                "DisplayFolder": col.DisplayFolder if col.DisplayFolder else "",
                "Description": col.Description if col.Description else "",
                "IsHidden": str(col.IsHidden), "TableStorageMode": "",
                "Expression": "", "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Columns: {e}")

    # -------------------- Calculated Columns --------------------
    try:
        extracted_calc_columns = list(tom.all_calculated_columns())
        log_msgs.append(f"    Calculated Columns: {len(extracted_calc_columns)}")
        for col in extracted_calc_columns:
            details.append({
                "Type": "CalculatedColumn", "Table": col.Table.Name, "Name": col.Name,
                "FormatString": col.FormatString if col.FormatString else "",
                "DisplayFolder": col.DisplayFolder if col.DisplayFolder else "",
                "Description": col.Description if col.Description else "",
                "IsHidden": str(col.IsHidden), "TableStorageMode": "",
                "Expression": col.Expression if col.Expression else "",
                "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
        calc_columns = extracted_calc_columns
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Calculated Columns: {e}")

    # -------------------- Measures --------------------
    try:
        extracted_measures = list(tom.all_measures())
        log_msgs.append(f"    Measures: {len(extracted_measures)}")
        for m in extracted_measures:
            details.append({
                "Type": "Measure", "Table": m.Table.Name, "Name": m.Name,
                "FormatString": m.FormatString if m.FormatString else "",
                "DisplayFolder": m.DisplayFolder if m.DisplayFolder else "",
                "Description": m.Description if m.Description else "",
                "IsHidden": str(m.IsHidden), "TableStorageMode": "",
                "Expression": m.Expression if m.Expression else "",
                "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
        measures = extracted_measures
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Measures: {e}")

    # -------------------- Hierarchies --------------------
    try:
        hierarchies = list(tom.all_hierarchies())
        log_msgs.append(f"    Hierarchies: {len(hierarchies)}")
        for h in hierarchies:
            details.append({
                "Type": "Hierarchy", "Table": h.Table.Name, "Name": h.Name,
                "FormatString": "", "DisplayFolder": h.DisplayFolder if h.DisplayFolder else "",
                "Description": h.Description if h.Description else "",
                "IsHidden": str(h.IsHidden), "TableStorageMode": "",
                "Expression": "", "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Hierarchies: {e}")

    # -------------------- Levels --------------------
    try:
        levels = list(tom.all_levels())
        log_msgs.append(f"    Levels: {len(levels)}")
        for l in levels:
            details.append({
                "Type": "Level", "Table": l.Hierarchy.Table.Name, "Name": l.Name,
                "FormatString": "", "DisplayFolder": "",
                "Description": l.Description if l.Description else "",
                "IsHidden": "", "TableStorageMode": "",
                "Expression": "", "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Levels: {e}")

    # -------------------- Partitions --------------------
    try:
        partitions = list(tom.all_partitions())
        log_msgs.append(f"    Partitions: {len(partitions)}")
        for p in partitions:
            storage_mode = p.Mode.ToString() if hasattr(p, 'Mode') else ""
            expression = ""
            if hasattr(p, 'Source') and p.Source:
                if hasattr(p.Source, 'Expression'):
                    expression = p.Source.Expression if p.Source.Expression else ""
            details.append({
                "Type": "Partition", "Table": p.Table.Name, "Name": p.Name,
                "FormatString": "", "DisplayFolder": "",
                "Description": p.Description if p.Description else "",
                "IsHidden": "", "TableStorageMode": storage_mode,
                "Expression": expression, "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": "", "RelationshipFromColumn": "",
                "RelationshipToTable": "", "RelationshipToColumn": "",
                "RelationshipStatus": "", "RelationshipFromCardinality": "",
                "RelationshipToCardinality": "", "RelationshipCrossFilteringBehavior": ""
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Partitions: {e}")

    # -------------------- Relationships --------------------
    try:
        relationships = tom.model.Relationships
        log_msgs.append(f"    Relationships: {len(relationships)}")
        for r in relationships:
            cross = r.CrossFilteringBehavior.ToString()
            arrow = "<-->" if cross == "BothDirections" else "->"
            expr = f"'{r.FromTable.Name}'[{r.FromColumn.Name}] {arrow} '{r.ToTable.Name}'[{r.ToColumn.Name}]"
            details.append({
                "Type": "Relationship", "Table": r.FromTable.Name, "Name": r.FromColumn.Name,
                "FormatString": "", "DisplayFolder": "", "Description": "",
                "IsHidden": "", "TableStorageMode": "",
                "Expression": expr,
                "ModelAsOfDate": report_date,
                "ModelName": model_name, "ModelID": model_id, "WorkspaceName": ws_name,
                "RelationshipFromTable": r.FromTable.Name,
                "RelationshipFromColumn": r.FromColumn.Name,
                "RelationshipToTable": r.ToTable.Name,
                "RelationshipToColumn": r.ToColumn.Name,
                "RelationshipStatus": str(r.IsActive),
                "RelationshipFromCardinality": r.FromCardinality.ToString(),
                "RelationshipToCardinality": r.ToCardinality.ToString(),
                "RelationshipCrossFilteringBehavior": r.CrossFilteringBehavior.ToString()
            })
    except Exception as e:
        log_msgs.append(f"    ERROR extracting Relationships: {e}")

    # -------------------- Model Dependencies (with retry for session timeouts) --------------------
    if not EXTRACT_MODEL_DEPENDENCIES:
        log_msgs.append(f"    Skipping dependencies (EXTRACT_MODEL_DEPENDENCIES=False)")
    else:
      MAX_DEP_RETRIES = 2
      for dep_attempt in range(MAX_DEP_RETRIES + 1):
        try:
            # On retry, reconnect TOMWrapper with fresh auth
            if dep_attempt > 0:
                log_msgs.append(f"    Retrying dependencies (attempt {dep_attempt + 1}/{MAX_DEP_RETRIES + 1})...")
                try:
                    tom = TOMWrapper(dataset=model_name, workspace=ws_name, readonly=True)
                    # Re-extract measures/calc_columns/calc_items from fresh connection
                    measures = list(tom.all_measures())
                    calc_columns = list(tom.all_calculated_columns())
                    calc_items = list(tom.all_calculation_items())
                except Exception as reconnect_e:
                    log_msgs.append(f"    Could not reconnect for retry: {get_friendly_error_message(reconnect_e)}")
                    break

            has_tables = (hasattr(tom.model, 'Tables') and 
                         hasattr(tom.model.Tables, 'Count') and 
                         tom.model.Tables.Count > 0)
            
            if not has_tables:
                log_msgs.append(f"    Warning: Skipping dependencies - model has no tables")
                break
            elif not measures and not calc_columns and not calc_items:
                log_msgs.append(f"    Warning: Skipping dependencies - no calculated objects to analyze")
                break
            else:
                dependencies_df = get_model_calc_dependencies(
                    dataset=model_name,
                    workspace=ws_name
                )
                
                if dependencies_df is not None and not dependencies_df.empty:
                    dep_count = 0
                    _dep_index = _iiq_build_dep_index(tom, dependencies_df)
                    
                    for m in measures:
                        try:
                            for dep_obj in _iiq_depends_on(_dep_index, m):
                                dependencies.append({
                                    "ObjectName": m.Name, "ObjectType": "Measure",
                                    "DependsOn": get_dependency_name(dep_obj),
                                    "DependsOnType": str(dep_obj.ObjectType),
                                    "ModelAsOfDate": report_date,
                                    "ModelName": model_name, "ModelID": model_id,
                                    "WorkspaceName": ws_name
                                })
                                dep_count += 1
                        except Exception as e:
                            log_msgs.append(f"      Warning: Could not get dependencies for measure {m.Name}: {e}")

                    for col in calc_columns:
                        try:
                            for dep_obj in _iiq_depends_on(_dep_index, col):
                                dependencies.append({
                                    "ObjectName": col.Name, "ObjectType": "CalculatedColumn",
                                    "DependsOn": get_dependency_name(dep_obj),
                                    "DependsOnType": str(dep_obj.ObjectType),
                                    "ModelAsOfDate": report_date,
                                    "ModelName": model_name, "ModelID": model_id,
                                    "WorkspaceName": ws_name
                                })
                                dep_count += 1
                        except Exception as e:
                            log_msgs.append(f"      Warning: Could not get dependencies for calculated column {col.Name}: {e}")

                    for ci in calc_items:
                        try:
                            for dep_obj in _iiq_depends_on(_dep_index, ci):
                                dependencies.append({
                                    "ObjectName": ci.Name, "ObjectType": "CalculationItem",
                                    "DependsOn": get_dependency_name(dep_obj),
                                    "DependsOnType": str(dep_obj.ObjectType),
                                    "ModelAsOfDate": report_date,
                                    "ModelName": model_name, "ModelID": model_id,
                                    "WorkspaceName": ws_name
                                })
                                dep_count += 1
                        except Exception as e:
                            log_msgs.append(f"      Warning: Could not get dependencies for calculation item {ci.Name}: {e}")
                    
                    log_msgs.append(f"    Dependencies extracted: {dep_count}")
                else:
                    log_msgs.append(f"    No dependencies found")
                break  # Success, no retry needed
        except Exception as e:
            error_msg = str(e).lower()
            is_session_error = ("session" in error_msg and ("timeout" in error_msg or "expired" in error_msg or "cannot be found" in error_msg)) or \
                               "does not have permission" in error_msg or \
                               "'NoneType' object has no attribute" in error_msg
            
            if is_session_error and dep_attempt < MAX_DEP_RETRIES:
                log_msgs.append(f"    Session error during dependencies: {get_friendly_error_message(e)} → will retry")
                dependencies = []  # Clear partial results before retry
                continue
            else:
                log_msgs.append(f"    Warning: Could not extract dependencies - {get_friendly_error_message(e)}")
                break

    elapsed_sec = time.time() - t0
    log_msgs.append(f"  → Finished {model_name} in {elapsed_sec:.1f} sec")

    # Print all accumulated log messages at once (thread-safe batch)
    for msg in log_msgs:
        log(msg)

    return details, dependencies, None


# Collect all model tasks across workspaces
model_tasks = []
for ws_row in workspaces_df.itertuples(index=False):
    ws_name = ws_row.Name
    log(f"\nScanning workspace: {ws_name} | Elapsed: {elapsed_min():.2f} min")

    try:
        datasets_df = fabric.list_datasets(workspace=ws_name)
        if datasets_df is None or datasets_df.empty:
            log("  No datasets found.")
            continue

        log(f"  Datasets found: {len(datasets_df)}")

        for idx, row in datasets_df.iterrows():
            model_name = row.get('Dataset Name') or row.get('Name') or row.get('Display Name', '')
            model_id = row.get('Dataset ID') or row.get('Id') or row.get('ID', '')
            model_tasks.append((ws_name, model_name, model_id))

    except Exception as e:
        log(f"ERROR accessing workspace {ws_name}: {get_friendly_error_message(e, 'accessing workspace')}")

# Process all models in parallel
log(f"\nExtracting {len(model_tasks)} models in parallel (max {MAX_PARALLEL_WORKERS} workers)...")
with ThreadPoolExecutor(max_workers=MAX_PARALLEL_WORKERS) as executor:
    futures = {
        executor.submit(extract_single_model, ws, mn, mi, REPORT_DATE): (ws, mn)
        for ws, mn, mi in model_tasks
    }
    completed = 0
    for future in as_completed(futures):
        completed += 1
        ws, mn = futures[future]
        try:
            details, deps, error = future.result()
            if error:
                log(f"  [{completed}/{len(model_tasks)}] {error}")
            else:
                all_model_details.extend(details)
                all_model_dependencies.extend(deps)
                log(f"  [{completed}/{len(model_tasks)}] ✓ {mn} ({len(details)} details, {len(deps)} deps)")
        except Exception as e:
            log(f"  [{completed}/{len(model_tasks)}] ERROR {mn}: {e}")

# ==============================================================  
# WRITE TO LAKEHOUSE
# ==============================================================

log("\n" + "="*80)
log("Writing output to Lakehouse")
log("="*80)

def write_table(data, name):
    """
    Write data to a Delta table. Schema is inferred from the first row (template).
    Creates empty table with schema if only template row exists.
    
    Args:
        data: List of dictionaries containing the data (first row is schema template)
        name: Name of the table
    """
    full_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"
    _iiq_registry[name] = ("tpl", data, max(len(data) - 1, 0))
    
    # Check if we only have the template row (length 1 means just the schema template)
    if len(data) == 1:
        log(f"⚠ No data for {name}, creating empty table with schema")
        # Use template to create empty DataFrame with correct schema
        df = spark.createDataFrame(pd.DataFrame(data))
        # Filter out the template row to create truly empty table
        empty_df = df.filter("1=0")
        empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)
        log(f"✓ Created empty table: {full_name}\n")
        return

    # Skip the template row (first row) and create DataFrame with actual data
    pandas_df = pd.DataFrame(data)
    actual_df = spark.createDataFrame(pandas_df.iloc[1:])

    log(f"Writing {len(data) - 1} rows → {full_name}")

    actual_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)

    log(f"✓ Wrote table: {full_name}\n")

from concurrent.futures import ThreadPoolExecutor as _IIQ_WPool
_iiq_write_jobs = [
    (all_model_details, "ModelDetail"),
    (all_model_dependencies, "ModelDependencies"),
]
with _IIQ_WPool(max_workers=MAX_PARALLEL_WORKERS) as _iiq_wex:
    _iiq_wfut = [_iiq_wex.submit(write_table, _d, _n) for _d, _n in _iiq_write_jobs]
    for _f in _iiq_wfut:
        _f.result()

# ==============================================================  
# END
# ==============================================================

heartbeat_running = False

log("\n" + "="*80)
log("PROCESS COMPLETE")
log(f"Finished at: {datetime.now()}")
log(f"Total runtime: {elapsed_min():.2f} minutes")
log("="*80)

if EXTRACT_FABRIC_APP_QUERIES:
    log("Resolving Fabric App query dependencies against extracted model objects...")
    fabric_app_export_queries, fabric_app_query_dependencies, fabric_app_query_status = _fabric_app_query_dependencies(
        fabric_app_queries_info, all_model_details[1:], fabric_app_models_info, datasets_info
    )
    for data, name in (
        (fabric_app_export_queries, "FabricAppQueries"),
        (fabric_app_query_dependencies, "FabricAppQueryDependencies"),
        (fabric_app_query_status, "FabricAppQueryDependencyStatus")
    ):
        _iiq_write_table_c1(data, name)
    log(
        f"Fabric App dependencies: {len(fabric_app_query_dependencies)} edges, "
        f"{len(fabric_app_query_status)} query status rows."
    )

# In[3]:


# ================================
# FABRIC REPORT METADATA EXTRACTOR (ReportWrapper Only)
# WITH AUTO-SCHEMA CREATION
# ================================

# %pip install semantic-link-labs --quiet

import time, re, math, json, base64, pandas as pd
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import sempy.fabric as fabric
from sempy.fabric import FabricRestClient
from sempy_labs.report import ReportWrapper

# Cache parsed JSONPath expressions (same results, parser built once per distinct expression)
import sys as _iiq_sys
from jsonpath_ng import ext as _iiq_jpext
_iiq_orig_parse = _iiq_jpext.parse
_iiq_parse_cache = {}
def _iiq_cached_parse(path, *a, **k):
    if a or k:
        return _iiq_orig_parse(path, *a, **k)
    r = _iiq_parse_cache.get(path)
    if r is None:
        r = _iiq_fast.get(path) or _iiq_orig_parse(path)
        _iiq_parse_cache[path] = r
    return r

# Plain recursive walks for the two generic JSONPath descendant searches that ReportWrapper.list_visuals runs for every visual
# ("$..*" in contains_key and "$..showAll" in find_show_all_with_jsonpath). Same matched values in the same order; only .value is used by the
# library for these two expressions. Guarded: a self-check against the installed jsonpath-ng must pass before the fast path is enabled.
import collections as _iiq_coll
import random as _iiq_random

_IIQ_Match = _iiq_coll.namedtuple("_IIQ_Match", ["value"])


class _IIQFastAllDescendants:
    """Same values as jsonpath_ng.ext.parse("$..*").find(data). jsonpath-ng up to 1.10 returns the value of every dict entry at any depth;
    1.11 also returns every array element (include_list_items=True). Parents come before children, children in order."""

    def __init__(self, include_list_items=False):
        self.include_list_items = include_list_items

    def find(self, data):
        out = []
        li = self.include_list_items

        def walk(node):
            if isinstance(node, dict):
                kids = list(node.values())
            elif isinstance(node, list):
                if not li:
                    for v in node:
                        walk(v)
                    return
                kids = node
            else:
                return
            out.extend(_IIQ_Match(v) for v in kids)
            for v in kids:
                walk(v)

        walk(data)
        return out


class _IIQFastKeyDescendants:
    """Same values as jsonpath_ng.ext.parse("$..<key>").find(data): the value of every dict entry named <key> at any depth."""

    def __init__(self, key):
        self.key = key

    def find(self, data):
        out = []
        key = self.key

        def walk(node):
            if isinstance(node, dict):
                if key in node:
                    out.append(_IIQ_Match(node[key]))
                for v in list(node.values()):
                    walk(v)
            elif isinstance(node, list):
                for v in node:
                    walk(v)

        walk(data)
        return out


def _iiq_make_fast(orig_parse=None):
    """Fast walks matching the installed jsonpath-ng. The array-element behaviour of "$..*" is probed once: {"a": [0]} gives 1 match
    in jsonpath-ng <= 1.10 and 2 matches in 1.11."""
    li = False
    if orig_parse is not None:
        try:
            li = len(orig_parse("$..*").find({"a": [0]})) == 2
        except Exception:
            li = False
    return {"$..*": _IIQFastAllDescendants(li), "$..showAll": _IIQFastKeyDescendants("showAll")}


def _iiq_selfcheck(orig_parse, docs=400, seed=20261017):
    """True only if the fast walks return exactly the same values (same objects, same order) as the installed jsonpath-ng on random documents."""
    rnd = _iiq_random.Random(seed)
    keys = ["showAll", "a", "b", "visual", "objects", "properties", "x"]

    def make(depth=0):
        r = rnd.random()
        if depth > 5 or r < 0.3:
            return rnd.choice([None, True, False, "s", 0, 1, 2.5, [], {}, "showAll"])
        if r < 0.7:
            return {k: make(depth + 1) for k in rnd.sample(keys, rnd.randint(0, 5))}
        return [make(depth + 1) for _ in range(rnd.randint(0, 4))]

    fast = _iiq_make_fast(orig_parse)
    try:
        for _ in range(docs):
            d = make()
            for expr, fobj in fast.items():
                a = [m.value for m in orig_parse(expr).find(d)]
                b = [m.value for m in fobj.find(d)]
                if len(a) != len(b) or any(x is not y for x, y in zip(a, b)):
                    return False
        return True
    except Exception:
        return False

_iiq_fast = _iiq_make_fast(_iiq_orig_parse) if _iiq_selfcheck(_iiq_orig_parse) else {}
_iiq_fast_enabled = bool(_iiq_fast)
print('Fast JSONPath descendant searches enabled:', _iiq_fast_enabled, flush=True)
_iiq_patched_modules = []
for _iiq_m in list(_iiq_sys.modules.values()):
    try:
        if getattr(_iiq_m, "__name__", "").startswith("sempy_labs") and vars(_iiq_m).get("parse") is _iiq_orig_parse:
            _iiq_m.parse = _iiq_cached_parse
            _iiq_patched_modules.append(_iiq_m.__name__)
    except Exception:
        pass
# Note: Using private module for resolve_dataset_from_report - consider this dependency if upgrading semantic-link-labs
from sempy_labs._helper_functions import resolve_dataset_from_report

# Uses shared configuration from Cell 0: LAKEHOUSE_SCHEMA, WORKSPACE_NAMES, SCAN_ALL_WORKSPACES, MAX_PARALLEL_WORKERS

EXTRACTION_TIMESTAMP = datetime.now()
REPORT_DATE = EXTRACTION_TIMESTAMP.strftime("%Y-%m-%d")
start_time = time.time()

# -----------------------------------
# Logging helpers
# -----------------------------------
def log(msg):
    print(msg, flush=True)

def elapsed_min():
    return (time.time() - start_time) / 60

# Heartbeat
import threading
heartbeat_running = True
def heartbeat():
    while heartbeat_running:
        time.sleep(1000)
        print(f"[Heartbeat] Still running… elapsed {elapsed_min():.2f} min", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# -----------------------------------
# Start banner
# -----------------------------------
log("="*80)
log("FABRIC REPORT METADATA EXTRACTION")
log(f"Started: {EXTRACTION_TIMESTAMP}")
log("="*80)

# ============================================
# AUTO-CREATE SCHEMA (LAKEHOUSE)
# ============================================
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
log(f"Using catalog: {CATALOG}")

schema_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}"
log(f"Ensuring lakehouse schema exists: {schema_name}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
log(f"✓ Schema is ready: {schema_name}\n")



# ==============================================================  
# COLLECTIONS & SCHEMA TEMPLATES
# ==============================================================
# Each collection includes a template row that defines the schema.
# This ensures empty tables can be created with correct column structure.

all_connections = [{"ReportID": "", "ModelID": "", "ReportDate": "", "ReportName": "", "Type": "", "ServerName": "", "WorkspaceName": ""}]
all_pages = [{"ReportName": "", "ReportID": "", "ModelID": "", "Id": "", "Name": "", "Number": 0, "Width": 0, "Height": 0, "HiddenFlag": "", "VisualCount": 0, "Type": "", "DisplayOption": "", "DataVisualCount": 0, "VisibleVisualCount": 0, "PageFilterCount": 0, "ReportDate": "", "WorkspaceName": ""}]
all_visuals = [{"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "Id": "", "Name": "", "Type": "", "DisplayType": "", "Title": "", "SubTitle": "", "AltText": "", "TabOrder": 0, "CustomVisualFlag": "", "HiddenFlag": "", "X": 0.0, "Y": 0.0, "Z": 0, "Width": 0.0, "Height": 0.0, "ObjectCount": 0, "VisualFilterCount": 0, "DataLimit": 0, "Divider": "", "RowSubTotals": "", "ColumnSubTotals": "", "DataVisual": "", "HasSparkline": "", "ParentGroup": "", "ReportDate": "", "WorkspaceName": ""}]
all_bookmarks = [{"ReportName": "", "ReportID": "", "ModelID": "", "Name": "", "Id": "", "PageName": "", "PageId": "", "VisualId": "", "VisualHiddenFlag": "", "SuppressData": "", "CurrentPageSelected": "", "ApplyVisualDisplayState": "", "ApplyToAllVisuals": "", "ReportDate": "", "WorkspaceName": ""}]
all_custom_visuals = [{"ReportName": "", "ReportID": "", "ModelID": "", "Name": "", "ReportDate": "", "WorkspaceName": ""}]
all_report_filters = [{"ReportName": "", "ReportID": "", "ModelID": "", "displayName": "", "TableName": "", "ObjectName": "", "ObjectType": "", "FilterType": "", "HiddenFilter": "", "LockedFilter": "", "HowCreated": "", "Used": "", "ReportDate": "", "WorkspaceName": ""}]
all_page_filters = [{"ReportName": "", "ReportID": "", "ModelID": "", "PageId": "", "PageName": "", "displayName": "", "TableName": "", "ObjectName": "", "ObjectType": "", "FilterType": "", "HiddenFilter": "", "LockedFilter": "", "HowCreated": "", "Used": "", "ReportDate": "", "WorkspaceName": ""}]
all_visual_filters = [{"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "VisualId": "", "TableName": "", "ObjectName": "", "ObjectType": "", "FilterType": "", "HiddenFilter": "", "LockedFilter": "", "displayName": "", "HowCreated": "", "Used": "", "ReportDate": "", "WorkspaceName": ""}]
all_visual_objects = [{"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "VisualId": "", "VisualName": "", "VisualType": "", "CustomVisualFlag": "", "TableName": "", "ObjectName": "", "ObjectType": "", "Source": "", "displayName": "", "ImplicitMeasure": "", "Sparkline": "", "VisualCalc": "", "Format": "", "ReportDate": "", "WorkspaceName": ""}]
all_report_level_measures = [{"ReportName": "", "ReportID": "", "ModelID": "", "TableName": "", "ObjectName": "", "ObjectType": "", "Expression": "", "HiddenFlag": "", "FormatString": "", "DataType": "", "DataCategory": "", "ReportDate": "", "WorkspaceName": ""}]
all_visual_interactions = [{"ReportName": "", "ReportID": "", "ModelID": "", "PageName": "", "PageId": "", "SourceVisualID": "", "TargetVisualID": "", "SourceVisualName": "", "TargetVisualName": "", "TypeID": "", "Type": "", "ReportDate": "", "WorkspaceName": ""}]

# ==============================================================
# NON-PBIR (CLASSIC LAYOUT) PARSER + getDefinition FETCH HELPERS
# ==============================================================
# Reports authored in the classic (non-PBIR) format are not readable by
# ReportWrapper. For those, we fetch the report definition the same way the
# PowerShell solution does (Fabric getDefinition API), take the legacy
# "report.json" (which IS the classic Report/Layout), and parse it in-memory
# with the port of "Report Detail Extract Script.csx" below. Connections are
# synthesized from "definition.pbir" (datasetReference) exactly like the PS.

def dig(obj, *path):
    cur = obj
    for key in path:
        if cur is None:
            return None
        if isinstance(key, int):
            cur = cur[key] if isinstance(cur, list) and -len(cur) <= key < len(cur) else None
        else:
            cur = cur[key] if isinstance(cur, dict) and key in cur else None
    return cur


def digs(obj, *path):
    v = dig(obj, *path)
    if v is None or isinstance(v, (dict, list)):
        return None
    if isinstance(v, bool):
        return "True" if v else "False"
    return str(v)


def parse_json_field(parent, key):
    raw = dig(parent, key)
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return raw
    if not isinstance(raw, str) or raw.strip() == "":
        return None
    try:
        return json.loads(raw)
    except Exception:
        return None


def to_int(v, default=0):
    if v is None:
        return default
    try:
        return int(math.ceil(float(v)))
    except (TypeError, ValueError):
        return default


def as_bool(v, default=False):
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    if isinstance(v, (int, float)):
        return v != 0
    if isinstance(v, str):
        return v.strip().lower() in ("true", "1")
    return default


def find_field(node):
    if isinstance(node, dict):
        for obj_type in ("Measure", "Column"):
            ref = node.get(obj_type)
            if isinstance(ref, dict) and "Property" in ref:
                return (dig(ref, "Expression", "SourceRef", "Entity"), ref.get("Property"), obj_type)
        for value in node.values():
            found = find_field(value)
            if found:
                return found
    elif isinstance(node, list):
        for item in node:
            found = find_field(item)
            if found:
                return found
    return None


def resolve_filter_field(expr):
    if not isinstance(expr, dict):
        return (None, None, None)
    hier_level = expr.get("HierarchyLevel")
    if isinstance(hier_level, dict):
        level = dig(hier_level, "Level")
        hier = dig(hier_level, "Expression", "Hierarchy", "Hierarchy")
        entity = dig(hier_level, "Expression", "Hierarchy", "Expression", "SourceRef", "Entity")
        if hier is not None and level is not None:
            return (entity, f"{hier}.{level}", "Hierarchy")
    return find_field(expr) or (None, None, None)


def filter_how_created(filter_type):
    if filter_type == "Advanced":
        return "Manual"
    if filter_type:
        return "Auto"
    return ""


_LIVE_TYPES = ("pbiServiceLive", "pbiServiceXmlaStyleLive", "analysisServicesDatabaseLive")


def _extract_server_name(connection_string):
    if not connection_string:
        return ""
    cs_lower = connection_string.lower()
    if "data source=" not in cs_lower or "initial catalog=" not in cs_lower:
        return ""
    start = cs_lower.index("data source=") + len("data source=")
    semi = cs_lower.find(";", start)
    if semi == -1:
        semi = len(connection_string)
    return connection_string[start:semi] if semi > start else ""


def parse_connections(conn_json_str, report_id_override=None, model_id_override=None):
    server_name = model_id = report_id = conn_type = ""
    conn = None
    if conn_json_str:
        if isinstance(conn_json_str, (dict, list)):
            conn = conn_json_str
        elif isinstance(conn_json_str, (bytes, bytearray)):
            try:
                conn = json.loads(bytes(conn_json_str).decode("utf-8-sig"))
            except Exception:
                conn = None
        elif isinstance(conn_json_str, str) and conn_json_str.strip():
            try:
                conn = json.loads(conn_json_str.lstrip("\ufeff"))
            except Exception:
                conn = None
    has_conn = isinstance(conn, dict)
    if has_conn:
        try:
            for o in (dig(conn, "Connections") or []):
                conn_type = digs(o, "ConnectionType") or conn_type
                if conn_type in _LIVE_TYPES:
                    model_id = digs(conn, "RemoteArtifacts", 0, "DatasetId") or model_id
                    report_id = digs(conn, "RemoteArtifacts", 0, "ReportId") or report_id
                else:
                    model_id = digs(o, "PbiModelDatabaseName") or model_id
                server_name = _extract_server_name(digs(o, "ConnectionString")) or server_name
        except Exception:
            model_id = digs(conn, "RemoteArtifacts", 0, "DatasetId") or model_id
            report_id = digs(conn, "RemoteArtifacts", 0, "ReportId") or report_id
            conn_type = "localPowerQuery"
    if report_id_override:
        report_id = report_id_override
    if model_id_override:
        model_id = model_id_override
    return {"server_name": server_name or "", "model_id": model_id or "",
            "report_id": report_id or "", "conn_type": conn_type or "", "has_conn": has_conn}


SELECT_CANDIDATES = [
    ("Column",  ["Column", "Property"], ["Column", "Expression", "SourceRef", "Source"]),
    ("Measure", ["Measure", "Property"], ["Measure", "Expression", "SourceRef", "Source"]),
    ("Column",  ["Arithmetic", "Left", "Aggregation", "Expression", "Column", "Property"],  ["Arithmetic", "Left", "Aggregation", "Expression", "Column", "Expression", "SourceRef", "Source"]),
    ("Column",  ["Arithmetic", "Right", "Aggregation", "Expression", "Column", "Property"], ["Arithmetic", "Right", "Aggregation", "Expression", "Column", "Expression", "SourceRef", "Source"]),
    ("Measure", ["Arithmetic", "Left", "Aggregation", "Expression", "Measure", "Property"], ["Arithmetic", "Left", "Aggregation", "Expression", "Measure", "Expression", "SourceRef", "Source"]),
    ("Measure", ["Arithmetic", "Right", "Aggregation", "Expression", "Measure", "Property"], ["Arithmetic", "Right", "Aggregation", "Expression", "Measure", "Expression", "SourceRef", "Source"]),
    ("Measure", ["Arithmetic", "Right", "Measure", "Property"], ["Arithmetic", "Right", "Measure", "Expression", "SourceRef", "Source"]),
    ("Column",  ["Arithmetic", "Left", "Column", "Property"],  ["Arithmetic", "Left", "Column", "Expression", "SourceRef", "Source"]),
    ("Measure", ["Arithmetic", "Left", "Measure", "Property"], ["Arithmetic", "Left", "Measure", "Expression", "SourceRef", "Source"]),
    ("Column",  ["Arithmetic", "Right", "Column", "Property"], ["Arithmetic", "Right", "Column", "Expression", "SourceRef", "Source"]),
    ("Column",  ["Aggregation", "Expression", "Column", "Property"],  ["Aggregation", "Expression", "Column", "Expression", "SourceRef", "Source"]),
    ("Measure", ["Aggregation", "Expression", "Measure", "Property"], ["Aggregation", "Expression", "Measure", "Expression", "SourceRef", "Source"]),
]

_COLOR_SPECS = [
    (("singleVisual", "objects", "labels"), "color", "Label"),
    (("singleVisual", "objects", "categoryAxis"), "labelColor", "X Axis Color"),
    (("singleVisual", "objects", "categoryAxis"), "titleColor", "X Axis Title Color"),
    (("singleVisual", "objects", "valueAxis"), "labelColor", "Y Axis Color"),
    (("singleVisual", "objects", "valueAxis"), "titleColor", "Y Axis Title Color"),
    (("singleVisual", "objects", "categoryLabels"), "color", "Category Label"),
    (("singleVisual", "objects", "values"), "backColor", "Conditional Formatting (Background Color)"),
    (("singleVisual", "objects", "values"), "fontColor", "Conditional Formatting (Font Color)"),
    (("singleVisual", "vcObjects", "title"), "fontColor", "Title Font Color"),
    (("singleVisual", "vcObjects", "title"), "background", "Title Background"),
    (("singleVisual", "vcObjects", "background"), "color", "Background"),
    (("singleVisual", "vcObjects", "border"), "color", "Border"),
    (("singleVisual", "vcObjects", "dropShadow"), "color", "Drop Shadow"),
]

OBJECT_EXTRACTORS = [
    (c, ("properties", p, "solid", "color", "expr"), s) for (c, p, s) in _COLOR_SPECS
] + [
    (("singleVisual", "objects", "text"), ("properties", "text", "expr"), "Text"),
    (("singleVisual", "objects", "values"), ("properties", "icon", "value", "expr"), "Conditional Formatting (Icon)"),
    (("singleVisual", "objects", "values"), ("properties", "webURL", "expr"), "Conditional Formatting (WebURL)"),
    (("singleVisual", "objects", "categoryAxis"), ("properties", "start", "expr"), "Y Axis Minimum"),
    (("singleVisual", "objects", "categoryAxis"), ("properties", "end", "expr"), "Y Axis Minimum"),
    (("singleVisual", "vcObjects", "title"), ("properties", "text", "expr"), "Title Text"),
    (("singleVisual", "vcObjects", "title"), ("properties", "text", "solid", "color", "expr"), "Title Text"),
]


def _table_resolver(from_list):
    alias = {}
    for t in (from_list or []):
        name = digs(t, "Name")
        if name is not None:
            alias[name] = digs(t, "Entity") or ""
    return lambda src: alias.get(src, "") if src is not None else ""


def _vo_row(table, obj, obj_type, source, display_name, applied_filter_version):
    return {"TableName": table or "", "ObjectName": obj, "ObjectType": obj_type,
            "Source": source, "displayName": display_name, "AppliedFilterVersion": applied_filter_version}


def extract_visual_objects(config, applied_filter_version):
    rows = []
    select = dig(config, "singleVisual", "prototypeQuery", "Select")
    if isinstance(select, list):
        resolve = _table_resolver(dig(config, "singleVisual", "prototypeQuery", "From"))
        for sel in select:
            object_name, object_type, src, is_spark = "", "", None, False
            for obj_type, name_path, src_path in SELECT_CANDIDATES:
                if dig(sel, *name_path) is not None:
                    object_name = digs(sel, *name_path)
                    object_type = obj_type
                    src = digs(sel, *src_path)
            level = dig(sel, "HierarchyLevel", "Level")
            if level is not None:
                hier = digs(sel, "HierarchyLevel", "Expression", "Hierarchy", "Hierarchy")
                object_name = f"{hier}.{digs(sel, 'HierarchyLevel', 'Level')}"
                object_type = "Hierarchy"
                src = digs(sel, "HierarchyLevel", "Expression", "Hierarchy", "Expression", "SourceRef", "Source")
            if dig(sel, "SparklineData", "Measure", "Measure", "Property") is not None:
                object_name = digs(sel, "SparklineData", "Measure", "Measure", "Property")
                object_type = "Measure"
                is_spark = True
                src = digs(sel, "SparklineData", "Measure", "Measure", "Expression", "SourceRef", "Source")
            if dig(sel, "SparklineData", "Measure", "Aggregation", "Expression", "Column", "Property") is not None:
                object_name = digs(sel, "SparklineData", "Measure", "Aggregation", "Expression", "Column", "Property")
                object_type = "Column"
                is_spark = True
                src = digs(sel, "SparklineData", "Measure", "Aggregation", "Expression", "Column", "Expression", "SourceRef", "Source")
            display_name = digs(config, "singleVisual", "columnProperties", digs(sel, "Name"), "displayName")
            source_label = "Sparkline" if is_spark else "Standard"
            rows.append(_vo_row(resolve(src), object_name, object_type, source_label, display_name, applied_filter_version))
            if is_spark and dig(sel, "SparklineData", "Groupings", 0, "Column", "Property") is not None:
                g_obj = digs(sel, "SparklineData", "Groupings", 0, "Column", "Property")
                g_src = digs(sel, "SparklineData", "Groupings", 0, "Column", "Expression", "SourceRef", "Source")
                rows.append(_vo_row(resolve(g_src), g_obj, "Column", source_label, display_name, None))
    for container_path, expr_subpath, source in OBJECT_EXTRACTORS:
        container = dig(config, *container_path)
        if not isinstance(container, list):
            continue
        for child in container:
            expr = dig(child, *expr_subpath)
            if expr is None:
                continue
            found = find_field(expr)
            if not found:
                continue
            entity, prop, obj_type = found
            rows.append(_vo_row(entity, prop, obj_type, source, digs(child, "displayName"), None))
    return rows


_INTERACTION_TYPES = ["blank", "Filter", "Highlight", "None"]


def _filter_fields(o):
    filter_type = digs(o, "type")
    table, obj, obj_type = resolve_filter_field(dig(o, "expression"))
    return {"displayName": digs(o, "displayName"), "TableName": table or "",
            "ObjectName": obj if obj is not None else "", "ObjectType": obj_type or "",
            "FilterType": filter_type, "HiddenFilter": digs(o, "isHiddenInViewMode"),
            "LockedFilter": digs(o, "isLockedInViewMode"), "HowCreated": filter_how_created(filter_type),
            "Used": "False", "AppliedFilterVersion": digs(o, "filter", "Version")}


def _page_type(display_opt, width, height):
    if display_opt == 3 and width == 320 and height == 240:
        return "Tooltip"
    if width == 816 and height == 1056:
        return "Letter"
    if width == 960 and height == 720:
        return "4:3"
    if width == 1280 and height == 720:
        return "16:9"
    return "Custom"


def _clean_dax(s):
    return (s or "").replace("\t", " ").replace("\r\n", " ").replace("\n", " ")


def parse_layout(layout, report_name):
    out = {k: [] for k in ("CustomVisuals", "ReportFilters", "PageFilters", "VisualFilters",
                           "VisualObjects", "Visuals", "Bookmarks", "Pages", "VisualInteractions",
                           "ReportLevelMeasures")}
    custom_visual_names = set()
    for o in (dig(layout, "resourcePackages") or []):
        if dig(o, "resourcePackage", "type") == 0:
            name = digs(o, "resourcePackage", "name")
            out["CustomVisuals"].append({"Name": name})
            if name:
                custom_visual_names.add(name)
    for o in (parse_json_field(layout, "filters") or []):
        out["ReportFilters"].append(_filter_fields(o))
    config = parse_json_field(layout, "config")

    def process_entities(entities):
        for ent in (entities or []):
            table_name = digs(ent, "name") or digs(ent, "Name")
            measures = dig(ent, "measures")
            if measures is None:
                measures = dig(ent, "Measures")
            for m in (measures or []):
                expr = digs(m, "expression") or digs(m, "Expression") or ""
                fmt = digs(m, "formatInformation", "formatString") or ""
                out["ReportLevelMeasures"].append({"TableName": table_name,
                    "ObjectName": digs(m, "name") or digs(m, "Name"), "ObjectType": "Measure",
                    "Expression": _clean_dax(expr), "HiddenFlag": "true" if as_bool(dig(m, "hidden")) else "false",
                    "FormatString": _clean_dax(fmt)})

    if isinstance(config, dict):
        model_ext = dig(config, "modelExtensions")
        if model_ext is None:
            model_ext = dig(config, "ModelExtensions")
        for me in (model_ext or []):
            ents = dig(me, "entities")
            if ents is None:
                ents = dig(me, "Entities")
            process_entities(ents)
        ext = dig(config, "Extension")
        if ext is not None:
            process_entities(dig(ext, "Entities"))

    pages_by_id = {}
    for o in (dig(layout, "sections") or []):
        page_id = digs(o, "name")
        page_name = digs(o, "displayName")
        if not page_name or not page_name.strip():
            page_name = report_name
        page_config = parse_json_field(o, "config")
        page_flt = parse_json_field(o, "filters")
        containers = dig(o, "visualContainers") or []
        width = to_int(dig(o, "width"))
        height = to_int(dig(o, "height"))
        display_opt = to_int(dig(o, "displayOption"))
        out["Pages"].append({"Id": page_id, "Name": page_name, "Number": to_int(dig(o, "ordinal"), 0),
            "Width": width, "Height": height, "DisplayOption": str(display_opt),
            "HiddenFlag": dig(page_config, "visibility") == 1, "VisualCount": len(containers),
            "DataVisualCount": 0, "VisibleVisualCount": 0,
            "PageFilterCount": len(page_flt) if isinstance(page_flt, list) else 0,
            "Type": _page_type(display_opt, width, height)})
        pages_by_id[page_id] = page_name
        for rel in (dig(page_config, "relationships") or []):
            tid = to_int(dig(rel, "type"), -1)
            out["VisualInteractions"].append({"PageName": page_name, "PageId": page_id,
                "SourceVisualID": digs(rel, "source"), "SourceVisualName": "",
                "TargetVisualID": digs(rel, "target"), "TargetVisualName": "", "TypeID": tid,
                "Type": _INTERACTION_TYPES[tid] if 0 <= tid < len(_INTERACTION_TYPES) else ""})
        for o2 in (page_flt or []):
            row = _filter_fields(o2)
            row["PageId"] = page_id
            row["PageName"] = page_name
            out["PageFilters"].append(row)
        for vc in containers:
            config_v = parse_json_field(vc, "config")
            visual_id = digs(config_v, "name")
            visual_type = digs(config_v, "singleVisual", "visualType") or "visualGroup"
            custom_flag = visual_type in custom_visual_names
            visual_name = digs(config_v, "singleVisualGroup", "displayName") or ""
            literal = digs(config_v, "singleVisual", "vcObjects", "title", 0, "properties", "text", "expr", "Literal", "Value")
            if literal is not None and len(literal) >= 2:
                visual_name = literal[1:-1]
            if not visual_name:
                visual_name = visual_type
            vis_hidden = (digs(config_v, "singleVisual", "display", "mode") == "hidden") or as_bool(dig(config_v, "singleVisualGroup", "isHidden"))
            applied_fv = digs(config_v, "singleVisual", "objects", "general", 0, "properties", "filter", "filter", "Version")
            select = dig(config_v, "singleVisual", "prototypeQuery", "Select")
            obj_count = len(select) if isinstance(select, list) else 0
            for vo in extract_visual_objects(config_v, applied_fv):
                out["VisualObjects"].append({"PageName": page_name, "PageId": page_id, "VisualId": visual_id,
                    "VisualName": visual_name, "VisualType": visual_type, "AppliedFilterVersion": vo["AppliedFilterVersion"],
                    "CustomVisualFlag": custom_flag, "TableName": vo["TableName"], "ObjectName": vo["ObjectName"],
                    "ObjectType": vo["ObjectType"], "ImplicitMeasure": False, "Sparkline": False,
                    "VisualCalc": False, "Format": "", "Source": vo["Source"], "displayName": vo["displayName"]})
            out["Visuals"].append({"PageName": page_name, "PageId": page_id, "Id": visual_id, "Name": visual_name,
                "Type": visual_type, "DisplayType": visual_type, "Title": "", "SubTitle": "", "AltText": "",
                "CustomVisualFlag": custom_flag, "HiddenFlag": vis_hidden, "X": to_int(dig(vc, "x")),
                "Y": to_int(dig(vc, "y")), "Z": to_int(dig(vc, "z")), "Width": to_int(dig(vc, "width")),
                "Height": to_int(dig(vc, "height")), "ObjectCount": obj_count, "VisualFilterCount": 0,
                "DataLimit": 0, "RowSubTotals": False, "ColumnSubTotals": False, "DataVisual": False,
                "HasSparkline": False, "ParentGroup": digs(config_v, "parentGroupName") or ""})
            for o3 in (parse_json_field(vc, "filters") or []):
                row = _filter_fields(o3)
                row["PageName"] = page_name
                row["PageId"] = page_id
                row["VisualId"] = visual_id
                row["VisualName"] = visual_name
                out["VisualFilters"].append(row)

    coords = {v["Id"]: (v["X"], v["Y"]) for v in out["Visuals"]}
    for v in out["Visuals"]:
        parent = v["ParentGroup"]
        if parent and parent in coords:
            px, py = coords[parent]
            v["X"] += px
            v["Y"] += py

    def add_leaf(node):
        if dig(node, "explorationState") is None:
            return
        page_id = digs(node, "explorationState", "activeSection")
        out["Bookmarks"].append({"Name": digs(node, "displayName"), "Id": digs(node, "name"),
            "PageName": pages_by_id.get(page_id, ""), "PageId": page_id, "VisualId": "",
            "VisualHiddenFlag": False, "SuppressData": False, "CurrentPageSelected": False,
            "ApplyVisualDisplayState": False, "ApplyToAllVisuals": False})

    if isinstance(config, dict):
        for bk in (dig(config, "bookmarks") or []):
            children = dig(bk, "children")
            if children is not None:
                for child in children:
                    add_leaf(child)
            else:
                add_leaf(bk)
    return out


def _get_report_definition_parts(ws_id, rpt_id):
    """Fetch a report's definition via the Fabric getDefinition API and return
    {part_path: bytes}. Mirrors the PowerShell Export-ReportDefinitionAsPbix
    staging (handles 200 and 202 long-running). Returns None on any failure so
    the caller can fall back to the ReportWrapper path."""
    if not ws_id or not rpt_id:
        return None
    try:
        client = FabricRestClient()
        url = f"v1/workspaces/{ws_id}/reports/{rpt_id}/getDefinition"
        resp = client.post(url, json={})
        status = getattr(resp, "status_code", None)
        body = None
        if status == 200:
            body = resp.json()
        elif status == 202:
            op_url = resp.headers.get("Location") or resp.headers.get("location")
            op_rel = op_url
            if op_url and op_url.lower().startswith("http"):
                idx = op_url.find("/v1/")
                op_rel = op_url[idx + 1:] if idx != -1 else op_url
            try:
                retry = int(resp.headers.get("Retry-After", "3") or "3")
            except Exception:
                retry = 3
            _iiq_deadline = time.time() + 120 * max(1, retry)  # same overall ceiling as 120 polls at the server's Retry-After
            _iiq_poll = 1
            while True:
                time.sleep(_iiq_poll)
                op = client.get(op_rel)
                st = (op.json() or {}).get("status")
                if st == "Succeeded":
                    break
                if st == "Failed":
                    return None
                try:
                    retry = int(op.headers.get("Retry-After", str(retry)) or retry)
                except Exception:
                    pass
                if time.time() >= _iiq_deadline:
                    break
                _iiq_poll = min(max(1, retry), _iiq_poll + 1)
            res = client.get(op_rel.rstrip("/") + "/result")
            body = res.json()
        else:
            return None
        parts = ((body or {}).get("definition") or {}).get("parts") or []
        decoded = {}
        for p in parts:
            path = p.get("path", "")
            payload = p.get("payload", "")
            if p.get("payloadType") == "InlineBase64":
                try:
                    decoded[path] = base64.b64decode(payload)
                except Exception:
                    decoded[path] = b""
            else:
                decoded[path] = (payload or "").encode("utf-8")
        return decoded
    except Exception:
        return None


def _is_classic_layout(parts):
    """Classic (non-PBIR) reports return a root-level 'report.json' (the legacy
    Report/Layout). PBIR reports place everything under a 'definition/' folder."""
    return "report.json" in parts and not any(p.startswith("definition/") for p in parts)


def _synth_connections_from_pbir(pbir_raw, rpt_id):
    """Build ServerName/ModelID/Type from definition.pbir's datasetReference,
    exactly like the PowerShell synthesized Connections file."""
    info = {"server_name": "", "model_id": "", "conn_type": ""}
    if not pbir_raw:
        return info
    try:
        pbir = json.loads(bytes(pbir_raw).decode("utf-8-sig"))
    except Exception:
        return info
    ds = pbir.get("datasetReference", {}) or {}
    conn_string, dataset_id = None, ""
    by_conn, by_path = ds.get("byConnection"), ds.get("byPath")
    if by_conn and by_conn.get("connectionString"):
        conn_string = by_conn.get("connectionString")
        m = re.search(r"semanticmodelid=([0-9a-fA-F-]+)", conn_string)
        if m:
            dataset_id = m.group(1)
    elif by_path and by_path.get("path"):
        conn_string = "byPath:" + by_path.get("path")
    if conn_string:
        conn_obj = {"Version": "3.0",
                    "Connections": [{"Name": "EntityDataSource", "ConnectionString": conn_string, "ConnectionType": "pbiServiceLive"}],
                    "RemoteArtifacts": [{"DatasetId": dataset_id, "ReportId": rpt_id}]}
        parsed = parse_connections(json.dumps(conn_obj))
        info.update(server_name=parsed["server_name"], model_id=parsed["model_id"], conn_type=parsed["conn_type"])
    return info


def _classic_bool(v):
    if isinstance(v, bool):
        return "True" if v else "False"
    if v is None:
        return "False"
    return "True" if str(v).strip().lower() in ("true", "1") else "False"


def extract_classic_report_metadata(parts, ws_name, rpt_name, rpt_id, model_id, report_date, result):
    """Parse a classic (non-PBIR) report definition into the same `result`
    structure ReportWrapper produces, mapped to the lakehouse table schemas."""
    raw = parts.get("report.json")
    layout = None
    if raw is not None:
        for enc in ("utf-8-sig", "utf-16-le", "utf-8"):
            try:
                layout = json.loads(bytes(raw).decode(enc))
                break
            except Exception:
                layout = None
    if not isinstance(layout, dict):
        result["error"] = "Classic report.json missing or invalid"
        return

    conn = _synth_connections_from_pbir(parts.get("definition.pbir"), rpt_id)
    mid = model_id or conn.get("model_id", "")
    out = parse_layout(layout, rpt_name)

    result["connections"].append({"ReportID": rpt_id, "ModelID": mid, "ReportDate": report_date,
        "ReportName": rpt_name, "Type": conn.get("conn_type", ""), "ServerName": conn.get("server_name", ""),
        "WorkspaceName": ws_name})

    base = {"ReportName": rpt_name, "ReportID": rpt_id, "ModelID": mid, "ReportDate": report_date, "WorkspaceName": ws_name}

    for p in out["Pages"]:
        result["pages"].append({**base, "Id": p["Id"], "Name": p["Name"], "Number": int(p["Number"]),
            "Width": int(p["Width"]), "Height": int(p["Height"]), "HiddenFlag": _classic_bool(p["HiddenFlag"]),
            "VisualCount": int(p["VisualCount"]), "Type": p["Type"], "DisplayOption": str(p["DisplayOption"]),
            "DataVisualCount": int(p["DataVisualCount"]), "VisibleVisualCount": int(p["VisibleVisualCount"]),
            "PageFilterCount": int(p["PageFilterCount"])})
    for v in out["Visuals"]:
        result["visuals"].append({**base, "PageName": v["PageName"], "PageId": v["PageId"], "Id": v["Id"],
            "Name": v["Name"], "Type": v["Type"], "DisplayType": v["DisplayType"], "Title": v["Title"],
            "SubTitle": v["SubTitle"], "AltText": v["AltText"], "TabOrder": 0, "CustomVisualFlag": _classic_bool(v["CustomVisualFlag"]),
            "HiddenFlag": _classic_bool(v["HiddenFlag"]), "X": float(v["X"]), "Y": float(v["Y"]), "Z": int(v["Z"]),
            "Width": float(v["Width"]), "Height": float(v["Height"]), "ObjectCount": int(v["ObjectCount"]),
            "VisualFilterCount": int(v["VisualFilterCount"]), "DataLimit": int(v["DataLimit"]),
            "Divider": "False", "RowSubTotals": _classic_bool(v["RowSubTotals"]), "ColumnSubTotals": _classic_bool(v["ColumnSubTotals"]),
            "DataVisual": _classic_bool(v["DataVisual"]), "HasSparkline": _classic_bool(v["HasSparkline"]), "ParentGroup": v["ParentGroup"]})
    for b in out["Bookmarks"]:
        result["bookmarks"].append({**base, "Name": b["Name"], "Id": b["Id"], "PageName": b["PageName"],
            "PageId": b["PageId"], "VisualId": b["VisualId"], "VisualHiddenFlag": _classic_bool(b["VisualHiddenFlag"]),
            "SuppressData": _classic_bool(b["SuppressData"]), "CurrentPageSelected": _classic_bool(b["CurrentPageSelected"]),
            "ApplyVisualDisplayState": _classic_bool(b["ApplyVisualDisplayState"]), "ApplyToAllVisuals": _classic_bool(b["ApplyToAllVisuals"])})
    for c in out["CustomVisuals"]:
        result["custom_visuals"].append({**base, "Name": c["Name"]})
    for f in out["ReportFilters"]:
        result["report_filters"].append({**base, "displayName": f["displayName"], "TableName": f["TableName"],
            "ObjectName": f["ObjectName"], "ObjectType": f["ObjectType"], "FilterType": f["FilterType"],
            "HiddenFilter": _classic_bool(f["HiddenFilter"]), "LockedFilter": _classic_bool(f["LockedFilter"]),
            "HowCreated": f["HowCreated"], "Used": f["Used"]})
    for f in out["PageFilters"]:
        result["page_filters"].append({**base, "PageId": f["PageId"], "PageName": f["PageName"],
            "displayName": f["displayName"], "TableName": f["TableName"], "ObjectName": f["ObjectName"],
            "ObjectType": f["ObjectType"], "FilterType": f["FilterType"], "HiddenFilter": _classic_bool(f["HiddenFilter"]),
            "LockedFilter": _classic_bool(f["LockedFilter"]), "HowCreated": f["HowCreated"], "Used": f["Used"]})
    for f in out["VisualFilters"]:
        result["visual_filters"].append({**base, "PageName": f["PageName"], "PageId": f["PageId"], "VisualId": f["VisualId"],
            "TableName": f["TableName"], "ObjectName": f["ObjectName"], "ObjectType": f["ObjectType"],
            "FilterType": f["FilterType"], "HiddenFilter": _classic_bool(f["HiddenFilter"]), "LockedFilter": _classic_bool(f["LockedFilter"]),
            "displayName": f["displayName"], "HowCreated": f["HowCreated"], "Used": f["Used"]})
    for v in out["VisualObjects"]:
        result["visual_objects"].append({**base, "PageName": v["PageName"], "PageId": v["PageId"], "VisualId": v["VisualId"],
            "VisualName": v["VisualName"], "VisualType": v["VisualType"], "CustomVisualFlag": _classic_bool(v["CustomVisualFlag"]),
            "TableName": v["TableName"], "ObjectName": v["ObjectName"], "ObjectType": v["ObjectType"], "Source": v["Source"],
            "displayName": v["displayName"], "ImplicitMeasure": _classic_bool(v["ImplicitMeasure"]), "Sparkline": _classic_bool(v["Sparkline"]),
            "VisualCalc": _classic_bool(v["VisualCalc"]), "Format": v["Format"]})
    for m in out["ReportLevelMeasures"]:
        result["report_level_measures"].append({**base, "TableName": m["TableName"], "ObjectName": m["ObjectName"],
            "ObjectType": m["ObjectType"], "Expression": m["Expression"], "HiddenFlag": _classic_bool(m["HiddenFlag"]),
            "FormatString": m["FormatString"], "DataType": "", "DataCategory": ""})
    for vi in out["VisualInteractions"]:
        result["visual_interactions"].append({**base, "PageName": vi["PageName"], "PageId": vi["PageId"],
            "SourceVisualID": vi["SourceVisualID"], "TargetVisualID": vi["TargetVisualID"],
            "SourceVisualName": vi["SourceVisualName"], "TargetVisualName": vi["TargetVisualName"],
            "TypeID": str(vi["TypeID"]), "Type": vi["Type"]})


# ==============================================================  
# PARALLEL REPORT EXTRACTION HELPER
# ==============================================================

def extract_report_metadata(ws_name, ws_id, rpt_name, rpt_id, model_id, report_date):
    """Extract metadata for a single report.

    ReportWrapper is the primary path and handles PBIR reports. It internally
    reads the report definition (the same getDefinition API) and raises for
    classic (non-PBIR) reports - typically an "only supported on PBIR" style
    error. When that happens we fall back to fetching the definition ourselves
    and parsing the legacy 'report.json' with the embedded classic parser.

    The fallback is gated by _is_classic_layout(), so a genuine PBIR failure for
    any other reason is preserved as the original error rather than being
    mis-parsed. Doing it this way avoids a redundant getDefinition call for the
    common PBIR case (ReportWrapper already makes it)."""
    result = {
        'connections': [],
        'pages': [],
        'visuals': [],
        'bookmarks': [],
        'custom_visuals': [],
        'report_filters': [],
        'page_filters': [],
        'visual_filters': [],
        'visual_objects': [],
        'report_level_measures': [],
        'visual_interactions': [],
        'error': None
    }
    
    try:
        rpt = ReportWrapper(report=rpt_name, workspace=ws_name)
        
        # Add connection record
        result['connections'].append({
            "ReportID": rpt_id,
            "ModelID": model_id,
            "ReportDate": report_date,
            "ReportName": rpt_name,
            "Type": "",
            "ServerName": "",
            "WorkspaceName": ws_name
        })
        
        # Pages
        df = rpt.list_pages()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['pages'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "Id": row.get("Page Name", ""),
                    "Name": row.get("Page Display Name", ""),
                    "Number": 0,
                    "Width": row.get("Width", 0),
                    "Height": row.get("Height", 0),
                    "HiddenFlag": str(bool(row.get("Hidden", False))),
                    "VisualCount": row.get("Visual Count", 0),
                    "Type": row.get("Display Option", ""),
                    "DisplayOption": row.get("Display Option", ""),
                    "DataVisualCount": row.get("Data Visual Count", 0),
                    "VisibleVisualCount": row.get("Visible Visual Count", 0),
                    "PageFilterCount": row.get("Page Filter Count", 0),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Visuals
        df = rpt.list_visuals()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['visuals'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "PageName": row.get("Page Display Name", ""),
                    "PageId": row.get("Page Name", ""),
                    "Id": row.get("Visual Name", ""),
                    "Name": row.get("Visual Name", ""),
                    "Type": row.get("Type", ""),
                    "DisplayType": row.get("Display Type", ""),
                    "Title": row.get("Title", ""),
                    "SubTitle": row.get("Sub Title", ""),
                    "AltText": row.get("Alt Text", ""),
                    "TabOrder": row.get("Tab Order", 0),
                    "CustomVisualFlag": str(bool(row.get("Custom Visual", False))),
                    "HiddenFlag": str(bool(row.get("Hidden", False))),
                    "X": row.get("X", 0),
                    "Y": row.get("Y", 0),
                    "Z": row.get("Z", 0),
                    "Width": row.get("Width", 0),
                    "Height": row.get("Height", 0),
                    "ObjectCount": row.get("Visual Object Count", 0),
                    "VisualFilterCount": row.get("Visual Filter Count", 0),
                    "DataLimit": row.get("Data Limit", 0),
                    "Divider": str(bool(row.get("Divider", False))),
                    "RowSubTotals": str(bool(row.get("Row Sub Totals", False))),
                    "ColumnSubTotals": str(bool(row.get("Column Sub Totals", False))),
                    "DataVisual": str(bool(row.get("Data Visual", False))),
                    "HasSparkline": str(bool(row.get("Has Sparkline", False))),
                    "ParentGroup": "",
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Bookmarks
        df = rpt.list_bookmarks()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['bookmarks'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "Name": row.get("Bookmark Display Name", ""),
                    "Id": row.get("Bookmark Name", ""),
                    "PageName": row.get("Page Display Name", ""),
                    "PageId": row.get("Page Name", ""),
                    "VisualId": row.get("Visual Name", ""),
                    "VisualHiddenFlag": str(bool(row.get("Visual Hidden", False))),
                    "SuppressData": str(bool(row.get("Suppress Data", False))),
                    "CurrentPageSelected": str(bool(row.get("Current Page Selected", False))),
                    "ApplyVisualDisplayState": str(bool(row.get("Apply Visual Display State", False))),
                    "ApplyToAllVisuals": str(bool(row.get("Apply To All Visuals", False))),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Custom Visuals
        df = rpt.list_custom_visuals()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['custom_visuals'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "Name": row.get("Custom Visual Display Name", ""),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Report Filters
        df = rpt.list_report_filters()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['report_filters'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "displayName": row.get("Filter Name", ""),
                    "TableName": row.get("Table Name", ""),
                    "ObjectName": row.get("Object Name", ""),
                    "ObjectType": row.get("Object Type", ""),
                    "FilterType": row.get("Type", ""),
                    "HiddenFilter": str(bool(row.get("Hidden", False))),
                    "LockedFilter": str(bool(row.get("Locked", False))),
                    "HowCreated": row.get("How Created", ""),
                    "Used": str(bool(row.get("Used", False))),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Page Filters
        df = rpt.list_page_filters()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['page_filters'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "PageId": row.get("Page Name", ""),
                    "PageName": row.get("Page Display Name", ""),
                    "displayName": row.get("Filter Name", ""),
                    "TableName": row.get("Table Name", ""),
                    "ObjectName": row.get("Object Name", ""),
                    "ObjectType": row.get("Object Type", ""),
                    "FilterType": row.get("Type", ""),
                    "HiddenFilter": str(bool(row.get("Hidden", False))),
                    "LockedFilter": str(bool(row.get("Locked", False))),
                    "HowCreated": row.get("How Created", ""),
                    "Used": str(bool(row.get("Used", False))),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Visual Filters
        df = rpt.list_visual_filters()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['visual_filters'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "PageName": row.get("Page Display Name", ""),
                    "PageId": row.get("Page Name", ""),
                    "VisualId": row.get("Visual Name", ""),
                    "TableName": row.get("Table Name", ""),
                    "ObjectName": row.get("Object Name", ""),
                    "ObjectType": row.get("Object Type", ""),
                    "FilterType": row.get("Type", ""),
                    "HiddenFilter": str(bool(row.get("Hidden", False))),
                    "LockedFilter": str(bool(row.get("Locked", False))),
                    "displayName": row.get("Filter Name", ""),
                    "HowCreated": row.get("How Created", ""),
                    "Used": str(bool(row.get("Used", False))),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Visual Objects
        df = rpt.list_visual_objects()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['visual_objects'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "PageName": row.get("Page Display Name", ""),
                    "PageId": row.get("Page Name", ""),
                    "VisualId": row.get("Visual Name", ""),
                    "VisualName": row.get("Visual Name", ""),
                    "VisualType": "",
                    "CustomVisualFlag": str(bool(False)),
                    "TableName": row.get("Table Name", ""),
                    "ObjectName": row.get("Object Name", ""),
                    "ObjectType": row.get("Object Type", ""),
                    "Source": "",
                    "displayName": row.get("Object Display Name", ""),
                    "ImplicitMeasure": str(bool(row.get("Implicit Measure", False))),
                    "Sparkline": str(bool(row.get("Sparkline", False))),
                    "VisualCalc": str(bool(row.get("Visual Calc", False))),
                    "Format": row.get("Format", ""),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Report-Level Measures
        df = rpt.list_report_level_measures()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['report_level_measures'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "TableName": row.get("Table Name", ""),
                    "ObjectName": row.get("Measure Name", ""),
                    "ObjectType": "Measure",
                    "Expression": row.get("Expression", ""),
                    "HiddenFlag": "False",
                    "FormatString": row.get("Format String", ""),
                    "DataType": row.get("Data Type", ""),
                    "DataCategory": row.get("Data Category", ""),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
        
        # Visual Interactions
        df = rpt.list_visual_interactions()
        if isinstance(df, pd.DataFrame) and not df.empty:
            for _, row in df.iterrows():
                result['visual_interactions'].append({
                    "ReportName": rpt_name,
                    "ReportID": rpt_id,
                    "ModelID": model_id,
                    "PageName": row.get("Page Display Name", ""),
                    "PageId": row.get("Page Name", ""),
                    "SourceVisualID": row.get("Source Visual Name", ""),
                    "TargetVisualID": row.get("Target Visual Name", ""),
                    "SourceVisualName": row.get("Source Visual Name", ""),
                    "TargetVisualName": row.get("Target Visual Name", ""),
                    "TypeID": "",
                    "Type": row.get("Type", ""),
                    "ReportDate": report_date,
                    "WorkspaceName": ws_name
                })
    
    except Exception as e:
        # ReportWrapper failed. For a classic (non-PBIR) report this is the
        # expected signal ("...only supported on PBIR..."). Fetch the report
        # definition via the Fabric getDefinition API and, if it is the legacy
        # layout, parse it with the embedded classic parser. _is_classic_layout
        # gates this, so a genuine PBIR failure for any other reason is kept as
        # the original error instead of being mis-handled.
        parts = None
        try:
            parts = _get_report_definition_parts(ws_id, rpt_id)
        except Exception:
            parts = None

        if parts is not None and _is_classic_layout(parts):
            # Discard any partial PBIR data captured before the failure.
            for _k in result:
                if _k != 'error':
                    result[_k] = []
            result['error'] = None
            try:
                extract_classic_report_metadata(parts, ws_name, rpt_name, rpt_id, model_id, report_date, result)
            except Exception as ce:
                result['error'] = f"Classic parse failed: {ce}"
        else:
            result['error'] = str(e)
    
    return result

# ==============================================================  
# GET WORKSPACES
# ==============================================================

workspaces_df = fabric.list_workspaces()

if not SCAN_ALL_WORKSPACES:
    workspaces_df = workspaces_df[workspaces_df["Name"].isin(WORKSPACE_NAMES)]
    if workspaces_df.empty:
        raise ValueError(f"No workspaces found matching: {WORKSPACE_NAMES}")
    log(f"Filtering to workspaces: {WORKSPACE_NAMES}")

log(f"Workspace count: {len(workspaces_df)}")
log("")

# ==============================================================  
# REPORT METADATA EXTRACTION (CROSS-WORKSPACE PARALLEL)
# ==============================================================

# Collect all report tasks across all workspaces first
all_report_tasks = []  # (ws_name, ws_id, rpt_name, rpt_id, model_id)

if not EXTRACT_REPORT_METADATA:
    log("\nSkipping report metadata extraction (EXTRACT_REPORT_METADATA=False)")
    log("Empty tables will be created with correct schema.")
else:
    for ws_row in workspaces_df.itertuples(index=False):
        ws_name = ws_row.Name
        ws_id = getattr(ws_row, "Id", None)
        log(f"\nScanning workspace: {ws_name} | Elapsed: {elapsed_min():.2f} min")

        try:
            reports_df = fabric.list_reports(workspace=ws_name)
            if reports_df is None or reports_df.empty:
                log("  No reports found.")
                continue

            log(f"  Reports found: {len(reports_df)}")
            _iiq_ds_pos = list(reports_df.columns).index("Dataset Id") if "Dataset Id" in reports_df.columns else None
            
            for rpt_row in reports_df.itertuples(index=False):
                rpt_name = rpt_row.Name
                rpt_id = rpt_row.Id
                
                model_id = ""
                if hasattr(rpt_row, 'DatasetId') and rpt_row.DatasetId is not None:
                    model_id = str(rpt_row.DatasetId)
                elif _iiq_ds_pos is not None and pd.notna(rpt_row[_iiq_ds_pos]) and str(rpt_row[_iiq_ds_pos]).strip():
                    model_id = str(rpt_row[_iiq_ds_pos])
                
                if not model_id:
                    try:
                        dataset_id, _, _, _ = resolve_dataset_from_report(
                            report=rpt_id, workspace=ws_name
                        )
                        model_id = str(dataset_id) if dataset_id is not None else ""
                    except Exception:
                        model_id = ""
                
                all_report_tasks.append((ws_name, ws_id, rpt_name, rpt_id, model_id))

        except Exception as e:
            log(f"ERROR accessing workspace {ws_name}: {e}")

# Process ALL reports across ALL workspaces in a single parallel pool
if not EXTRACT_REPORT_METADATA:
    pass  # Already logged above
elif all_report_tasks:
    log(f"\nExtracting {len(all_report_tasks)} reports in parallel (max {MAX_PARALLEL_WORKERS} workers)...")
    
    report_results = []
    
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_WORKERS) as executor:
        futures = {
            executor.submit(extract_report_metadata, ws_name, ws_id, rpt_name, rpt_id, model_id, REPORT_DATE): (ws_name, rpt_name)
            for ws_name, ws_id, rpt_name, rpt_id, model_id in all_report_tasks
        }
        
        completed = 0
        for future in as_completed(futures):
            completed += 1
            ws_name, rpt_name = futures[future]
            try:
                result = future.result()
                
                if result['error']:
                    log(f"  [{completed}/{len(all_report_tasks)}] ERROR {ws_name}/{rpt_name}: {result['error']}")
                else:
                    report_results.append(result)
                    log(f"  [{completed}/{len(all_report_tasks)}] ✓ {rpt_name}")
            except Exception as e:
                log(f"  [{completed}/{len(all_report_tasks)}] ERROR {rpt_name}: {e}")
    
    # Aggregate all results
    for result in report_results:
        all_connections.extend(result['connections'])
        all_pages.extend(result['pages'])
        all_visuals.extend(result['visuals'])
        all_bookmarks.extend(result['bookmarks'])
        all_custom_visuals.extend(result['custom_visuals'])
        all_report_filters.extend(result['report_filters'])
        all_page_filters.extend(result['page_filters'])
        all_visual_filters.extend(result['visual_filters'])
        all_visual_objects.extend(result['visual_objects'])
        all_report_level_measures.extend(result['report_level_measures'])
        all_visual_interactions.extend(result['visual_interactions'])
else:
    log("No reports to extract.")

# ==============================================================  
# WRITE TO LAKEHOUSE
# ==============================================================

log("\n" + "="*80)
log("Writing output to Lakehouse")
log("="*80)

def write_table(data, name):
    """
    Write data to a Delta table. Schema is inferred from the first row (template).
    Creates empty table with schema if only template row exists.
    
    Args:
        data: List of dictionaries containing the data (first row is schema template)
        name: Name of the table
    """
    full_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"
    _iiq_registry[name] = ("tpl", data, max(len(data) - 1, 0))
    
    # Check if we only have the template row (length 1 means just the schema template)
    if len(data) == 1:
        log(f"⚠ No data for {name}, creating empty table with schema")
        # Use template to create empty DataFrame with correct schema
        df = spark.createDataFrame(pd.DataFrame(data))
        # Filter out the template row to create truly empty table
        empty_df = df.filter("1=0")
        empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)
        log(f"✓ Created empty table: {full_name}\n")
        return

    # Skip the template row (first row) and create DataFrame with actual data
    pandas_df = pd.DataFrame(data)
    actual_df = spark.createDataFrame(pandas_df.iloc[1:])

    log(f"Writing {len(data) - 1} rows → {full_name}")

    actual_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)

    log(f"✓ Wrote table: {full_name}\n")

from concurrent.futures import ThreadPoolExecutor as _IIQ_WPool
_iiq_write_jobs = [
    (all_connections, "Connections"),
    (all_pages, "Pages"),
    (all_visuals, "Visuals"),
    (all_bookmarks, "Bookmarks"),
    (all_custom_visuals, "CustomVisuals"),
    (all_report_filters, "ReportFilters"),
    (all_page_filters, "PageFilters"),
    (all_visual_filters, "VisualFilters"),
    (all_visual_objects, "VisualObjects"),
    (all_report_level_measures, "ReportLevelMeasures"),
    (all_visual_interactions, "VisualInteractions"),
]
with _IIQ_WPool(max_workers=MAX_PARALLEL_WORKERS) as _iiq_wex:
    _iiq_wfut = [_iiq_wex.submit(write_table, _d, _n) for _d, _n in _iiq_write_jobs]
    for _f in _iiq_wfut:
        _f.result()

# ==============================================================  
# END
# ==============================================================

heartbeat_running = False

log("\n" + "="*80)
log("PROCESS COMPLETE")
log(f"Finished at: {datetime.now()}")
log(f"Total runtime: {elapsed_min():.2f} minutes")
log("="*80)


# In[4]:


# ================================
# FABRIC DATAFLOW DETAIL EXTRACTOR
# WITH AUTO-SCHEMA CREATION
# ================================
#
# This notebook extracts dataflow detail metadata (queries/entities)
# using Fabric REST APIs, similar to the PowerShell script from:
# https://github.com/chris1642/Power-BI-Backup-Impact-Analysis-Governance-Solution
#
# EXTRACTED DATA (written to lakehouse tables):
# 1. DataflowDetail - dataflow queries with M expressions
#
# Column names match the PowerShell script output:
# - Dataflow ID
# - Dataflow Name
# - Query Name
# - Query (M expression)
# - Report Date
# - Workspace Name - Dataflow Name
# ================================

# %pip install semantic-link-labs --quiet

import time, re, pandas as pd, json, base64
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import sempy.fabric as fabric
from sempy.fabric import FabricRestClient

# Uses shared configuration from Cell 0: LAKEHOUSE_SCHEMA, WORKSPACE_NAMES, SCAN_ALL_WORKSPACES

EXTRACTION_TIMESTAMP = datetime.now()
REPORT_DATE = EXTRACTION_TIMESTAMP.strftime("%Y-%m-%d")
start_time = time.time()

# -----------------------------------
# Logging helpers
# -----------------------------------
def log(msg):
    print(msg, flush=True)

def elapsed_min():
    return (time.time() - start_time) / 60

# Heartbeat
import threading
heartbeat_running = True
def heartbeat():
    while heartbeat_running:
        time.sleep(1000)
        print(f"[Heartbeat] Still running… elapsed {elapsed_min():.2f} min", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# -----------------------------------
# Start banner
# -----------------------------------
log("="*80)
log("FABRIC DATAFLOW DETAIL EXTRACTION")
log(f"Started: {EXTRACTION_TIMESTAMP}")
log("="*80)

# ============================================
# AUTO-CREATE SCHEMA (LAKEHOUSE)
# ============================================
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
log(f"Using catalog: {CATALOG}")

schema_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}"
log(f"Ensuring lakehouse schema exists: {schema_name}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
log(f"✓ Schema is ready: {schema_name}\n")

# ==============================================================  
# COLLECTIONS & SCHEMA TEMPLATES
# ==============================================================
# Each collection includes a template row that defines the schema.
# This ensures empty tables can be created with correct column structure.
# Schema matches the PowerShell script output from Final PS Script.txt

all_dataflow_details = [{
    "DataflowId": "",
    "DataflowName": "",
    "QueryName": "",
    "Query": "",
    "ReportDate": "",
    "WorkspaceName": "",
    "WorkspaceNameDataflowName": ""
}]

# ==============================================================  
# HELPER FUNCTIONS
# ==============================================================

def clean_name(name):
    """Clean up names for file/display purposes (matches PowerShell script pattern)"""
    clean = name.replace('[', '(').replace(']', ')')
    clean = re.sub(r'[^a-zA-Z0-9\(\)&,.\- ]', ' ', clean)
    return clean.strip()

def parse_power_query_document(document_content, dataflow_id, dataflow_name, workspace_name, report_date):
    """
    Parse Power Query document content to extract queries.
    Handles both Gen1 and Gen2 dataflow document formats.
    
    Args:
        document_content: The Power Query M document content
        dataflow_id: Dataflow ID
        dataflow_name: Dataflow name
        workspace_name: Workspace name
        report_date: Report date
    
    Returns:
        List of query dictionaries
    """
    queries = []
    
    clean_workspace_name = clean_name(workspace_name)
    clean_dataflow_name = clean_name(dataflow_name)
    workspace_dataflow_name = f"{clean_workspace_name} ~ {clean_dataflow_name}"
    
    # Unescape content if needed (Gen1 dataflows have escaped content)
    document_content = document_content.replace('\\r\\n', '\n').replace('\\n', '\n')
    document_content = document_content.replace('\\"', '"')
    
    # Split by "section Section1;" to get the queries section
    sections = document_content.split('section Section1;', 1)
    
    if len(sections) < 2:
        return queries
    
    queries_section = sections[1]
    
    # Use regex to find all queries in Power Query M document format
    # Pattern breakdown:
    #   (?s)                           - DOTALL mode: dot matches newlines
    #   (?:\[[^\]]*\]\s*)?             - Optional metadata annotations like [IsEnabled=false]
    #   shared\s+                       - "shared" keyword followed by whitespace
    #   (?:#"(.*?)"|([A-Za-z_]\w*))    - Query name: either #"quoted name" (group 1) or unquoted identifier (group 2)
    #   \s*=\s*                         - Assignment operator with optional whitespace
    #   (.*?)                           - Query expression (group 3) - non-greedy capture
    #   (?=...)                         - Lookahead: stop before next "shared" keyword or end of string
    # Supports both: shared QueryName = ... and shared #"Query Name With Spaces" = ...
    pattern = r'(?s)(?:\[[^\]]*\]\s*)?shared\s+(?:#"(.*?)"|([A-Za-z_]\w*))\s*=\s*(.*?)(?=(?:\[[^\]]*\]\s*)?shared\s+(?:#"(?:.*?)"|[A-Za-z_]\w*)\s*=|$)'
    matches = re.findall(pattern, queries_section)
    
    for match in matches:
        # Group 0 = hash-quoted name, Group 1 = unquoted name, Group 2 = expression
        query_name = match[0] if match[0] else match[1]
        query_expression = match[2].strip()
        
        # Remove trailing semicolons
        query_expression = re.sub(r';\s*$', '', query_expression).strip()
        
        # Skip if empty
        if not query_name or not query_expression:
            continue
        
        queries.append({
            "DataflowId": dataflow_id,
            "DataflowName": dataflow_name,
            "QueryName": query_name,
            "Query": query_expression,
            "ReportDate": report_date,
            "WorkspaceName": workspace_name,
            "WorkspaceNameDataflowName": workspace_dataflow_name
        })
    
    return queries

def extract_gen2_dataflow(client, workspace_id, dataflow_id, dataflow_name, workspace_name, report_date):
    """
    Extract Gen2 (Fabric) dataflow definition using getDefinition API.
    
    Args:
        client: FabricRestClient instance
        workspace_id: Workspace ID
        dataflow_id: Dataflow ID
        dataflow_name: Dataflow name
        workspace_name: Workspace name
        report_date: Report date
    
    Returns:
        List of query dictionaries
    """
    queries = []
    
    try:
        # Use Fabric API to get dataflow definition
        endpoint = f"v1/workspaces/{workspace_id}/dataflows/{dataflow_id}/getDefinition"
        response = client.post(endpoint, json={})
        
        if response.status_code != 200:
            return queries
        
        response_data = response.json()
        
        if not response_data.get('definition', {}).get('parts'):
            return queries
        
        # Find the .pq file in the parts
        for part in response_data['definition']['parts']:
            file_path = part.get('path', '')
            payload_type = part.get('payloadType', '')
            payload = part.get('payload', '')
            
            if file_path.endswith('.pq') and payload_type == 'InlineBase64':
                # Decode Base64 content
                try:
                    decoded_bytes = base64.b64decode(payload)
                    pq_content = decoded_bytes.decode('utf-8')
                    
                    # Parse the Power Query document
                    queries = parse_power_query_document(
                        pq_content,
                        dataflow_id,
                        dataflow_name,
                        workspace_name,
                        report_date
                    )
                    break
                except Exception as e:
                    log(f"      Error decoding Gen2 dataflow content: {e}")
    
    except Exception as e:
        log(f"    Could not extract Gen2 dataflow {dataflow_name}: {e}")
    
    return queries

def extract_gen1_dataflow(client, workspace_id, dataflow_id, dataflow_name, workspace_name, report_date):
    """
    Extract Gen1 (Power BI) dataflow definition using REST API.
    
    Args:
        client: FabricRestClient instance
        workspace_id: Workspace ID
        dataflow_id: Dataflow ID
        dataflow_name: Dataflow name
        workspace_name: Workspace name
        report_date: Report date
    
    Returns:
        List of query dictionaries
    """
    queries = []
    
    try:
        # Use Power BI API to get dataflow definition
        api_url = f"v1.0/myorg/groups/{workspace_id}/dataflows/{dataflow_id}"
        response = client.get(api_url)
        
        if response.status_code != 200:
            return queries
        
        dataflow_json = response.json()
        
        # Check for pbi:mashup document content
        if 'pbi:mashup' not in dataflow_json or 'document' not in dataflow_json['pbi:mashup']:
            return queries
        
        document_content = dataflow_json['pbi:mashup']['document']
        
        # Parse the Power Query document
        queries = parse_power_query_document(
            document_content,
            dataflow_id,
            dataflow_name,
            workspace_name,
            report_date
        )
    
    except Exception as e:
        log(f"    Could not extract Gen1 dataflow {dataflow_name}: {e}")
    
    return queries

# ==============================================================  
# GET WORKSPACES
# ==============================================================

workspaces_df = fabric.list_workspaces()

if not SCAN_ALL_WORKSPACES:
    workspaces_df = workspaces_df[workspaces_df["Name"].isin(WORKSPACE_NAMES)]
    if workspaces_df.empty:
        raise ValueError(f"No workspaces found matching: {WORKSPACE_NAMES}")
    log(f"Filtering to workspaces: {WORKSPACE_NAMES}")

log(f"Workspace count: {len(workspaces_df)}")
log("")

# Create REST client instance
client = FabricRestClient()

# ==============================================================  
# DATAFLOW DETAIL EXTRACTION (PARALLELIZED)
# ==============================================================

# Collect all dataflow tasks across workspaces first, then process in parallel
dataflow_extract_tasks = []  # (gen, ws_id, df_id, df_name, ws_name)

for ws_row in workspaces_df.itertuples(index=False):
    ws_name = ws_row.Name
    ws_id = ws_row.Id
    log(f"\nScanning workspace: {ws_name} | Elapsed: {elapsed_min():.2f} min")

    # -------------------- Gen1 Dataflows (Power BI API) --------------------
    try:
        dataflows_url = f"v1.0/myorg/groups/{ws_id}/dataflows"
        response = client.get(dataflows_url)
        
        if response.status_code == 200:
            dataflows = response.json().get('value', [])
            log(f"  Gen1 Dataflows found: {len(dataflows)}")
            for dataflow in dataflows:
                dataflow_extract_tasks.append(("gen1", ws_id, dataflow.get('objectId', ''), dataflow.get('name', ''), ws_name))
        else:
            log(f"  No Gen1 dataflows found")
    except Exception as e:
        log(f"  ERROR fetching Gen1 dataflows: {e}")

    # -------------------- Gen2 Dataflows (Fabric API) --------------------
    try:
        items_url = f"v1/workspaces/{ws_id}/items"
        response = client.get(items_url)
        
        if response.status_code == 200:
            items = response.json().get('value', [])
            gen2_dataflows = [item for item in items if item.get('type') == 'Dataflow']
            log(f"  Gen2 Dataflows found: {len(gen2_dataflows)}")
            for dataflow in gen2_dataflows:
                dataflow_extract_tasks.append(("gen2", ws_id, dataflow.get('id', ''), dataflow.get('displayName', ''), ws_name))
        else:
            log(f"  No Gen2 dataflows found")
    except Exception as e:
        log(f"  ERROR fetching Gen2 dataflows: {e}")

# Process all dataflow extractions in parallel
def extract_dataflow_task(task):
    gen, w_id, df_id, df_name, w_name = task
    if gen == "gen1":
        return extract_gen1_dataflow(client, w_id, df_id, df_name, w_name, REPORT_DATE)
    else:
        return extract_gen2_dataflow(client, w_id, df_id, df_name, w_name, REPORT_DATE)

if dataflow_extract_tasks:
    log(f"\nExtracting {len(dataflow_extract_tasks)} dataflows in parallel (max {MAX_PARALLEL_WORKERS} workers)...")
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_WORKERS) as executor:
        futures = {
            executor.submit(extract_dataflow_task, task): task
            for task in dataflow_extract_tasks
        }
        for future in as_completed(futures):
            task = futures[future]
            df_name = task[3]
            try:
                queries = future.result()
                if queries:
                    all_dataflow_details.extend(queries)
                    log(f"  ✓ {df_name}: {len(queries)} queries")
                else:
                    log(f"  ✓ {df_name}: no queries")
            except Exception as e:
                log(f"  ERROR extracting {df_name}: {e}")
else:
    log("No dataflows to extract.")

# ==============================================================  
# WRITE TO LAKEHOUSE
# ==============================================================

log("\n" + "="*80)
log("Writing output to Lakehouse")
log("="*80)

def write_table(data, name):
    """
    Write data to a Delta table. Schema is inferred from the first row (template).
    Creates empty table with schema if only template row exists.
    
    Args:
        data: List of dictionaries containing the data (first row is schema template)
        name: Name of the table
    """
    full_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"
    _iiq_registry[name] = ("tpl", data, max(len(data) - 1, 0))
    
    # Check if we only have the template row (length 1 means just the schema template)
    if len(data) == 1:
        log(f"No data for {name}, creating empty table with schema")
        # Use template to create empty DataFrame with correct schema
        df = spark.createDataFrame(pd.DataFrame(data))
        # Filter out the template row to create truly empty table
        empty_df = df.filter("1=0")
        empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)
        log(f"✓ Created empty table: {full_name}\n")
        return

    # Skip the template row (first row) and create DataFrame with actual data
    pandas_df = pd.DataFrame(data)
    actual_df = spark.createDataFrame(pandas_df.iloc[1:])

    log(f"Writing {len(data) - 1} rows → {full_name}")

    actual_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)

    log(f"✓ Wrote table: {full_name}\n")

write_table(all_dataflow_details, "DataflowDetail")

# ==============================================================  
# END
# ==============================================================

heartbeat_running = False

log("\n" + "="*80)
log("DATAFLOW DETAIL EXTRACTION COMPLETE")
log(f"Finished at: {datetime.now()}")
log(f"Total runtime: {elapsed_min():.2f} minutes")
log("="*80)


# In[5]:


# ================================
# MODEL COLUMN STATS EXTRACTOR
# ================================
#
# This cell extracts column-level storage statistics from semantic models
# using DMV queries via the XMLA endpoint. It collects:
# - Column cardinality and segment information
# - Data size, dictionary size, and hierarchy size
# - Temperature and access patterns for hybrid tables
# - Percentage of table and database size
# - Data type and encoding type
# - Row count per table
#
# Data is collected from all datasets across all target workspaces
# and written to a single ModelColumnStats table.
# ================================

import time, re, pandas as pd
from datetime import datetime
import sempy.fabric as fabric

# Uses shared configuration from Cell 0: LAKEHOUSE_SCHEMA, WORKSPACE_NAMES, SCAN_ALL_WORKSPACES

EXTRACTION_TIMESTAMP = datetime.now()
REPORT_DATE = EXTRACTION_TIMESTAMP.strftime("%Y-%m-%d")
start_time = time.time()

# -----------------------------------
# Logging helpers
# -----------------------------------
def log(msg):
    print(msg, flush=True)

def elapsed_min():
    return (time.time() - start_time) / 60

# Heartbeat
import threading
heartbeat_running = True
def heartbeat():
    while heartbeat_running:
        time.sleep(10)
        print(f"[Heartbeat] Still running… elapsed {elapsed_min():.2f} min", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# -----------------------------------
# Start banner
# -----------------------------------
log("="*80)
log("MODEL COLUMN STATS EXTRACTION")
log(f"Started: {EXTRACTION_TIMESTAMP}")
log("="*80)

# ============================================
# AUTO-CREATE SCHEMA (LAKEHOUSE)
# ============================================
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
log(f"Using catalog: {CATALOG}")

schema_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}"
log(f"Ensuring lakehouse schema exists: {schema_name}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
log(f"✓ Schema is ready: {schema_name}\n")


# ==============================================================
# COLLECTION & SCHEMA TEMPLATE
# ==============================================================
# The template row defines the schema for empty table creation.

all_column_stats = [{
    "ColumnStatsId": "",
    "WorkspaceName": "",
    "DatasetName": "",
    "DatasetId": "",
    "TableName": "",
    "ColumnName": "",
    "DataType": "",
    "EncodingType": "",
    "RowCount": 0,
    "Cardinality": 0,
    "TotalSize": 0,
    "DataSize": 0,
    "DictionarySize": 0,
    "HierarchySize": 0,
    "PctTable": 0.0,
    "PctDatabase": 0.0,
    "Segments": 0,
    "PageableSegments": 0,
    "ResidentSegments": 0,
    "Temperature": 0.0,
    "LastAccessed": None,
    "ReportDate": ""
}]

# ==============================================================
# UNIQUE ID GENERATION
# ==============================================================
import hashlib

def generate_column_stats_id(workspace_name: str, dataset_id: str, table_name: str, column_name: str, report_date: str) -> str:
    """
    Generate a unique identifier for a column stats row.
    Uses SHA-256 hash of the composite key truncated to 32 chars for readability.
    """
    composite_key = f"{workspace_name}|{dataset_id}|{table_name}|{column_name}|{report_date}"
    return hashlib.sha256(composite_key.encode()).hexdigest()[:32]

# ==============================================================
# SAFE TYPE CONVERSION HELPERS
# ==============================================================
# These handle pd.NA, np.nan, None, and other NA-like values that cause
# "boolean value of NA is ambiguous" errors when using `val or default`.

def safe_int(val, default: int = 0) -> int:
    """
    Safely convert a value to int, handling NA/NaN/None/pd.NA.
    
    Args:
        val: Value to convert (may be int, float, NA, NaN, None, or pd.NA)
        default: Default value if conversion fails
    
    Returns:
        Integer value or default
    """
    if val is None:
        return default
    if pd.isna(val):
        return default
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


def safe_float(val, default: float = 0.0) -> float:
    """
    Safely convert a value to float, handling NA/NaN/None/pd.NA.
    
    Args:
        val: Value to convert (may be int, float, NA, NaN, None, or pd.NA)
        default: Default value if conversion fails
    
    Returns:
        Float value or default
    """
    if val is None:
        return default
    if pd.isna(val):
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default

# ==============================================================
# DMV QUERY FUNCTION
# ==============================================================

def query_dmv(dataset: str, workspace: str, dmv_name: str) -> pd.DataFrame:
    """Execute a DMV query against the semantic model via XMLA endpoint."""
    dmv_dax_map = {
        "DISCOVER_STORAGE_TABLE_COLUMNS": "INFO.STORAGETABLECOLUMNS()",
        "DISCOVER_STORAGE_TABLE_COLUMN_SEGMENTS": "INFO.STORAGETABLECOLUMNSEGMENTS()",
    }

    dax_function = dmv_dax_map.get(dmv_name)
    if not dax_function:
        raise ValueError(f"Unknown DMV: {dmv_name}")

    df = fabric.evaluate_dax(
        dataset=dataset,
        workspace=workspace,
        dax_string=f"EVALUATE {dax_function}"
    )
    return df

def clean_column_names(df: pd.DataFrame) -> pd.DataFrame:
    """Remove brackets from column names."""
    df.columns = [col.replace("[", "").replace("]", "") for col in df.columns]
    return df

# ==============================================================
# COLUMN STATS EXTRACTION FUNCTION
# ==============================================================

def extract_column_stats(workspace_name: str, dataset_name: str, dataset_id: str, report_date: str) -> list:
    """
    Extract column-level storage statistics from a semantic model.

    Returns a list of dictionaries with column stats, or empty list on error.
    """
    results = []

    try:
        # Query DMVs
        df_storage_columns = query_dmv(dataset_name, workspace_name, "DISCOVER_STORAGE_TABLE_COLUMNS")
        df_segments = query_dmv(dataset_name, workspace_name, "DISCOVER_STORAGE_TABLE_COLUMN_SEGMENTS")

        if df_storage_columns.empty and df_segments.empty:
            log(f"      No storage data available")
            return results

        # Clean column names
        df_storage_columns = clean_column_names(df_storage_columns)
        df_segments = clean_column_names(df_segments)

        # Aggregate segments to column level (across all partitions)
        # Note: We group by DIMENSION_NAME + COLUMN_ID only, not TABLE_ID,
        # because TABLE_ID represents partitions and we want logical column totals
        if not df_segments.empty:
            df_segments_agg = df_segments.groupby(
                ["DIMENSION_NAME", "COLUMN_ID"],
                as_index=False
            ).agg({
                "USED_SIZE": "sum",
                "SEGMENT_NUMBER": "count",
                "RECORDS_COUNT": "sum",
                "TEMPERATURE": "max",
                "LAST_ACCESSED": "max",
                "ISPAGEABLE": "sum",
                "ISRESIDENT": "sum",
            }).rename(columns={
                "USED_SIZE": "data_size",
                "SEGMENT_NUMBER": "segment_count",
                "RECORDS_COUNT": "records_count",
                "TEMPERATURE": "temperature",
                "LAST_ACCESSED": "last_accessed",
                "ISPAGEABLE": "pageable_segments",
                "ISRESIDENT": "resident_segments",
            })
        else:
            df_segments_agg = pd.DataFrame(columns=[
                "DIMENSION_NAME", "COLUMN_ID", "data_size",
                "segment_count", "records_count", "temperature", "last_accessed",
                "pageable_segments", "resident_segments"
            ])

        # Aggregate storage columns (dictionary info, data type, encoding)
        # Note: We group by DIMENSION_NAME + COLUMN_ID only, not TABLE_ID,
        # to combine data across all partitions of the same logical table
        if not df_storage_columns.empty:
            # Build aggregation dict dynamically based on available columns
            agg_dict = {
                "DICTIONARY_SIZE": "sum",
                "ATTRIBUTE_NAME": "first",
            }
            # Add optional columns if they exist in the DataFrame
            if "DATATYPE" in df_storage_columns.columns:
                agg_dict["DATATYPE"] = "first"
            if "COLUMN_ENCODING" in df_storage_columns.columns:
                agg_dict["COLUMN_ENCODING"] = "first"
            
            df_dict_agg = df_storage_columns.groupby(
                ["DIMENSION_NAME", "COLUMN_ID"],
                as_index=False
            ).agg(agg_dict)
            
            # Rename columns
            rename_dict = {
                "DICTIONARY_SIZE": "dictionary_size",
                "ATTRIBUTE_NAME": "column_name",
            }
            if "DATATYPE" in df_dict_agg.columns:
                rename_dict["DATATYPE"] = "data_type"
            if "COLUMN_ENCODING" in df_dict_agg.columns:
                rename_dict["COLUMN_ENCODING"] = "encoding_type"
            
            df_dict_agg = df_dict_agg.rename(columns=rename_dict)
        else:
            df_dict_agg = pd.DataFrame(columns=[
                "DIMENSION_NAME", "COLUMN_ID", "dictionary_size", "column_name",
                "data_type", "encoding_type"
            ])

        # Join segments and dictionary info
        if df_segments_agg.empty and df_dict_agg.empty:
            return results
            
        df_result = df_segments_agg.merge(
            df_dict_agg,
            how="outer",
            on=["DIMENSION_NAME", "COLUMN_ID"]
        )

        # Ensure data_type and encoding_type columns exist
        if "data_type" not in df_result.columns:
            df_result["data_type"] = ""
        if "encoding_type" not in df_result.columns:
            df_result["encoding_type"] = ""
        
        # Calculate row count per table (max of records_count across columns in the table)
        # This represents the actual row count of the table
        df_table_rows = df_result.groupby("DIMENSION_NAME", as_index=False).agg({
            "records_count": "max"
        }).rename(columns={"records_count": "table_row_count"})
        df_result = df_result.merge(df_table_rows, on="DIMENSION_NAME", how="left")

        # Fill NA values explicitly using pd.to_numeric to handle pd.NA properly
        # This avoids "boolean value of NA is ambiguous" errors
        df_result["data_size"] = pd.to_numeric(df_result.get("data_size"), errors="coerce").fillna(0).astype("int64")
        df_result["dictionary_size"] = pd.to_numeric(df_result.get("dictionary_size"), errors="coerce").fillna(0).astype("int64")
        df_result["segment_count"] = pd.to_numeric(df_result.get("segment_count"), errors="coerce").fillna(0).astype("int64")
        df_result["records_count"] = pd.to_numeric(df_result.get("records_count"), errors="coerce").fillna(0).astype("int64")
        df_result["pageable_segments"] = pd.to_numeric(df_result.get("pageable_segments"), errors="coerce").fillna(0).astype("int64")
        df_result["resident_segments"] = pd.to_numeric(df_result.get("resident_segments"), errors="coerce").fillna(0).astype("int64")
        df_result["temperature"] = pd.to_numeric(df_result.get("temperature"), errors="coerce").fillna(0.0).astype("float64")
        df_result["table_row_count"] = pd.to_numeric(df_result.get("table_row_count"), errors="coerce").fillna(0).astype("int64")
        
        df_result["hier_size"] = 0

        df_result["total_size"] = (
            df_result["data_size"] +
            df_result["dictionary_size"] +
            df_result["hier_size"]
        )

        # Calculate percentages
        total_db_size = df_result["total_size"].sum()
        if total_db_size > 0:
            df_result["pct_database"] = (df_result["total_size"] / total_db_size * 100).round(2)
        else:
            df_result["pct_database"] = 0.0

        # Table-level totals for % Table
        df_table_sizes = df_result.groupby("DIMENSION_NAME", as_index=False).agg({
            "total_size": "sum"
        }).rename(columns={"total_size": "table_total_size"})

        df_result = df_result.merge(df_table_sizes, on="DIMENSION_NAME", how="left")
        
        # Calculate pct_table using safe_float to avoid NA ambiguity in lambda
        df_result["pct_table"] = df_result.apply(
            lambda row: round(safe_float(row["total_size"]) / safe_float(row["table_total_size"], 1) * 100, 2)
            if safe_float(row["table_total_size"]) > 0 else 0.0,
            axis=1
        )

        # Clean table names (remove H$ prefix and partition suffixes)
        df_result["table_name"] = df_result["DIMENSION_NAME"].str.replace(r"^H\$", "", regex=True)
        df_result["table_name"] = df_result["table_name"].str.replace(r"\s*\(\d+\).*$", "", regex=True)
        df_result["column_name"] = df_result["column_name"].fillna(df_result["COLUMN_ID"].astype(str))

        # Build results using safe conversion functions
        for _, row in df_result.iterrows():
            table_name = row.get("table_name", "") or ""
            column_name = row.get("column_name", "") or ""
            column_stats_id = generate_column_stats_id(workspace_name, dataset_id, table_name, column_name, report_date)

            results.append({
                "ColumnStatsId": column_stats_id,
                "WorkspaceName": workspace_name,
                "DatasetName": dataset_name,
                "DatasetId": dataset_id,
                "TableName": table_name,
                "ColumnName": column_name,
                "DataType": str(row.get("data_type", "") or ""),
                "EncodingType": str(row.get("encoding_type", "") or ""),
                "RowCount": safe_int(row.get("table_row_count")),
                "Cardinality": safe_int(row.get("records_count")),
                "TotalSize": safe_int(row.get("total_size")),
                "DataSize": safe_int(row.get("data_size")),
                "DictionarySize": safe_int(row.get("dictionary_size")),
                "HierarchySize": safe_int(row.get("hier_size")),
                "PctTable": safe_float(row.get("pct_table")),
                "PctDatabase": safe_float(row.get("pct_database")),
                "Segments": safe_int(row.get("segment_count")),
                "PageableSegments": safe_int(row.get("pageable_segments")),
                "ResidentSegments": safe_int(row.get("resident_segments")),
                "Temperature": safe_float(row.get("temperature")),
                "LastAccessed": row.get("last_accessed"),
                "ReportDate": report_date
            })

        log(f"      ✓ {len(results)} columns across {df_result['table_name'].nunique()} tables")

    except Exception as e:
        error_msg = str(e)
        if "does not have permission" in error_msg or "Discover method" in error_msg:
            log(f"      ⚠ Insufficient permissions to query DMVs")
        elif "session" in error_msg.lower() and ("timeout" in error_msg.lower() or "expired" in error_msg.lower()):
            log(f"      ⚠ Session timeout or connection lost")
        else:
            log(f"      ⚠ Error: {error_msg[:100]}")

    return results

# ==============================================================
# GET WORKSPACES
# ==============================================================

workspaces_df = fabric.list_workspaces()

if not SCAN_ALL_WORKSPACES:
    workspaces_df = workspaces_df[workspaces_df["Name"].isin(WORKSPACE_NAMES)]
    if workspaces_df.empty:
        raise ValueError(f"No workspaces found matching: {WORKSPACE_NAMES}")
    log(f"Filtering to workspaces: {WORKSPACE_NAMES}")

log(f"Workspace count: {len(workspaces_df)}")
log("")

# ==============================================================
# EXTRACT COLUMN STATS FROM ALL DATASETS
# ==============================================================

for ws_row in workspaces_df.itertuples(index=False):
    ws_name = ws_row.Name
    log(f"\nProcessing workspace: {ws_name} | Elapsed: {elapsed_min():.2f} min")

    try:
        datasets_df = fabric.list_datasets(workspace=ws_name)
        if datasets_df is None or datasets_df.empty:
            log("  No datasets found.")
            continue

        log(f"  Datasets found: {len(datasets_df)}")

        for idx, row in datasets_df.iterrows():
            # Handle different possible column names
            model_name = row.get('Dataset Name') or row.get('Name') or row.get('Display Name', '')
            model_id = row.get('Dataset ID') or row.get('Id') or row.get('ID', '')

            log(f"    [{idx+1}/{len(datasets_df)}] Extracting column stats: {model_name}")

            column_stats = extract_column_stats(ws_name, model_name, str(model_id), REPORT_DATE)
            all_column_stats.extend(column_stats)

    except Exception as e:
        log(f"  ERROR processing workspace: {e}")

log(f"\n✓ Total column stats collected: {len(all_column_stats) - 1}")  # -1 for template row

# ==============================================================
# WRITE TABLE
# ==============================================================

def write_table(data, name):
    """
    Write data to a Delta table. Schema is inferred from the first row (template).
    Creates empty table with schema if only template row exists.
    """
    full_name = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"

    # Check if we only have the template row
    if len(data) == 1:
        log(f"⚠ No data for {name}, creating empty table with schema")
        df = spark.createDataFrame(pd.DataFrame(data))
        empty_df = df.filter("1=0")
        empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)
        log(f"✓ Created empty table: {full_name}\n")
        return

    # Skip the template row (first row) and create DataFrame with actual data
    pandas_df = pd.DataFrame(data)
    actual_df = spark.createDataFrame(pandas_df.iloc[1:])
    count = actual_df.count()

    log(f"Writing {count} rows → {full_name}")

    actual_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full_name)

    log(f"✓ Wrote table: {full_name}\n")

write_table(all_column_stats, "ModelColumnStats")

# ==============================================================
# END
# ==============================================================

heartbeat_running = False

log("\n" + "="*80)
log("MODEL COLUMN STATS EXTRACTION COMPLETE")
log(f"Finished at: {datetime.now()}")
log(f"Total runtime: {elapsed_min():.2f} minutes")
log("="*80)


# In[6]:


# ================================
# SQL ENDPOINT METADATA REFRESH
# ================================
# After writing tables to the lakehouse, refresh the SQL endpoint metadata
# so that the tables are immediately available for querying via SQL endpoint.
# 
# This uses the Fabric REST API to:
# 1. Get the workspace ID from the notebook context (attached lakehouse)
# 2. List SQL endpoints in the workspace
# 3. Find the SQL endpoint matching the lakehouse name
# 4. Refresh the SQL endpoint metadata
# ================================

# [VERIFY] post-write table check: every output table must hold exactly the rows this run handed to its writer.
# The start-up step creates all tables empty, so existence alone cannot tell a lost overwrite from a good write; the row count can.
# A missing or mismatched table is rewritten from the in-memory data and re-checked; a second failure raises.
def _iiq_create_empty(name):
    full = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"
    empty_df = spark.createDataFrame(pd.DataFrame([ALL_TABLE_SCHEMAS[name]])).filter("1=0")
    empty_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(full)


def _iiq_verify_tables(stage):
    from concurrent.futures import ThreadPoolExecutor as _IIQ_TPE

    # One cheap catalog listing answers "does it exist" for tables expected to be empty; tables expected to hold rows are counted.
    try:
        listed = {r["tableName"].lower() for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{LAKEHOUSE_SCHEMA}").collect()}
    except Exception:
        listed = None

    def _check(name):
        full = f"{CATALOG}.{LAKEHOUSE_SCHEMA}.{name}"
        entry = _iiq_registry.get(name)
        want = entry[2] if entry else 0
        if want == 0 and listed is not None and name.lower() in listed:
            return name, None
        try:
            rows = spark.sql(f"SELECT COUNT(*) FROM {full}").first()[0]
        except Exception as ex:
            return name, f"missing or unreadable ({type(ex).__name__})"
        if rows != want:
            return name, f"{rows} rows, expected {want}"
        return name, None

    names = sorted(set(ALL_TABLE_SCHEMAS) | set(_iiq_registry))
    with _IIQ_TPE(max_workers=MAX_PARALLEL_WORKERS) as ex:
        problems = [p for p in ex.map(_check, names) if p[1]]
    log(f"[VERIFY] {stage}: {len(names) - len(problems)} of {len(names)} tables hold this run's data")
    if not problems:
        return []
    rewritten = []
    for name, why in problems:
        log(f"  WARNING: table {name}: {why}; rewriting from this run's data")
        entry = _iiq_registry.get(name)
        if entry is None or (entry[0] == "c1" and not entry[1]):
            _iiq_create_empty(name)
        elif entry[0] == "c1":
            _iiq_write_table_c1(entry[1], name)
        else:
            write_table(entry[1], name)
        rewritten.append(name)
    still = [p for p in (_check(n) for n in rewritten) if p[1]]
    if still:
        raise RuntimeError(f"[VERIFY] tables still wrong after rewrite: {still}")
    log(f"[VERIFY] {stage}: rewrote and re-verified {len(rewritten)} table(s): {rewritten}")
    return rewritten

_iiq_verify_tables("before SQL endpoint refresh")
for _iiq_pass in range(2):
    log("\n" + "="*80)
    log("SQL ENDPOINT METADATA REFRESH")
    log(f"Started: {datetime.now()}")
    log("="*80)

    try:
        log("\nGetting workspace context...")
    
        workspace_id = None
        lakehouse_name = None
    
        # Try to get workspace ID from spark configuration
        try:
            workspace_id = spark.conf.get("trident.workspace.id")
            log(f"  Workspace ID: {workspace_id}")
        except Exception as e:
            log(f"  Could not get workspace ID from spark config: {e}")
    
        # Get the lakehouse name
        try:
            lakehouse_name = spark.conf.get("trident.lakehouse.name")
            log(f"  Lakehouse name: {lakehouse_name}")
        except Exception as e:
            log(f"  Could not get lakehouse name from spark config: {e}")
    
        # If we don't have workspace ID or lakehouse name, we can't proceed
        if not workspace_id:
            log("\n  ERROR: Unable to get workspace ID from notebook context")
            log("  This feature requires running in a Fabric notebook environment.")
            log("\nERROR during SQL endpoint refresh: Unable to get workspace ID")
            log("This is not critical - tables are still written to lakehouse.")
            log("You may need to manually refresh the SQL endpoint if needed.")
        elif not lakehouse_name:
            log("\n  ERROR: Unable to get lakehouse name from notebook context")
            log("\nERROR during SQL endpoint refresh: Unable to get lakehouse name")
            log("This is not critical - tables are still written to lakehouse.")
            log("You may need to manually refresh the SQL endpoint if needed.")
        else:
            # Use FabricRestClient to refresh SQL endpoint
            log(f"\nRefreshing SQL endpoint metadata for lakehouse: {lakehouse_name}")
        
            client = FabricRestClient()
        
            # List SQL endpoints in the workspace
            sql_endpoints_url = f"v1/workspaces/{workspace_id}/sqlEndpoints"
            response = client.get(sql_endpoints_url)
        
            if response.status_code == 200:
                sql_endpoints = response.json().get('value', [])
                log(f"  Found {len(sql_endpoints)} SQL endpoint(s) in workspace")
            
                # Refresh all SQL endpoints in the workspace
                if sql_endpoints:
                    log(f"  Refreshing {len(sql_endpoints)} SQL endpoint(s)...")
                
                    for endpoint in sql_endpoints:
                        endpoint_name = endpoint.get('displayName', '')
                        endpoint_id = endpoint.get('id', '')
                    
                        # Refresh the SQL endpoint metadata
                        # The API expects a JSON body but all parameters are optional, so we pass an empty object
                        refresh_url = f"v1/workspaces/{workspace_id}/sqlEndpoints/{endpoint_id}/refreshMetadata"
                        refresh_response = client.post(refresh_url, json={})
                    
                        if refresh_response.status_code in [200, 202]:
                            log(f"  ✓ Refreshed SQL endpoint: {endpoint_name}")
                        else:
                            log(f"  Warning: SQL endpoint '{endpoint_name}' refresh returned status {refresh_response.status_code}")
                            log(f"  Response: {refresh_response.text}")
                else:
                    log(f"  Warning: No SQL endpoints found in workspace")
            else:
                log(f"  Warning: Could not list SQL endpoints (status {response.status_code})")
                log(f"  Response: {response.text}")
        
            log("\n✓ SQL endpoint metadata refresh completed")

    except Exception as e:
        log(f"\nERROR during SQL endpoint refresh: {e}")
        log("This is not critical - tables are still written to lakehouse.")
        log("You may need to manually refresh the SQL endpoint if needed.")
    if not _iiq_verify_tables("after SQL endpoint refresh"):
        break

log("\n" + "="*80)
log("ALL PROCESSES COMPLETE")
log(f"Finished at: {datetime.now()}")
log("="*80)
