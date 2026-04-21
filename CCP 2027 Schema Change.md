# CCP Credit & Concentration Pipeline — Technical Impact Assessment

## Executive Summary

**Recommendation: Targeted refactoring with parallel pipeline extension** (Option 3 below). The existing pipeline architecture is fundamentally sound — its config-driven ingestion model, schema-versioning apparatus, and separation of raw/structured/consume zones provide a viable extension surface. However, the new ccpst_schema.xsd introduces structural changes of sufficient depth (namespace removal, entity consolidation, new entities, column-level rework) that a pure incremental patch would accumulate unsustainable technical debt. A **parallel pipeline lane** for the new schema, sharing common infrastructure but owning its own mappings layer, entity handlers, and Hive target tables, is the optimal path.

---

## 1. Schema Structural Comparison — Detailed Delta

### 1.1 Root Element & Namespace Changes

| Dimension | `ccp_cred` (old) | `ccpst_schema` (new) | Impact |
|-----------|-------------------|----------------------|--------|
| Root element | `CCPUKStressTest` | `Root` | **Breaking** — all XPath selectors in xml.py change |
| Namespace | `urn:boe:ccp:xsd` (qualified) | None (unqualified) | **High** — existing XSLT namespace-stripping logic becomes redundant; `remove_namespace_from_xml_string()` no longer needed |
| Schema version | via `<MsgDefIdr>` in AppHdr | TBD (no AppHdr in new schema) | **High** — pre-ingest version routing must be reworked |
| Element naming | PascalCase (`AccountID`, `ISOCurrency`) | snake_case (`account_id`, `iso_currency`) | **High** — all `.txt` mapping files invalidated |

### 1.2 Retained Entities — Column-Level Delta

#### ReportingHeader
| Old | New | Change |
|-----|-----|--------|
| `CCPLEI` | `ccp_lei` | Renamed (snake_case) |
| `CCPName` | `ccp_name` | Renamed |
| `ReportingPeriodStart` | — | **Removed** |
| `ReportingPeriodEnd` | — | **Removed** |

Impact: The `reportingfromdate`/`reportingtodate` watermark columns currently sourced from ReportingHeader's `<RefPrd>` will need a new source or default strategy.

#### CCPMemberEntities
| Old | New | Change |
|-----|-----|--------|
| `EntityFullName` | `entity_full_name` | Renamed |
| `EntityLEI` | `entity_lei` | Renamed; **now optional** (`minOccurs="0"`) |
| — | `entity_code` | **New** (mandatory) — replaces LEI as primary key |
| `UltimateParentFullName` | `ultimate_parent_full_name` | Renamed |
| `UltimateParentLEI` | `ultimate_parent_lei` | Renamed; **now optional** |
| `ClearingMemberFlag` | — | **Removed** |
| `InvestmentAgentFlag` | — | **Removed** |
| `InvestmentCounterpartyFlag` | — | **Removed** |
| `PaymentBankFlag` | — | **Removed** |
| `CustodianFlag` | — | **Removed** |
| `CommittedSecuredLiquidityProviderFlag` | — | **Removed** |
| `UncommittedSecuredLiquidityProviderFlag` | — | **Removed** |
| `CommittedUnsecuredLiquidityProviderFlag` | — | **Removed** |
| `UncommittedUnsecuredLiquidityProviderFlag` | — | **Removed** |
| `CommittedFXProviderFlag` | — | **Removed** |
| `UncommittedFXProviderFlag` | — | **Removed** |
| — | `reference_date` | **New** (mandatory) |

**Critical impact**: The unique key changes from `EntityLEI` to `(entity_code, reference_date)`. All downstream joins currently using `EntityLEI`/`ClearingMemberLEI` must switch to `entity_code` / `clearing_member_code`. The 11 boolean flag columns are removed — any downstream reports consuming these will break.

#### MemberAccounts (was ClearingMembersAccounts)
| Old | New | Change |
|-----|-----|--------|
| `DefaultFund` (Code type) | `default_waterfall_code` (string) | **Semantic rename** — fund→waterfall |
| `ClearingService` (Code type) | `clearing_service` (string) | Renamed |
| `ClearingMemberLEI` (LEI) | `clearing_member_code` (string) | **Type change** — LEI→code; breaks party join logic |
| `AccountType` (enum) | `account_description` (string) | **Semantic change** — enum→freetext |
| `OtherAccountType` | `other_account_type` | Retained |
| `AccountID` | `account_id` | Renamed |
| `InitialMarginISOCurrency` | — | **Removed** |
| `ScenarioID` | — | **Moved** to `AccountPnL` |
| `ProfitandLossScenarioAmount` | — | **Moved** to `AccountPnL` |
| `ProfitandLossDate` | — | **Removed** (replaced by `reference_date`) |
| — | `account_group_code` | **New** |
| — | `client_lei` | **New** |
| — | `use_surplus_same_cm_same_df` | **New** (enum) |
| — | `sequence_for_coverage_of_losses` | **New** |
| — | `surplus_can_be_used_in_other_dfs_for_the_same_cm` | **New** (boolean) |
| — | `porting` | **New** (boolean) |
| — | `reference_date` | **New** |

**Critical impact**: P&L data is now a separate entity (`AccountPnL`). The old schema embedded scenario P&L in the account entity itself — the new schema properly normalises this. This is a structural decomposition requiring a new table and join.

#### CollateralReceived
| Old | New | Change |
|-----|-----|--------|
| `AccountID` | `account_id` | Renamed |
| `CollateralType` (enum: CASH, CVM, GBND, GOLD, NLV, SBND, GGPI, OTHR) | `collateral_type` (enum: Cash, Government Bond, Covered Bond, … 21 values) | **Breaking enum change** — codes→descriptive strings; dramatically expanded set |
| `CollateralISIN` | `collateral_isin` | Renamed |
| `CollateralCustodianLEI` | `collateral_custodian_lei` | Renamed |
| `CollateralISOCurrency` | `collateral_iso_currency` | Renamed |
| `CollateralMarketValue` | — | **Removed** |
| `CollateralCoverValue` | — | **Removed** |
| — | `aggregation_iso_currency` | **New** |
| — | `collateral_iso_country_code` | **New** |
| — | `collateral_maturity_date` | **New** |
| — | `issuer_lei` | **New** |
| — | `risk_factor_id` | **New** |
| — | `modified_duration` | **New** |
| — | `default_waterfall_code` | **New** |
| — | `clearing_member_code` | **New** |
| — | `default_waterfall_layer` | **New** |
| — | `collateral_pool_code` | **New** |
| — | `collateral_stressed_scenario_value` | **New** (replaces `CollateralCoverValue`) |
| — | `reference_date` | **New** |
| `CollateralCountryISOCode` | `collateral_iso_country_code` | Renamed |
| `ScenarioID` | `scenario_id` | Renamed |

**High impact**: The collateral type enumeration changes from 8 code values to 21 descriptive strings — any existing validation, grouping, or reporting logic on collateral type is invalidated.

#### MarginRequirements
| Old | New | Change |
|-----|-----|--------|
| `AccountID` | `account_id` | Renamed |
| `MarginType` (IM, AM, CVM, NLV, OTHR) | `margin_type` (IM, Concentration, Liquidity, WWR, Credit, Other, CVM, NLV) | **Expanded enum** |
| `AdditionalMarginOrOtherType` | — | **Removed** (subsumed into expanded `margin_type`) |
| `RequirementISOCurrency` | `requirement_iso_currency` | Renamed |
| `RequirementAmount` | `requirement_amount` | Renamed |
| `CrossDefaultFundOffset` | — | **Removed** |
| — | `default_waterfall_code` | **New** |
| — | `clearing_member_code` | **New** |
| — | `margin_type_detail` | **New** |
| — | `reference_date` | **New** |

#### DefaultFundContributions (was DefaultFundContribution)
| Old | New | Change |
|-----|-----|--------|
| `ClearingMemberLEI` | `clearing_member_code` | **Breaking** — LEI→code |
| `DefaultFund` | `default_waterfall_code` | Semantic rename |
| `DefaultFundContributionValue` | `default_fund_contribution` | Renamed |
| — | `scenario_id` | **New** |
| — | `reference_date` | **New** |

#### PowersOfAssessment (was PowerOfAssessment)
| Old | New | Change |
|-----|-----|--------|
| `ClearingMemberLEI` | `clearing_member_code` | **Breaking** — LEI→code |
| `DefaultFund` | `default_waterfall_code` | Semantic rename |
| `ClearingService` | — | **Removed** |
| `PercentageOfDFCallablePerOneMemberDefault` | — | **Removed** |
| `PoAPerMemberCappedAtMemberLossOverResources` | `capped_at_stress_loss_over_member_resources` | Semantic rename |
| `MaximumNumberOfPoACallsInSTPeriod` | — | **Removed** |
| — | `poa_for_nth_default_non_cumulative` | **New** |
| — | `iso_currency` | **New** |
| — | `poa_amount_callable` | **New** |
| — | `reference_date` | **New** |

### 1.3 New Entities (No Old Equivalent)

| Entity | Role | Column Count | Impact |
|--------|------|-------------|--------|
| `PrefundedResources` | Default waterfall resource layers | 8 | **New table + handler** required; replaces `SkinInTheGame` |
| `AccountPnL` | Scenario P&L per account | 12 | **New table + handler**; decomposed from `ClearingMembersAccounts` |
| `AddOns` | Concentration add-on margins per member | 6 | **New table + handler** |
| `ExcludedPositions` | Excluded product types | 5 | **New table + handler** |
| `VegaSensitivities` | Vega risk by product class | 6 | **New table + handler** |
| `AccountPositionsEnergySpot` | Spot energy positions | 14 | **New table + handler**; no old equivalent |
| `AccountPositionsBondDerivatives` | Bond derivative positions | 20 | **New table + handler**; no old equivalent |
| `AccountPositionsOtherCommodities` | Other commodity positions | 21 | **New table + handler**; no old equivalent |

### 1.4 Deprecated Entity

| Entity | Status |
|--------|--------|
| `SkinInTheGame` | **Removed** — replaced by `PrefundedResources` |

### 1.5 Entity Consolidation

**Old → New consolidation:**

| Old Entities | New Unified Entity |
|---|---|
| `AccountPositionEnergyCoal`, `AccountPositionEnergyOil`, `AccountPositionEnergyOther` | `AccountPositionsEnergy` |
| `LiquidationCostsEnergyCoal`, `LiquidationCostsEnergyOil`, `LiquidationCostsEnergyOther` | `LiquidationCostsEnergy` |
| `AccountPositionEmissions` | `AccountPositionsEnvironmental` (semantic rename + extended) |
| `LiquidationCostsEmissions` | `LiquidationCostsEnvironmental` |
| `AccountPositionFixedIncome` | `AccountPositionsInterestRateInflation` (semantic pivot) |
| `LiquidationCostsFixedIncome` | `LiquidationCostsInterestRateInflation` |

### 1.6 Account Position Column Expansion (All Variants)

Every `AccountPositions*` entity in the new schema gains these columns not present in the old schema:

| New Column | Type | Mandatory | Notes |
|-----------|------|-----------|-------|
| `default_waterfall_code` | string | Yes | New partition/dimensioning column |
| `clearing_member_code` | string | Yes | Replaces LEI-based resolution via AccountID→Account→LEI chain |
| `product_class` | enum | Varies | New taxonomy level between category and sub_product |
| `risk_factor_code` | string | Yes | Risk factor identifier |
| `sensitivity_type` | fixed string | Yes | Usually "Position Value", "CS01", "IE01", or "PV01" |
| `sensitivity_value` | double | Yes | Replaces old `Value` (monetary) |
| `position_gamma` | double | No | New greek |
| `position_vega` | double | No | New greek |
| `position_rho` | double | No | New greek |
| `daily_average` | double | Yes | Retained but type changed: `monetarynonneg` → `NonNegativeDouble` |
| `average_open_interest` | double | No | **New** |
| `market_depth_estimate_1` | double | No | **New** |
| `market_depth_estimate_2` | double | No | **New** |
| `mpor_days` | integer | Yes | Type changed: `monetarynonneg` → `xs:integer` |
| `reference_date` | date | Yes | **New** — temporal key |

The old `ValueType` multi-value enum (Position Value / DV01 / PV01 / Gamma) is replaced by separate typed columns (`sensitivity_value`, `position_gamma`, `position_vega`, `position_rho`), eliminating the need for pivoting.

### 1.7 Liquidation Costs Column Structure Change

| Dimension | Old | New |
|-----------|-----|-----|
| Cost levels | 5 discrete columns: `LiquidationCost0_25DA`, `0_50DA`, `1_00DA`, `2_00DA`, `5_00DA` | 2 columns: `liquidation_costs_percent_daily_average` + `liquidation_costs_value` |
| Granularity | One row per (position key + ValueType) with 5 cost levels | One row per position key with single cost metric |

**Critical impact**: This is a structural denormalisation/simplification. Any downstream reporting that consumes the 5 liquidation cost levels will need to be redesigned.

---

## 2. Pipeline Impact Analysis

### 2.1 Data Ingestion Layer

| Component | Impact Level | Details |
|-----------|-------------|---------|
| **Pre-ingest XSD validation** | **MEDIUM** | New XSD file must be deployed to xsd. New `<MsgDefIdr>` mapping (or entirely new routing mechanism if AppHdr is absent from new schema). |
| **Filename pattern matching** | **LOW** | The watermark regex `(CMECE|ICEU|LCHL|LMEC)_...` may need a new pattern entry in `ccp_report_config.json` if new files have a different naming convention. |
| **Namespace stripping** | **LOW** | New schema has no namespace — the XSLT stripping step in `remove_namespace_from_xml_string()` becomes a no-op. Can be bypassed via config flag. |
| **XML objectification** | **MEDIUM** | Root element changes from `CCPUKStressTest` to `Root`. All `get_xml_tag()` paths starting from root must be updated. |
| **Mapping files** | **HIGH** | All `.txt` mapping files (`*Schema.txt`) are invalidated — PascalCase→snake_case, new columns, removed columns. New mapping files required for every entity. |
| **Watermark extraction** | **HIGH** | `ReportingPeriodStart`/`End` removed from header. `<Wtrfll>`, `<RefPrd>`, `<AppHdr>` tag paths will differ or be absent. `get_parent_sub_element_value()` for waterfall/service names must be reworked for flat `default_waterfall_code` field. |

### 2.2 Intermediate Staging Models (Hive Tables)

| Component | Impact Level | Details |
|-----------|-------------|---------|
| **Existing account position tables** (`tstg_account_position`) | **HIGH** | Column set completely changed — new columns, removed columns, type changes. Cannot share the same Hive table without a union/migration layer. |
| **Energy consolidation** | **HIGH** | Old: 3 tables (`tstg_account_position_energy_coal/oil/other`). New: 1 table (`tstg_account_positions_energy`). DDL merge or new table required. |
| **New entity tables** | **HIGH** | 8 new Hive tables needed: `PrefundedResources`, `AccountPnL`, `AddOns`, `ExcludedPositions`, `VegaSensitivities`, `AccountPositionsEnergySpot`, `AccountPositionsBondDerivatives`, `AccountPositionsOtherCommodities`. |
| **Deprecated tables** | **LOW** | `SkinInTheGame` table can remain for backward compatibility with old submissions. |

### 2.3 Transformation Logic

| Component | Impact Level | Details |
|-----------|-------------|---------|
| **ValueType pivoting** | **HIGH** | Old schema uses ValueType enum with a single `Value` column — rows must be pivoted to get Position Value, DV01, PV01, Gamma in separate columns. New schema provides these directly as `sensitivity_value`, `position_gamma`, `position_vega`, `position_rho`. Any existing pivot logic is eliminated. |
| **Energy entity merging** | **HIGH** | Old: separate handlers for Coal/Oil/Other. New: single Energy entity with `product_category` discriminator. Either consolidate handlers or write a single new handler with category routing. |
| **Liquidation cost levels** | **HIGH** | The 5 discrete cost columns collapse to 2 summary columns. Any consume zone aggregation using the 5-level structure must be redesigned. |
| **Account P&L decomposition** | **HIGH** | Old: P&L embedded in `ClearingMembersAccounts`. New: separate `AccountPnL` entity with 12 columns including stressed margin metrics. A new handler, table, and downstream join is required. |

### 2.4 Join & Enrichment Paths

| Join Path | Impact Level | Details |
|-----------|-------------|---------|
| **Account → Member Entity** | **CRITICAL** | Old: `AccountID` → `ClearingMembersAccounts.ClearingMemberLEI` → `CCPMemberEntities.EntityLEI`. New: `account_id` → `MemberAccounts.clearing_member_code` → `CCPMemberEntities.entity_code`. Key type changes from LEI (20-char ISO 17442) to free-form code. All existing `party_primary_join_specs` using LEI fields in `ccp_report_config.json` must be reworked. |
| **Member → Party (EDM)** | **CRITICAL** | The `join_ccp_with_party()` function joins on `lei`. If the new schema provides `entity_lei` as optional and `entity_code` as primary, the party join pivot must use `entity_code` → look up LEI from `CCPMemberEntities` → then join to Party. This adds a pre-join resolution step. |
| **FX Conversion** | **MEDIUM** | Core mechanism unchanged — monetary values still have associated currency columns. Column names change (e.g., `ISOCurrency` → `iso_currency`, `RequirementISOCurrency` → `requirement_iso_currency`). The `fx_conversion_specs` in config need updating per table. New `aggregation_iso_currency` column in CollateralReceived may require dual-currency conversion logic. |
| **DefaultFund → DefaultWaterfall** | **MEDIUM** | Semantic rename from `DefaultFund` code to `default_waterfall_code`. All join predicates and grouping logic referencing DefaultFund must be updated. |

---

## 3. Implementation Strategy Options

### Option A: Incremental Refactor (Patch Existing Pipeline)

**Approach**: Add new schema version (e.g., `v_ccpst`) to the existing versioning system. Create new mapping files, extend config entries, share existing Hive tables via schema evolution.

| Pro | Con |
|-----|-----|
| Minimal infrastructure change | Column name changes make Hive table sharing impractical |
| Reuses existing DAG/scheduling | Energy entity consolidation creates branching logic in shared handlers |
| Familiar codebase to team | AccountPnL decomposition requires new table regardless |
| | Collateral type enum change breaks backward compatibility |
| | Technical debt from maintaining dual column-naming conventions |

**Risk**: HIGH — the column renaming (PascalCase→snake_case), enum changes, and entity decomposition mean the shared tables would need UNION ALL views or ALTER TABLE statements that are fragile and hard to maintain.

### Option B: Full Pipeline Rebuild

**Approach**: Greenfield implementation of a new pipeline for the ccpst schema, with its own DAGs, processing logic, Hive schema, and consume zone.

| Pro | Con |
|-----|-----|
| Clean design, no legacy debt | Duplicates significant infrastructure |
| Optimal for new schema's structure | Parallel operational burden (two pipelines) |
| Can adopt ETLFW-native approach throughout | Loss of investment in existing handlers |
| | Longer delivery timeline |

**Risk**: MEDIUM — over-engineering risk; significant common infrastructure (pre-ingest validation, HDFS ingestion, watermarking, replication, mat view refresh) would be needlessly duplicated.

### Option C: Parallel Pipeline Lane (Recommended)

**Approach**: Extend the existing pipeline with a **new report type identity** (e.g., report ID range 200+) for the ccpst schema, reusing shared infrastructure but with dedicated:
- Schema mappings (new JSON-format, following the v2024/v2025 pattern)
- Entity handlers (one per ccpst entity)
- Hive target tables (new `tstg_ccpst_*` tables with snake_case columns)
- Consume zone materialized views and enrichment specs

Shared components:
- Pre-ingest XSD validation framework (add new XSD + routing rule)
- HDFS ingestion and file management
- Core ETL loading utilities (`etl/core.py`), watermarking, duplicate detection
- Replication queueing
- Mat view refresh scheduler
- Party join and FX conversion frameworks (with new join specs)

| Pro | Con |
|-----|-----|
| Clean separation for new schema | New Hive tables increase catalog size |
| Shared infrastructure minimises duplication | Configuration complexity in `ccp_report_config.json` |
| Old and new schemas can coexist during transition | Initial setup effort for new mappings/handlers |
| Follows established v2024/v2025 extension pattern | |
| ETLFW-native approach for new entities | |
| No risk to Liquidity pipeline | |

**Risk**: LOW — this is the pattern already proven by the v2024 Report 57 and Report 112 onboarding.

---

## 4. Recommended Implementation Plan

### Phase 1: Schema Integration (Weeks 1-2)
1. Deploy ccpst_schema.xsd to xsd
2. Create schema routing rule in pre-ingest for new XML identifier
3. Create new report config entry in `ccp_report_config.json` (one per ccpst entity group)
4. Build JSON-format column mappings for all entities under `app/resources/schema_mappings/v_ccpst/`

### Phase 2: Core Credit Entities (Weeks 2-4)
5. Create Hive DDL for new tables: `tstg_ccpst_reporting_header`, `tstg_ccpst_member_entities`, `tstg_ccpst_member_accounts`, `tstg_ccpst_account_pnl`, `tstg_ccpst_prefunded_resources`, `tstg_ccpst_default_fund_contributions`, `tstg_ccpst_collateral_received`, `tstg_ccpst_margin_requirements`, `tstg_ccpst_powers_of_assessment`
6. Implement entity handlers using ETLFW's `read_xml_as_dataframe()` approach (following Report 112/57 pattern)
7. Implement `clearing_member_code` → `entity_code` join resolution
8. Update party join specs for `entity_code` → LEI → Party lookup chain

### Phase 3: Concentration Entities (Weeks 4-7)
9. Create Hive DDL for all 14 `tstg_ccpst_account_positions_*` tables
10. Implement AccountPositions handlers — note: unified Energy handler replaces 3 old handlers
11. Create Hive DDL for all 14 `tstg_ccpst_liquidation_costs_*` tables (new structure with 2 cost columns vs. old 5)
12. Implement new entity handlers: `AddOns`, `ExcludedPositions`, `VegaSensitivities`

### Phase 4: Consume Zone (Weeks 7-9)
13. Create consume zone materialized views for ccpst entities
14. Configure FX conversion specs for new column names
15. Configure party join specs accounting for `clearing_member_code` → LEI resolution
16. Implement AccountPnL aggregation logic

### Phase 5: Validation & Cutover (Weeks 9-11)
17. Unit tests for all new handlers (following existing test pattern)
18. Integration tests with sample ccpst XML data
19. Parallel run with old schema data to validate enrichment consistency
20. Cutover plan: route new submissions to ccpst pipeline; old submissions continue on existing pipeline

---

## 5. Key Risk Register

| Risk | Severity | Mitigation |
|------|----------|------------|
| `entity_code` replaces `EntityLEI` as primary key — party join requires 2-hop resolution | HIGH | Build a reusable `entity_code_to_lei()` lookup function; cache CCPMemberEntities as broadcast variable |
| Collateral type enum change (codes→strings) breaks existing reports | HIGH | New Hive table with string enum column; create mapping layer if backward-compatible views needed |
| AccountPnL decomposition changes ClearingMembersAccounts join semantics | HIGH | Treat as new entity with own table; join back to MemberAccounts in consume zone |
| Energy consolidation (3→1) requires unified handler with category routing | MEDIUM | Single handler with `product_category` column; simpler than maintaining 3 handlers |
| Liquidation cost structure change (5 columns→2) breaks downstream aggregation | HIGH | New table schema; if old report format needed, create compatibility view |
| `reference_date` added to all entities and uniqueness constraints | MEDIUM | Add to all Hive partition keys; ensure date filtering in all queries |
| No `<AppHdr>` in new schema — version routing and watermark extraction impacted | HIGH | Implement alternative routing (filename pattern or root element detection); watermark fields may need default/fallback values |

---

## 6. Conclusion

The ccpst_schema.xsd represents a **generational schema change** rather than an incremental revision. The combination of:
- Namespace removal
- Universal PascalCase→snake_case rename
- Entity decomposition (P&L split from accounts)
- Entity consolidation (3 Energy→1)
- Primary key paradigm shift (LEI→entity_code)
- Enum expansion (CollateralType 8→21)
- Liquidation cost structural simplification (5 columns→2)
- 8 net-new entities

means that a targeted refactor alone would create an unmaintainable hybrid. The recommended **parallel pipeline lane** approach (Option C) is the lowest-risk, highest-maintainability path. It leverages the existing proven pattern for schema versioning (as demonstrated by v2024 Report 57 and Report 112), keeps the Liquidity pipeline completely isolated, and positions the system for any future regulatory schema revisions. 

Completed: *Produce impact assessment* (7/7)

The assessment is complete above. The key finding is that this is a **generational schema change** requiring a **parallel pipeline lane** rather than either a pure patch or a full rebuild. The existing infrastructure (DAGs, HDFS ingestion, ETL core, replication framework, party/FX enrichment) is reusable, but the entity handlers, mappings, Hive tables, and join resolution must be purpose-built for the new schema. Estimated effort is **9-11 weeks** across 5 phases.