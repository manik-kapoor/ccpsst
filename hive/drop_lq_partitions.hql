-- Structured Zone
use ${hivevar:sz_db};

delete from ti_lq_reportingheader_1 where ccp_lei='${hivevar:ccp_lei}' and reference='${hivevar:reference}' and version=${hivevar:version};
analyze table ti_lq_reportingheader_1 compute statistics;

alter table ti_lq_cashpaymentsreceipts_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_cashpaymentsreceipts_1;
analyze table ti_lq_cashpaymentsreceipts_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_ccpmemberentities_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_ccpmemberentities_1;
analyze table ti_lq_ccpmemberentities_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_clearingmembersaccounts_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_clearingmembersaccounts_1;
analyze table ti_lq_clearingmembersaccounts_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_collateralreceived_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_collateralreceived_1;
analyze table ti_lq_collateralreceived_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_defaultfundcontribution_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_defaultfundcontribution_1;
analyze table ti_lq_defaultfundcontribution_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_liquidityfacilities_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_liquidityfacilities_1;
analyze table ti_lq_liquidityfacilities_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_operationalrequirements_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_operationalrequirements_1;
analyze table ti_lq_operationalrequirements_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_otherinvestments_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_otherinvestments_1;
analyze table ti_lq_otherinvestments_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_physicalsettlements_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_physicalsettlements_1;
analyze table ti_lq_physicalsettlements_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_reverserepoinvestments_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_reverserepoinvestments_1;
analyze table ti_lq_reverserepoinvestments_1 partition(ccp_lei, reference, version) compute statistics;

-- Refined Zone
use ${hivevar:rz_db};

delete from ti_lq_reportingheader_1 where ccp_lei='${hivevar:ccp_lei}' and reference='${hivevar:reference}' and version=${hivevar:version};
analyze table ti_lq_reportingheader_1 compute statistics;

alter table ti_lq_cashpaymentsreceipts_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_cashpaymentsreceipts_1;
analyze table ti_lq_cashpaymentsreceipts_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_ccpmemberentities_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_ccpmemberentities_1;
analyze table ti_lq_ccpmemberentities_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_clearingmembersaccounts_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_clearingmembersaccounts_1;
analyze table ti_lq_clearingmembersaccounts_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_collateralreceived_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_collateralreceived_1;
analyze table ti_lq_collateralreceived_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_defaultfundcontribution_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_defaultfundcontribution_1;
analyze table ti_lq_defaultfundcontribution_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_liquidityfacilities_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_liquidityfacilities_1;
analyze table ti_lq_liquidityfacilities_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_operationalrequirements_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_operationalrequirements_1;
analyze table ti_lq_operationalrequirements_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_otherinvestments_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_otherinvestments_1;
analyze table ti_lq_otherinvestments_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_physicalsettlements_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_physicalsettlements_1;
analyze table ti_lq_physicalsettlements_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_reverserepoinvestments_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_reverserepoinvestments_1;
analyze table ti_lq_reverserepoinvestments_1 partition(ccp_lei, reference, version) compute statistics;

-- Consume Zone
use ${hivevar:cz_db};

alter table ti_lq_reportingheader_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_reportingheader_1;
analyze table ti_lq_reportingheader_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_cashpaymentsreceipts_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_cashpaymentsreceipts_1;
analyze table ti_lq_cashpaymentsreceipts_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_ccpmemberentities_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_ccpmemberentities_1;
analyze table ti_lq_ccpmemberentities_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_clearingmembersaccounts_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_clearingmembersaccounts_1;
analyze table ti_lq_clearingmembersaccounts_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_collateralreceived_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_collateralreceived_1;
analyze table ti_lq_collateralreceived_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_defaultfundcontribution_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_defaultfundcontribution_1;
analyze table ti_lq_defaultfundcontribution_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_liquidityfacilities_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_liquidityfacilities_1;
analyze table ti_lq_liquidityfacilities_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_operationalrequirements_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_operationalrequirements_1;
analyze table ti_lq_operationalrequirements_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_otherinvestments_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_otherinvestments_1;
analyze table ti_lq_otherinvestments_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_physicalsettlements_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_physicalsettlements_1;
analyze table ti_lq_physicalsettlements_1 partition(ccp_lei, reference, version) compute statistics;

alter table ti_lq_reverserepoinvestments_1 drop if exists partition(ccp_lei='${hivevar:ccp_lei}', reference='${hivevar:reference}', version=${hivevar:version}) purge;
msck repair table ti_lq_reverserepoinvestments_1;
analyze table ti_lq_reverserepoinvestments_1 partition(ccp_lei, reference, version) compute statistics;