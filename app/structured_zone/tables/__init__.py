# List of classes representing each workbook in the source data file
from app.structured_zone.tables.a_ent import AEnt
from app.structured_zone.tables.b_cm_and_a import BCmAndA
from app.structured_zone.tables.c_collrec import CCollRec
from app.structured_zone.tables.d_rrinv import DRRInv
from app.structured_zone.tables.e_oinv import EOInv
from app.structured_zone.tables.f_cpayrec import FCPayRec
from app.structured_zone.tables.g_psett import GPSett
from app.structured_zone.tables.h_liqfac import HLiqFac


tables = [AEnt(), BCmAndA(), CCollRec(), DRRInv(), EOInv(), FCPayRec(), GPSett(), HLiqFac()]