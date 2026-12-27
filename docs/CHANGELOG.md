# Changelog

## Unreleased

- feat: resolve low-materiality 2016-2019 artifact eras via symdir snapshot names and EFTS ticker filings (batch 59).
  Resolved `494` eras / `2,013` rows of `low_materiality_market_data_artifact` using the nearest cached NasdaqTrader symbol-directory snapshot name for each era, normalized issuer-name agreement against EFTS full-text ticker hits in primary filings (8-K/10-K/10-Q/424B3/20-F/6-K/10-K405/425) with custom date windows, and payload first-filing validation (`sec_submissions_priority_efts_curated`): e.g. `FNTE`→FinTech Acquisition Corp. II (1683695), `GPIA`→GP Investments Acquisition Corp (1635282), `HRMN`→Harmony Merger Corp (1612720), `BDR`→Blonder Tongue Labs (1000683), `HUSA`→Houston American Energy (1156041), `CNAC`→Constellation Alpha Capital (1651944), `EQCO`→Equity Commonwealth (803649), `OHGI`→One Horizon Group (225211), `CELGZ`→Celgene (816284), `LPTN`→Lpath (1251769), `AHPA`→Avista Healthcare (1661181), `DRWI`→DragonWave (1178946), `DYNT`→Dynatronics (720875), `ENRJ`→EnerJex Resources (8504), `KBSF`→KBS Fashion (1546383), `GSHT`→Gores Holdings II (1682745), `PVBC`→Provident Bancorp (1635840), `TIK`→Tel-Instrument Electronics (96885), `NTN`→NTN Buzztime (748592), `TCRZ`→THL Credit (1464963), `CTHR`→Charles & Colvard (1015155). Cumulative: `identity_fact_total` 25,748 -> `26,242`; usable 24,393 -> `24,887 / 25,622` eras (`97.13%`), rows 1,034,325,464 -> `1,034,327,477 / 1,034,332,915`; corroborated 10,242 -> `10,736`; contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`; truly-missing 1,222 / 7,451 -> `735 / 5,438`. Three efts-cache rounds ran via scratch script; 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve terminal share-class, preferred, and SPAC-root eras (batch 58).
  Resolved `22` eras / `297` rows via `sec_submissions_priority_efts_curated`: `STZ.B#001..#004` (48) → Constellation Brands Class B (16918); `BALY.T#001` (7) → Bally's Corp when-issued (1747079); `MP-D#001..#009` (37) → Mississippi Power Co. Series D preferred (66904); `PONOW#001` (57) → Pono Capital / Aerwins (1855631); `OSPRW#001..#003` (46) → Osprey Acquisition / STR Sub (1703785); `CHAC=#001` + `CHAC+#001` (49) → Chardan Healthcare Acquisition / Tessera Defense (1739174); `MHNB#001` + `MHNB#003` (53) → Maiden Holdings (1412100). Cumulative: `identity_fact_total` 25,726 -> `25,748`; usable 24,371 -> `24,393 / 25,622` eras (`95.20%`), rows 1,034,325,167 -> `1,034,325,464 / 1,034,332,915` (`99.9993%`); corroborated 10,220 -> `10,242`; contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`; truly-missing 1,251 / 7,748 -> `1,222 / 7,451`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve 2016-2019 SPAC predecessor warrants/units (batch 57).
  Resolved `11` eras / `1,704` rows via `sec_submissions_priority_efts_curated`: `HCACW` (2016-17) → Hennessy Capital Acquisition Corp. II / Daseke (1642453); `GIG^`/`GIG+`/`GIG=` (2018-19) → GigCapital / Kaleyra (1719489); `AMCIU` (2018-21) → AMCI Acquisition / Advent Technologies (1744494); `SHOTW` (2023-25) → Safety Shot / BONK (1760903); `HYACU` (2017-19) → Haymaker Acquisition / OneSpaWorld (1707306); `MDGN` (2016) → Medgenics / Aevi Genomic (1138776); `QPAC#003` (2017) → Quinpario Acquisition Corp. 2 / Exela (1620179). Cumulative: `identity_fact_total` 25,715 -> `25,726`; usable 24,360 -> `24,371 / 25,622` eras (`95.12%`), rows 1,034,323,463 -> `1,034,325,167 / 1,034,332,915` (`99.999%`); corroborated 10,209 -> `10,220`; contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`; truly-missing 1,262 / 9,452 -> `1,251 / 7,748`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve SPAC-era unit/warrant eras to predecessor issuer CIKs (batch 56).
  Resolved `49` eras / `58,017` rows (47 facts; 2 skipped `entity_postdates_era`) via `sec_submissions_priority_efts_curated`: `SPAQ`→Spartan Energy Acquisition/Fisker 1720990; `HCAC`→Hennessy Capital Acquisition III/NRC 1703038; `FRGE`→Forge Global 1827821; `IPOD`→Social Capital Hedosophia VI 1818873; `ACII`→Atlas Crest II 1838614; `FEAC`→Flying Eagle/Firy 1801661; `CLIM`→Climate Real Impact Solutions II 1835713; `CPSR`→Capstar/Gelesis 1805087; `HYACU`→Haymaker/biote 1819253 (skipped if postdates); `CBRG`→Chain Bridge I 1845149; `CAS`→Cascade Acquisition 1822309; `GLBL`→Cartesian Growth/AlTi 1838615; `FLAG`→First Light/Calidi 1855485; `AMCI`→AMCI II/LanzaTech 1843724; `MNS?`; `DKNG`→Diamond Eagle/DraftKings 1772757; `EAGL`→Double Eagle/WillScot 1647088; `NSH`→NavSight/Spire 1816017; `PIPP`→Pine Island 1822835; `TRNY`→Trinity 1844300; `FDHA`→First Digital Health 1868951; `ITCB`→Banco Itaú Chile 1276671; `MIMO`→Airspan 1823882; `ENIA`→Enel Américas 912505; `SHLD`→Sears 1310067; `TPGH`→Accel 1698991; `ONS`→ONS Acquisition 1810200. Skipped `GIG` (first filing 2020-12-31 after 2020 eras), `HYACU` (2020-08-06 after era), `CHAC` (2025-02-12 after era), `CAPNW`. Truly-missing: 1,309 / 66,844 -> `1,262 / 9,452`; usable 24,360 / 25,622 (`95.07%`), rows 1,034,323,463 / 1,034,332,915 (`100.0%` rounded); `identity_fact_total` 25,668 -> `25,715`; corroborated 10,162 -> `10,209`; contested `5 / 106`; priority `93 / 0`; bucket `46 / 3,211`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve Vale Class P preferred ADR and terminal warrant/unit parent-root eras (batch 55).
  Resolved `36` eras / `143,468` rows: `VALE.P#001` (120,240) → Vale S.A. Class P preferred ADR (917851; share-class parent-root binding), plus `35` `warrant_unit_right_terminal_action` eras (23,228 rows) bound to their parent root CIK via current SEC ticker with suffix stripping (`W`/`U`/`+`/`=`/`*`/`^`/`#`/hyphen/dot) and first-filing check (e.g. `LUNRW`→LUNR 1697633?; `SOFIW`→SOFI; `CLOVW`→CLOV; `ASTSW`→ASTS; `ARKIU`→ARKI; `PAYOW`→PAYO; `CIFRW`→CIFR; `SAVAW`→SAVA; `USARW`→USAR; `CLBTW`→CLBT; `GCMGW`→GCMG; `LCIDW`→LCID; `WFC-W`→72971; `AVPTW`→AVPT; `LCAPW`→LCAP; `INDIW`→INDI; `ROIVW`→ROIV; `SKINW`→SKIN; `WESTW`→WEST; `GDYNW`→GDYN; `GLBLU`→GLBL; `VELOU`→VELO; `BLNKW`→BLNK; `RKLBW`→RKLB; `CONXW`→CONX; `PRCHW`→PRCH; `ARKOW`→ARKO; `IMTXW`→IMTX; `ESSCW`→ESSC; `LEGOW`→LEGO). Remaining truly-missing warrant roots are SPAC-era where the current ticker map no longer carries the old symbol (SPAQ, HCAC, IPOD, ACII, FEAC, FRGE, DKNG, etc.). Cumulative: `identity_fact_total` 25,632 -> `25,668`; usable default 24,277 -> `24,313 / 25,622` eras (`94.89%`), rows 1,034,122,603 -> `1,034,266,071 / 1,034,332,915` (`99.99%`); corroborated 10,126 -> `10,162`; contested `5 / 106`; priority `103 / 0`; current-evidence bucket `46 / 3,211`; truly-missing 1,345 / 210,312 -> `1,309 / 66,844`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: bulk-resolve terminal preferred-series eras to parent CIKs (batch 54).
  Resolved `1,280` eras / `831,157` rows of `preferred_security_terminal_action` (`ledger_terminal_disposition`, `terminal_parent_security_linked`) via curated parent-root binding (`sec_submissions_priority_efts_curated`): `BASE-SERIES` preferred symbols bind to the parent issuer CIK after payload first-filing check (e.g., `WFC-Q`→72971, `C-K`→831001, `NEE`→753308, `JPM`→19617, `STT`→93751, `ALLY`→40729, `RF`→1281761, `GS`→886982, `PNC`→713676, `COF`→927628, `PSA`→1393311, `ET`→1276187, `AIG`→5272, `WCC`→929008, `USB`→36104, `NI`→1111711, `ALL`→899051, `BAC`→70858, `CFG`→759944, `CBL`→910612, `AMH`→1562401, `KKR`→1404912, `SR`→1126956, `WRB`→11544, `SITC`→894315, `IVR`→1437071, `NNN`→751364, `BC`→14930, `HSBC`→1089113, `FTAI`→1590364, `BCS`→312069, `DLR`→1297996, `FHN`→36966, `SCHW`→316709, `DRH`→1298946, `KMI`→1506307, `CNP`→1130310, `AVTR`→1722482, `SAN`→891478, `NLY`→1043219, `APO`→1858681, `UMH`→752642, `APTV`→1521332, `FNB`→37808, `TFC`→92230, `FPI`→1591670, `BSX`→885725, `CMRE`→1503584, `DHR`→313616, `VNO`→899689, `CLVT`→1764046, `PUK`→1116578, `RNR`→913144, `KIM`→879101, `PEB`→1474098, `YCBD`→1644903, `NBR`→1163739, `CUBI`→1488813, `MS`→895421, `SF`→720672, `AEP`→4904, `BANC`→1169770, `RPT`→1614806, `DLNG`→1578453, `ENR`→1632790, `TWO`→1465740, `GTLS`→892553, `ARR`→1428205, `GL`→320335, `SRE`→1032208, `VLY`→714310, `ASB`→7789, `AGO`→1273813, `AXS`→1214816, `ABR`→1253986, `OFG`→1030469, `GLP`→1323468, `CCI`→1051470, `DX`→826675, `INN`→1497645, `CFR`→39263, `DD`→1666700, `WELL`→766704, `CSR`→798359, `BDC`→913142, `AGM`→845877, `SHO`→1295810, `GAB`→794685, `REXR`→1571283, `GNE`→1528356, `STAG`→1479094, `RJF`→720005, `FTV`→1659166, `ARE`→1035443, `GDV`→1260729, `RY`→1000275, `INSW`→1679049, `ARI`→1467760; era-aware overrides for reused tickers: `BBT`→92230 (BB&T/Truist, not Beacon), `STI`→750556 (SunTrust), `MNR`→67625 (Monmouth, not Mach), `PRE`→911421 (PartnerRe, not Prenetics), `MH`→1412100 (Maiden), `PL`→355429 (Protective Life), `DYN`→1379895 (Dynegy), `NCT`→1175483 (Newcastle/Drive Shack), `CAI`→1388430, `JCAP`→1622353 (Jernigan), `AL`→1487712 (Air Lease/Sumisho), `AHL`→1267395 (Aspen), `IRET`→798359 (Centerspace), `GPT`→1297587 (Gramercy), `BK`→1390777 (BNY Mellon), `AI`→1209028 (Arlington), `ALP`→3153 (Alabama Power). Skipped only `MP-D`/`MP-D*` (10 eras / 37 rows; Mississippi Power 5.25% Series D — CIK not yet confirmed). Truly-missing: 2,625 / 1,041,469 -> `1,345 / 210,312`; review queue usable 24,277 / 25,622 (`94.75%`), rows 1,034,122,603 / 1,034,332,915 (`99.98%`); `identity_fact_total` 24,352 -> `25,632`; corroborated 8,846 -> `10,126`; contested `5 / 106`; priority `103 / 0`; current-evidence bucket `46 / 3,211`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve remaining bucket warrant/preferred eras (batch 53).
  Resolved `5` eras / `34` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `BTX+#001..#003` (16) → BioTime, Inc. warrants (876343; now Lineage Cell Therapeutics LCTX); `KCAC+#004` (16) → Kensington Capital Acquisition Corp. VI warrants (2102713; now Nth Cycle Holdings NTH); `SHO-E#004` (2) → Sunstone Hotel Investors 6.95% Series E preferred (1295810). Current-evidence bucket: 51 / 3,245 -> `46 / 3,211` (2,853 rows synthetic test symbols; remaining real: CTY 130 City of London Investment Trust LSE-only, AFA* 23, SAN-A 23 San-A Japan ADR). Cumulative: `identity_fact_total` 24,347 -> `24,352`; usable default 22,992 -> `22,997 / 25,622` eras (`89.75%`), rows 1,033,291,412 -> `1,033,291,446 / 1,034,332,915` (`99.90%`); corroborated 8,841 -> `8,846`; contested `5 / 106`; priority `103 / 0`; truly-missing 2,630 / 1,041,503 -> `2,625 / 1,041,469`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve remaining meaningful current-evidence bucket eras (batch 52).
  Resolved `20` eras / `147` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `SPYB#007` (69) → State Street S&P 500 Laddered 10% Buffer ETF (1064642; SPDR Series Trust); `AI-B#001..#003` (27) → Arlington Asset Investment 7.00% Series B preferred (1209028); `ZYN#001` (23) → PTL Ltd (2016337); `FTW#001..#005` (17) → First Trust Taiwan AlphaDEX Fund (1510337; First Trust Exchange-Traded AlphaDEX Fund II); `HCAC+#001` (7) → Hennessy Capital Acquisition Corp. III (1703038); `MSGE##001` (2) → Madison Square Garden Entertainment (1795250; now Sphere Entertainment SPHR); `RVI##001` (2) → Retail Value Inc. (1735184); `IINN#001` (0) → Inspira Technologies Oxy B.H.N. (1837493; now QTREX Quantum); `FGXCU#001` (0) → FG Merger III Corp. (1997389); when-issued `ECL$` (31462), `FTV$` (1659166), `LLY$` (59478), `MCK$` (927653), `MMM$` (66740).
  Current-evidence bucket: 71 / 3,392 -> `51 / 3,245` (of which 2,853 rows are IEX synthetic test symbols ZXZZT/NTEST/ZTEST). Cumulative: `identity_fact_total` 24,327 -> `24,347`; usable default 22,972 -> `22,992 / 25,622` eras (`89.74%`), rows 1,033,291,265 -> `1,033,291,412 / 1,034,332,915` (`99.90%`); corroborated 8,821 -> `8,841`; contested `5 / 106`; priority `103 / 0`; truly-missing 2,650 / 1,041,650 -> `2,630 / 1,041,503`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve current-evidence bucket share-class, when-issued, ETF and ADR-preference eras (batch 51).
  Resolved `57` eras / `263` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): share classes `MKC.V` (63754), `GTN.A` (43196), `AGM.A` (845877), `BIO.B` (12208), `HVT.A` (216085), `MOG.B` (67887), `TAP.A` (24545), `WSO.B` (105016), `MAA-I` (912595), `VR-A` (1495320), `MSGS##001` (1636519), `BIPC##001` (1788348), `CIG.C` (1157557); when-issued `T$` (732717), `JNJ$` (200406), `DHR$` (313616), `CMI$` (26172), `DD$` (1666700); notes `PPLC` (922224); ETFs `BJK` (1137360), `KRMA` (1432353), `SPVU` (1209466); `PUK-` (1116578). `MSGE##001` left open (CIK 1952073 first filing 2022-10-26 is after era).
  Current-evidence bucket: 128 / 3,655 -> `71 / 3,392`. Cumulative: `identity_fact_total` 24,270 -> `24,327`; usable default 22,915 -> `22,972 / 25,622` eras (`89.66%`), rows 1,033,291,002 -> `1,033,291,265 / 1,034,332,915` (`99.90%`); corroborated 8,764 -> `8,821`; contested unchanged `5 / 106`; priority `103 / 0`; truly-missing 2,707 / 1,041,913 -> `2,650 / 1,041,650`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: clear final positive-row priority eras — Capitala Finance and Pacer Retail ETF (batch 50).
  Resolved `3` eras / `22` rows: `CLA#003` (13) + `CLA*#001` (5) → Capitala Finance Corp. (1571329; 7.125% Notes due 2021, ticker CLA**); `RTL#001` (4) → Pacer Benchmark Retail Real Estate SCTR ETF (1616668; Pacer Funds Trust). Priority queue: 106 / 22 -> `103 / 0` — **zero remaining priority trade rows**; remaining 103 priority eras are all zero-row.
  Cumulative: `identity_fact_total` 24,267 -> `24,270`; usable default 22,912 -> `22,915 / 25,622` eras (`89.43%`), rows 1,033,290,980 -> `1,033,291,002 / 1,034,332,915` (`99.90%`); corroborated 8,761 -> `8,764`; contested unchanged `5 / 106`; truly-missing 2,710 / 1,041,935 -> `2,707 / 1,041,913`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue Deutsche Bank agriculture ETN and Gabelli Automation ETF (batch 49).
  Resolved `2` eras / `11` rows: `AGF#004` (11) → Deutsche Bank Agriculture Long ETN (1159508); `GAST#002` (0) → Gabelli Automation ETF (1748425; Gabelli ETFs Trust). Priority queue: 108 / 33 -> `106 / 22` (remaining positive-row: `CLA#003` 13, `CLA*#001` 5, `RTL#001` 4; 104 zero-row eras).
  Cumulative: `identity_fact_total` 24,265 -> `24,267`; usable default 22,910 -> `22,912 / 25,622` eras (`89.42%`), rows 1,033,290,969 -> `1,033,290,980 / 1,034,332,915` (`99.90%`); corroborated 8,759 -> `8,761`; contested unchanged `5 / 106`; truly-missing 2,712 / 1,041,946 -> `2,710 / 1,041,935`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue Arconic/Alcoa, Maiden ELKS, SPDR ETF, TCF warrants and related eras (batch 48).
  Resolved `22` eras / `74` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `ARNC-#001..#006` + `ARNC##001` (25 rows) → Arconic Inc. (4281; formerly Alcoa Inc., now Howmet Aerospace HWM); `MHNB*#001` (7) → Maiden Holdings North America ELKS (1412100); `SMD#006` (10) → SPDR S&P 1000 ETF (1064642; SPDR Series Trust); `TCB+#001..#004` (7) → TCF Financial warrants (814184); `WUSA#003` (3) → WisdomTree U.S. Domestic Economy Fund (1350487; WisdomTree Trust); `XKCP#001` (3) → SPDR Kensho Clean Power ETF (1064642); `RBNEV#001` (3) → Robin Energy when-issued (2039060; Toro Corp spin-off); `MSCA#007` + `MSCA*#001` (6) → Main Street Capital notes (1396440); `SZC^##002` + `SZC^##001` (4) → Cushing Renaissance Fund rights (1506488; now NXG); `STSB#001/#002` (6) → iShares Factors US Small Blend Style ETF (1100663; iShares Trust). Priority queue: 130 / 107 -> `108 / 33`.
  Cumulative: `identity_fact_total` 24,243 -> `24,265`; usable default 22,888 -> `22,910 / 25,622` eras (`89.42%`), rows 1,033,290,895 -> `1,033,290,969 / 1,034,332,915` (`99.90%`); corroborated 8,737 -> `8,759`; contested unchanged `5 / 106`; truly-missing 2,734 / 1,042,020 -> `2,712 / 1,041,946`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve zero-row priority eras — SPAC units/warrants, preferreds, ETNs (batch 47).
  Resolved `46` zero-row eras via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `NSPR+B#002` → InspireMD Series B warrants (1433607); `MACQW#001` → Priority Technology Holdings warrants (1653558); `WRLSW#002` → American Virtual Cloud warrants (1704760); `WYIG#003` + `WYIGW#001/#002` → JM Global Holding (1641398; now GD Culture Group GDC); `JJUB`/`JJTB`/`PGMB`/`JJSB`/`JJPB`/`JJMB`/`JJGB`/`JJEB` → Barclays ETNs (312070); repeats: `TPGH=#004` + `TPGH+#001` → 1698991; `ESDIW#001` → 1534708; `GGO-A#001` → 1635193; `SOV-C#006` → 811830; `SGY+#004` → 904080; `SCE-E#008`/`SCE-D#008` → 92103; `RXIIW#008` → 1533040; `OACQW#006`/`OACQU#001/#002` → 1619551; `NMK-C#004` → 71932; `MSDIW#007` → 1551986; `BHACU#001/#002` + `BHACW#005` → 1622175; `STI+A#004` → 750556; `FMCIW#006` → 1697152; `FPP+#005` → 316736; `LCAHU#008` → 1653247; `CNACW#002` → 1651944; `KODK+A#003` → 31235; `KBLMW#003` → 1690080; `TPGE+#002` → 1698990; `JSYNW#003` → 1634447; `HUNTW#002` + `HUNTU#008` → 1679450; `HK+#006` → 1282648; `GSHTW#004` → 1682745; `GPIAU#003` → 1635282; `BCACW#003` → 1697805; `BWL.A#006` → 13573. Priority queue: 176 / 107 -> `130 / 107` (rows unchanged, zero-row eras cleared).
  Cumulative: `identity_fact_total` 24,197 -> `24,243`; usable default 22,842 -> `22,888 / 25,622` eras (`89.33%`), rows unchanged `1,033,290,895 / 1,034,332,915` (`99.90%`); corroborated 8,691 -> `8,737`; contested unchanged `5 / 106`; truly-missing 2,780 / 1,042,020 -> `2,734 / 1,042,020`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue preferreds, warrants, ETNs, ETFs and operating companies (batch 46).
  Resolved `56` eras / `56` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CNFR#004` → Conifer Holdings (1502292; now Presurance PRHI); `ISM#004` → Navient medium-term notes (1593538); `TPGH=#003` → TPG Pace Holdings units (1698991; now Accel Entertainment ACEL); `PIY#004` → Merrill Lynch Depositor PreferredPlus Trust CZN-1 (1157987); `GGT-B#006` → Gabelli Multimedia Trust preferred (921671); `SBNA#007` → Scorpio Tankers notes (1483934); `GRX-A#008` → Gabelli Healthcare & WellnessRx Trust preferred (1391437); `IAMXW#001` → Simplicity Esports & Gaming warrants (1708410); `LLSP#003` → Direxion Shares ETF Trust (1424958); `BJJN#001` + `COWB#001` → Barclays Bank PLC ETNs (312070); `XKFF#001` → SPDR Kensho Clean Power ETF (1064642; SPDR Series Trust); `QRTEV#001` → Qurate Retail when-issued preferred (1355096; now QVC Group); `MIMO+B#001` → Airspan Networks warrants (1823882); `VMW##001` → VMware (1124610); `MRND#001` → IQ U.S. Mid Cap R&D Leaders ETF (1415995; IndexIQ ETF Trust); `ZIMVV#001` → ZIM Integrated Shipping when-issued (1654126); `KLG##001` → WK Kellogg Co (1959348); repeats: `FNTEW#003/#004/#005/#006` → 1683695; `QPACU#002` → 1620179; `IMUC+#003/#004` → 822411; `GPE-A#004/#005` + `GPE-A*#001` → 41091; `MSDIW#005` → 1551986; `SOV-C#004` → 811830; `FPP+#003/#004` → 316736; `GPIAW#004/#005` → 1635282; `SCE-D#007` → 92103; `SCE-E#007` → 92103; `TCF+#001/#002` → 814184; `BCACW#002` → 1697805; `QCAN#005` → 1168164; `HUNTU#007/#009` → 1679450; `PXLG#004` → 1209466; `DOD#004` → 1159508; `AYT#005` → 312070; `FMCIW#005` → 1697152; `TTFS#005` → 1408970; `SCE-C#007` → 1311068; `STI+B#003` → 750556; `OACQW#007` → 1619551; `TPGE+#003` → 1698990; `JMPC#010` → 1302350; `AHPAU#010` → 1661181; `OACQR#005` → 1619551; `QDEU#004` + `QGBR#002` → 1168164. Priority queue: 232 / 163 -> `176 / 107`.
  Cumulative: `identity_fact_total` 24,141 -> `24,197`; usable default 22,786 -> `22,842 / 25,622` eras (`89.15%`), rows 1,033,290,839 -> `1,033,290,895 / 1,034,332,915` (`99.90%`); corroborated 8,635 -> `8,691`; contested unchanged `5 / 106`; truly-missing 2,836 / 1,042,076 -> `2,780 / 1,042,020`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue single-row warrant/unit/preferred/share-class eras (batch 45).
  Resolved `41` eras / `41` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `COYNW#001` → COPsync warrants (1383154); `HTGZ*#002` → Hercules Capital 7.00% Notes due 2019 (1280784); `JSYNW#001/#002` → Jensyn Acquisition warrants (1634447; now ISUN); `QPACU#001` → Quinpario Acquisition Corp. 2 units (1620179; now Exela Technologies); repeats: `CBS.A#002/#004/#005` → 813828; `STI+A#001/#003` → 750556; `KLREU#001` → 1659122; `CMA+#001` → 28412; `AHPAU#002/#003` + `AHPAW#001` → 1661181; `RXIIW#002/#006` → 1533040; `HUNTU#002/#005` → 1679450; `EVHC-#002` → 1678531; `GPIAW#001` + `GPIAU#002` → 1635282; `SCE-D#003` → 92103; `FCE.B#003` → 1647509; `OACQW#003` → 1619551; `NMK-C#002` → 71932; `BWL.A#003/#004/#005` → 13573; `KODK+A#002` → 31235; `SCE-E#004/#005` → 92103; `SCE-B#004` → 1122392; `AMBCW#004` → 874501; `HK+#003/#004/#005` → 1282648; `IMUC+#002` → 822411; `MSDIW#004` → 1551986; `AST+#002` → 1572552; `IPL-D#005` → 52485. Priority queue: 273 / 204 -> `232 / 163`.
  Cumulative: `identity_fact_total` 24,100 -> `24,141`; usable default 22,745 -> `22,786 / 25,622` eras (`88.93%`), rows 1,033,290,798 -> `1,033,290,839 / 1,034,332,915` (`99.90%`); corroborated 8,594 -> `8,635`; contested unchanged `5 / 106`; truly-missing 2,877 / 1,042,117 -> `2,836 / 1,042,076`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue share classes, preferreds, SPAC units/warrants and ADRs (batch 44).
  Resolved `39` eras / `72` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `XKFS#001` 3 → SPDR Kensho Future Security ETF (1064642; SPDR Series Trust); `ENIA##001/#002` 3 → Enersis Américas (912505; now Enel Américas); `EXTO##001` 2 → Almacenes Éxito ADRs (1957146); `CBD##002` 4 → Companhia Brasileira de Distribuição ADR (1038572); `WYND##001` 2 → Wyndham Destinations (1361658; now Travel + Leisure TNL); `FNTEW#002` 2 → FinTech Acquisition Corp. II warrants (1683695; now Intermex IMXI); `MPACU#004` 2 → Matlin & Partners Acquisition units (1670349; now U.S. Well Services); `TPVZ*#001` 2 → TriplePoint Venture Growth BDC 6.75% notes (1580345); `TSVTV#001` 2 → bluebird bio when-issued (1293971); `YSAC=#001` 2 → Yellowstone Acquisition units (1823587; now Sky Harbour SKYH); `BHACW#003/#001` 3 → Barington/Hilco Acquisition warrants (1622175); repeats: `AHPAU#001` → 1661181; `LCAHU#001` → 1653247; `STI+B#001` → 750556; `MSDIW#001/#002/#003` → 1551986; `BWL.A#002/#007` → 13573; `NMK-C#001/#003` → 71932; `HK+#002` → 1282648; `SOV-C#002/#001` → 811830; `RXIIW#004` → 1533040; `CMA+#004` → 28412; `SCE-C#004/#005/#001` → 1311068; `FMCIW#004` → 1697152; `GPE-A#006/#001` → 41091; `SCE-B#006` → 1122392; `ECCA*#001` → 1604174; `FCE.B#001` → 1647509; `CBS.A#001` → 813828; `EVHC-#001` → 1678531. Priority queue: 312 / 276 -> `273 / 204`.
  Cumulative: `identity_fact_total` 24,061 -> `24,100`; usable default 22,706 -> `22,745 / 25,622` eras (`88.77%`), rows 1,033,290,726 -> `1,033,290,798 / 1,034,332,915` (`99.90%`); corroborated 8,555 -> `8,594`; contested unchanged `5 / 106`; truly-missing 2,916 / 1,042,189 -> `2,877 / 1,042,117`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue SCE preferreds, SPAC units/warrants, ETNs and operating companies (batch 43).
  Resolved `36` eras / `100` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `ESDIW#002` 3 → Eastside Distilling warrants (1534708; now Beeline BLNE); `GPE-A#003` 3 → Georgia Power 6.125% Series A preferred (41091); `IMUC+#001` 3 → ImmunoCellular Therapeutics warrants (822411; now EOM); `SHLDW#004` 3 → Sears Holdings warrants (1310067); `AETI#004` 2 → American Electric Technologies (1043186); `BEF#002` 2 → Aberdeen Standard Investments ETFs (1597934); `HSONP#001` 2 → Star Equity Holdings preferred (1210708); `ICI#003` 2 → Barclays iPath Optimized Currency Carry ETN (312070); `LYLTV#001` 2 → Loyalty Ventures warrants (1870997); `TGN#001` 2 → AXS Brendan Wood TopGun Index ETF (1587982; Investment Managers Series Trust II); repeats: `AHPAU#005/#006` → 1661181; `BAC+B#002` → 70858; `CMA+#002` → 28412; `GJV*#001` → 1373206; `GSHTW#002` → 1682745; `HUNTU#004/#001` → 1679450; `KCAC+A#001` → 1899287; `KLREW#003` → 1659122; `LCAHU#007` → 1653247; `RXIIW#003/#005` → 1533040; `SCE-B#005/#002` → 1122392; `SCE-C#002/#003` → 1311068; `SCE-D#005/#002` → 92103; `SCE-E#003` → 92103; `SGY+#003` → 904080; `SOV-C#003` → 811830; `TPGE+#001` + `TPGE=#003` → 1698990; `FPP#006` → 316736; `NFEC#008` → 1213660. Priority queue: 348 / 376 -> `312 / 276`.
  Cumulative: `identity_fact_total` 24,025 -> `24,061`; usable default 22,670 -> `22,706 / 25,622` eras (`88.62%`), rows 1,033,290,626 -> `1,033,290,726 / 1,034,332,915` (`99.90%`); corroborated 8,519 -> `8,555`; contested unchanged `5 / 106`; truly-missing 2,952 / 1,042,289 -> `2,916 / 1,042,189`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue SCE trusts, warrants, units and ETNs (batch 42).
  Resolved `37` eras / `139` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `HDRAW#001` 4 → Hydra Industries Acquisition warrants (1615063; now Inspired Entertainment INSE); `VMEOV#001` 4 → Vimeo warrants (1837686); `SCE-C#006` 4 → SCE Trust III (1311068); `SGY+#002` 4 → Stone Energy warrants (904080; now Talos Petroleum); `BOFIL#005` 4 → BofI Holding 6.25% notes (1299709; now Axos AX); `DCPE#001` 4 → DoubleLine Shiller CAPE U.S. Equities ETF (1886172; DoubleLine ETF Trust); `BOON`-family repeats; `KODK+A#001` 4 → Eastman Kodak warrants (31235); `NGHCZ#004` → 1578735; `ONEK#005` → 1064642; `AHPAU#009/#007` → 1661181; `AIFEU#001` → 2030829; `AMBCW#006` → 874501; `ECCZ*#001` → 1604174; `EVHC-#003` → 1678531; `FMCIW#002` → 1697152; `FPP+#001` → 316736; `HK+#001` → 1282648; `HLS+#002` → 785161; `HUNTU#003` + `HUNTW#001` → 1679450; `KAACW#002` → 1692787; `KAP*#001` → 1372807; `MIIIW#001` → 1652362; `ONSIW#002` → 1649989; `RXIIW#001` → 1533040; `SCE-B#001` → 1122392; `SCE-D#004` → 92103; `SCE-E#006` → 92103; `SCE-F#002` → 1122391; `BLNG#002` → 312070; `JJAB#001` → 312070; `MDLQ#007` → 1611110; `OACQ#003` → 1619551; `QCAN#006` → 1168164; `RENW#001` → 1540305; `WEAR#004` → 1547950. Priority queue: 385 / 515 -> `348 / 376`.
  Cumulative: `identity_fact_total` 23,988 -> `24,025`; usable default 22,633 -> `22,670 / 25,622` eras (`88.48%`), rows 1,033,290,487 -> `1,033,290,626 / 1,034,332,915` (`99.90%`); corroborated 8,482 -> `8,519`; contested unchanged `5 / 106`; truly-missing 2,989 / 1,042,428 -> `2,952 / 1,042,289`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue notes, preferred, warrants, rights and operating companies (batch 41).
  Resolved `39` eras / `201` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `TPGE#001` 7 → TPG Pace Energy Holdings (1698990); `HCFT-A*#001` 7 → Hunt Companies Finance Trust Series A preferred (1547546; now Lument LFT); `FCE.B#002` 6 → Forest City Realty Trust Class B (1647509); `FPP+#006` 6 → FieldPoint Petroleum warrants (316736); `JW.B#002` 6 → John Wiley & Sons Class B (107140); `KLREW#004` 6 → KLR Energy warrants (1659122); `OPXAW#001` 6 → Opexa Therapeutics warrants (1069308); `SCE-B#003` 6 → SCE Trust II (1122392); `SCE-D#006` 6 → Southern California Edison 4.32% preferred (92103); `BOON#001` 5 → NYSE Pickens Oil Response ETF (1540305); `CIVBP#004` 5 → Civista Bancshares preferred (944745); `CMCTP#001` 5 → Creative Media & Community Trust preferred (908311); `DISHV#001` 5 → DISH Network (1001082); `FONE#007` 5 → First Trust NASDAQ CEA Smartphone Index Fund (1329377); `IGIH#005` 5 → Xtrackers Investment Grade Bond - Interest Rate Hedged ETF (1503123); `AST+#003` 5 → Asterias Biotherapeutics warrants (1572552); `BWL.A#001` 5 → Bowl America Class A (13573); `CBS.A#007` 5 → CBS Corporation Class A (813828); `GPIAW#002` 5 → GP Investments Acquisition warrants (1635282); `KFI*#001` 5 → KKR Financial Holdings notes (1386926); `MSDIW#008` 5 → Monster Digital warrants (1551986; now 9 Meters Biopharma); `NMK-B#001` 5 → Niagara Mohawk Power 3.60% preferred (71932); `OSLE*#001` 5 → Oaktree Specialty Lending 5.875% notes (1414932); `SOV-C#005` 5 → Santander Holdings USA 7.30% Series C preferred (811830); `STI+A#005` 5 → SunTrust Bank warrants (750556); `AIFER#001` 4 → Aifeex Nexus Acquisition rights (2030829; formerly Pantages); `BORN#006` 4 → China New Borun (1490366); `BOS#003` 4 → BOS Better Online Solutions (1005516); `CTHR#005` 4 → Charles & Colvard (1015155); `NEWTL#010` 4 → Newtek Business Services notes (1587987; now NewtekOne); repeats: `DBAP#006` → 1503123; `ECCA#006` → 1604174; `FIEG#010` → 1159508; `PXSG#006` → 1209466; `SZO#007` → 312070; `CMA+#007` → 28412; `MIIIW#005` → 1652362; `PLM^#001` → 866028; `SCE-E#002` → 92103. Priority queue: 424 / 716 -> `385 / 515`.
  Cumulative: `identity_fact_total` 23,949 -> `23,988`; usable default 22,594 -> `22,633 / 25,622` eras (`88.33%`), rows 1,033,290,286 -> `1,033,290,487 / 1,034,332,915` (`99.90%`); corroborated 8,443 -> `8,482`; contested unchanged `5 / 106`; truly-missing 3,028 / 1,042,629 -> `2,989 / 1,042,428`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: re-adjudicate contested TACOW warrants to Del Taco Restaurants (contested batch 40).
  Resolved `7` eras / `32` rows (`TACOW#001-#007`) from the contested queue via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`) to Del Taco Restaurants, Inc. (1585583; TACO/TACOW; acquired by Jack in the Box 2022). OpenFIGI's "Berto Acquisition Corp" mapping points at CIK 2033122, the 2025 SPAC, not the 2016-17 warrant issuer. Contested queue: 12 / 138 -> `5 / 106`.
  Cumulative: `identity_fact_total` 23,942 -> `23,949`; usable default 22,587 -> `22,594 / 25,622` eras (`88.18%`), rows 1,033,290,254 -> `1,033,290,286 / 1,034,332,915` (`99.90%`); corroborated 8,436 -> `8,443`; truly-missing 3,035 / 1,042,661 -> `3,028 / 1,042,629`. Priority queue unchanged `424 / 716`. Remaining contested 5 eras / 106 rows: CRACU 104 (first filing 2025-05-30 after 2025-05-23 era), GIVE 2. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: re-adjudicate contested OpenFIGI identities — Apollo notes, Appliance Recycling, IndexIQ Canada (contested batch 39).
  Resolved `18` eras / `257` rows from the contested queue: `AIB#001-#005` (160 rows) → Apollo Investment Corp. 6.625% Senior Notes due 2042 (1278752; now MidCap Financial MFIC), not AIB Data Centers; `ARCI#001-#006` (60) → Appliance Recycling Centers of America (862861; now AI Financial Corp AIFC), not Archimedes; `CNDA#001-#006` + `CNDA#008` (37) → IQ Canada Small Cap ETF (1415995; IndexIQ ETF Trust), not Concord Acquisition. Contested queue: 30 / 395 -> `12 / 138`.
  Cumulative: `identity_fact_total` 23,924 -> `23,942`; usable default 22,569 -> `22,587 / 25,622` eras (`88.15%`), rows 1,033,289,997 -> `1,033,290,254 / 1,034,332,915` (`99.90%`); corroborated 8,418 -> `8,436`; truly-missing 3,053 / 1,042,918 -> `3,035 / 1,042,661`. Priority queue unchanged `424 / 716`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: re-adjudicate contested OpenFIGI identities with issuer/trust evidence (contested batch 38).
  Resolved `41` eras / `656` rows from the contested queue via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): UBS AG ETNs/ETRACS `GLDI#001-#003` (199 rows), `UCIB#001/#002`, `USOI#001`, `BDCZ#001` → 1114446; Deutsche Bank `DGZ#001-#003` (120) → 1159508; Invesco S&P 500 Equal Weight `RCD#001-#005` (112) → 1209466; BlackRock New Jersey Municipal Income Trust `BNJ#001-#003` (128) → 1137440; RiverNorth/DoubleLine Strategic Opportunity `OPP#001` (44) → 1678130; Innovator `TAPR#001-#004` (6) → 1595106; Barclays iPath Series B Carbon `GRN#001-#005` (12) → 312070; Bank of Montreal MicroSectors `DULL#001-#005`, `WTID#001-#003`, `WTIU#001`, `OILD#001` (28) → 927971; Qwest 7.50% Notes `CTW#001` → 68622; Osprey Acquisition `OSPR#001/#002` → 1703785. Contested queue: 71 / 1,051 -> `30 / 395` (down 656 rows).
  Cumulative: `identity_fact_total` 23,883 -> `23,924`; usable default 22,528 -> `22,569 / 25,622` eras (`88.08%`), rows 1,033,289,341 -> `1,033,289,997 / 1,034,332,915` (`99.90%`); corroborated 8,377 -> `8,418`; truly-missing 3,094 / 1,043,574 -> `3,053 / 1,042,918`. Priority queue unchanged `424 / 716`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue ETF, preferred, warrant and operating-company eras (batch 37).
  Resolved `38` eras / `245` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `OCTA#001` 7 → Octane All-Cap Value Energy ETF (1924868; Tidal Trust II); `RHLDV#001` 7 → Resolute Holdings Management when-issued (2039497; now RHLD); `SOHOM#006` 7 → Sotherly Hotels Series D preferred (1301236); `TTFS#002` 7 → AdvisorShares trust (1408970); `UCI#003` 7 → UBS AG ETN (1114446); `USATP#005` 7 → USA Technologies Series A Convertible Preferred (896429; now Cantaloupe CTLP); `WMW#003` 7 → ELEMENTS Linked to Morningstar Wide Moat Focus ETN (1159508; Deutsche Bank); `AAN##001` 7 → The Aaron's Company (1821393); `HK+#007` 7 → Halcon Resources warrants (1282648; now Battalion Oil BATL); `RBZAW#001` 7 → Reebonz Holding warrants (1752108); `TCF+#003` 7 → TCF Financial Corp. warrants (814184); `VNE##001` 7 → Veoneer (1733186; now Arriver Holdco); `DSXN#004` 6 → Diana Shipping 8.50% Senior Notes (1318885); `EAB#004` 6 → Entergy Arkansas (7323); `KAP#007` 6 → KCAP Financial 5.25% Senior Notes (1372807; now BCP Investment); `MGRO#001` 6 → VanEck Morningstar Wide Moat Growth ETF (1137360; VanEck ETF Trust); `VXZB#001` 6 → Barclays iPath Series B S&P 500 VIX Mid-Term Futures ETN (312070); `EVHC-#004` 6 → Envision Healthcare Corp. (1678531); `FCE.B#004` 6 → Forest City Realty Trust Class B (1647509); repeats: `BHACW#004` + `BHACW#002` → 1622175; `DYN+A#002` → 1379895; `FMCIW#003` → 1697152; `LCAHU#004` → 1653247; `MIIIW#003` → 1652362; `DAG#004` → 1159508; `DBAP#005` → 1503123; `DVP#006` → 1540305; `GSH#005` → 1012139; `KEMP#006` → 1547576; `MBNAA#001` → 1734342; `PXLG#003` → 1209466; `QQQC#003` → 1432353; `TCBIL#007` → 1077428; `CLDCW#001` → 1611852; `AHPAW#005` → 1661181; `AMBCW#003` → 874501; `CMA+#005` → 28412. Priority queue: 462 / 961 -> `424 / 716`.
  Cumulative: `identity_fact_total` 23,845 -> `23,883`; usable default 22,490 -> `22,528 / 25,622` eras (`87.92%`), rows 1,033,289,096 -> `1,033,289,341 / 1,034,332,915` (`99.90%`); corroborated 8,339 -> `8,377`; contested unchanged `71 / 1,051`; truly-missing 3,132 / 1,043,819 -> `3,094 / 1,043,574`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue warrant, preferred, note and ETF eras (batch 36).
  Resolved `37` eras / `283` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `KLREW#002` 8 → KLR Energy Acquisition warrants (1659122; now Rosehill Resources); `MIIIW#002` 8 → M III Acquisition warrants (1652362); `SCE-D#001` 8 → Southern California Edison 4.32% Series Cumulative Preferred (92103); `SCQ*#001` 8 → Stellus Capital Investment ELKS (1551901); `SLTB*#001` 8 → Scorpio Bulkers 7.50% Senior Notes due 2019 (1587264; now Eneti); `STI+B#002` 8 → SunTrust Bank warrants (750556); `ACY#003` 7 → AeroCentury (1036848); `EZY#007` 7 → WisdomTree US LargeCap Value Fund (1350487); `GJV#007` 7 → STRATS Trust for News Corp. Series 2006-4 (1373206); `FIEG#001` 8 → Deutsche Bank FI Enhanced Global High Yield ETN (1159508); `PRMN#001` 8 → PlanRock Market Neutral Income ETF (1537140; Northern Lights Fund Trust III); `WGLD#001` 8 → Wilshire wShares Enhanced Gold Trust (1799858); `GGO-A#002` 8 → Gabelli Go Anywhere Trust Series A preferred (1635193); `BDR#008` 8 → Blonder Tongue Laboratories (1000683); repeats: `COWNL#008` + `COWNL#004` → 1466538; `DAG#006` → 1159508; `EVAR#004` → 1597426; `GSH#006` → 1012139; `PXLG#005` → 1209466; `RYJ#006` → 1208211; `SBRAP#004` → 1492298; `ZBK#002` → 109380; `AHPAW#004` → 1661181; `IPL-D#003` → 52485; `KBLMW#002` → 1690080; `OACQW#002` → 1619551; `ONSIW#001` → 1649989; `BDD#004` → 1159508; `BPFHP#007` → 821127; `BWV#006` → 312070; `CNAC#002` → 1651944; `CTIB#002` → 891293; `DYNT#006` → 720875; `FSCFL#007` → 1414932; `LMRKO#002` → 1615346; `MDLQ#002` → 1611110. Priority queue: 499 / 1,244 -> `462 / 961`.
  Cumulative: `identity_fact_total` 23,808 -> `23,845`; usable default 22,453 -> `22,490 / 25,622` eras (`87.78%`), rows 1,033,288,813 -> `1,033,289,096 / 1,034,332,915` (`99.90%`); corroborated 8,302 -> `8,339`; contested unchanged `71 / 1,051`; truly-missing 3,169 / 1,044,102 -> `3,132 / 1,043,819`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue notes, preferred, warrant, unit and ADR eras (batch 35).
  Resolved `28` eras / `252` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CELGZ#001` 9 → Celgene CVR (816284); `DHXM#001` 9 → DHX Media (1490186; now WildBrain); `EMCA#001` 9 → Emerge EMPWR Sustainable Dividend Equity ETF (1914404; Emerge ETF Trust); `IFMI#003` 9 → Institutional Financial Markets (1270436; now Cohen & Company COHN); `JMPB#001` 9 → JMP Group senior notes (1302350); `OSBCP#002` 9 → Old Second Capital Trust I preferred (357173; Old Second Bancorp); `QINC#007` 9 → First Trust RBA Quality Income ETF (1552740); `CMA+#006` 9 → Comerica Incorporated warrants (28412); `CNACW#001` 9 → Constellation Alpha Capital warrants (1651944; now DermTech); `DTZ*#001` 9 → DTE Energy 6.50% Junior Subordinated Debentures due 2061 (936340); `GECXU#001` 9 → Great Elm Capital Group units (1082506; now Forest Investments); `HUNTU#006` 9 → Hunter Maritime Acquisition units (1679450); `KBLMW#001` 9 → KBL Merger Corp. IV warrants (1690080; now Forum Markets FRMM); repeats: `AYT#003` 9 → 312070; `AZRX#002` 9 → 1604191; `CJJD#003` 9 → 1413263; `CUBN#001` 9 → 1606440; `IBKCO#002` + `IBKCO#003` 9 each → 933141; `KEMP#004` 9 → 1547576; `MTP#001` + `MTP#003` 9 each → 1643918; `OASM#006` 9 → 1607245; `PBIB#005` 9 → 1358356; `PXMV#005` 9 → 1209466; `UCI#004` 9 → 1114446; `AHPAU#004` 9 → 1661181; `IPL-D#002` 9 → 52485. Priority queue: 527 / 1,496 -> `499 / 1,244`.
  Cumulative: `identity_fact_total` 23,780 -> `23,808`; usable default 22,425 -> `22,453 / 25,622` eras (`87.63%`), rows 1,033,288,561 -> `1,033,288,813 / 1,034,332,915` (`99.90%`); corroborated 8,274 -> `8,302`; contested unchanged `71 / 1,051`; truly-missing 3,197 / 1,044,354 -> `3,169 / 1,044,102`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue ETF, ETN, warrant and ADR eras (batch 34).
  Resolved `23` eras / `232` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `ONSIW#003` 11 → Oncobiologics warrants (1649989; now Outlook Therapeutics OTLK); `RXIIW#007` 11 → RXi Pharmaceuticals warrants (1533040; now Phio Pharmaceuticals PHIO); `BOM#005` 10 → Deutsche Bank DB Base Metals Double Short ETN (1159508); `CCCL#003` 10 → China Ceramics (1470683; now Antelope Enterprise AEHL); `CLYH#002` 10 → iShares Interest Rate Hedged 10+ Year Credit Bond ETF (1524513; iShares U.S. ETF Trust); `DVP#001` 10 → Deep Value ETF (1540305; ETF Series Solutions); `DYY#004` 10 → Deutsche Bank ETN (1159508); `HGSD#003` 10 → WisdomTree Global Hedged SmallCap Dividend Fund (1350487); `JJCB#001` 10 → Barclays commodity ETN (312070); `MPCT#007` 10 → iShares MSCI Global Impact ETF (1100663); `OASM#005` 10 → Oasmia Pharmaceutical ADR (1607245); `UZA#004` 10 → United States Cellular preferred (821130); `WEAR#002` 10 → The WEAR ETF (1547950); `XKII#001` 10 → SPDR Kensho Intelligent Structures ETF (1064642); `BCACW#001` 10 → Bison Capital Acquisition warrants (1697805; now Xynomic); `FPP+#002` 10 → FieldPoint Petroleum warrants (316736); repeats: `LVHB#004` 10 → 1595106; `MBFIP#004` 10 → 1139812; `SDT#005` 10 → 1509228; `SIVBO#004` 10 → 719739; `SSNT#004` 10 → 1236275; `TWOK#003` 10 → 1064642; `UCI#001` 10 → 1114446. Priority queue: 550 / 1,728 -> `527 / 1,496`.
  Cumulative: `identity_fact_total` 23,757 -> `23,780`; usable default 22,402 -> `22,425 / 25,622` eras (`87.52%`), rows 1,033,288,329 -> `1,033,288,561 / 1,034,332,915` (`99.90%`); corroborated 8,251 -> `8,274`; contested unchanged `71 / 1,051`; truly-missing 3,220 / 1,044,586 -> `3,197 / 1,044,354`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue ETF, notes, ADR and preferred eras (batch 33).
  Resolved `8` eras / `101` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `GSD#008` 24 → WisdomTree Global SmallCap Dividend Fund (1350487); `CGA#003` 11 → China Green Agriculture (857949; now Enlightify); `INBKL#004` 11 → First Internet Bancorp 6.0% Senior Notes (1562463); `NVGN#003` 11 → Novogen ADR (1075880; now Kazia Therapeutics KZIA); `TICCL#002` 11 → TICC Capital 6.50% Senior Notes (1259429; now Oxford Square Capital OXSQ); `TWMC#002` 11 → Trans World Entertainment (795212; now Kaspien Holdings); `XNY#006` 11 → China Xiniya Fashion ADR (1499494; now Eason Technology DXF); `FCH-A#001` 11 → FelCor Lodging Trust Series A preferred (923603). Priority queue: 558 / 1,829 -> `550 / 1,728`.
  Cumulative: `identity_fact_total` 23,749 -> `23,757`; usable default 22,394 -> `22,402 / 25,622` eras (`87.43%`), rows 1,033,288,228 -> `1,033,288,329 / 1,034,332,915` (`99.90%`); corroborated 8,243 -> `8,251`; contested unchanged `71 / 1,051`; truly-missing 3,228 / 1,044,687 -> `3,220 / 1,044,586`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve remaining top priority eras — HealthSouth, BLDRS Asia 50, Interstate Power & Light preferred, CABCO trust, SATURNS JCP, DowDuPont preferred (batch 32).
  Resolved `9` eras / `199` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `HLS+#001` 38 → HealthSouth Corporation (785161; now Encompass Health EHC); `ADRA#003` 27 → BLDRS Asia 50 ADR Index Fund (1169717; Invesco BLDRS Index Funds Trust); `IPL-D#001` 26 + `IPL-D#004` 22 + `IPL-D#007` 16 + `IPL-D#006` 15 → Interstate Power and Light 5.10% Series D Cumulative Perpetual Preferred (52485); `GYC#003` 25 → CABCO Series 2004-102 Trust (SBC Communications) collared floating rate certificates (1310227); `HJV#004` 18 → MS Structured SATURNS Series 2007-1 J.C. Penney debenture-backed units (1389936); `DD-A#009` 12 → DowDuPont Inc. $3.50 Series A Cumulative Preferred (1666700; now Corteva CTA-A). Priority queue: 567 / 2,028 -> `558 / 1,829`.
  Cumulative: `identity_fact_total` 23,740 -> `23,749`; usable default 22,385 -> `22,394 / 25,622` eras (`87.40%`), rows 1,033,288,029 -> `1,033,288,228 / 1,034,332,915` (`99.90%`); corroborated 8,234 -> `8,243`; contested unchanged `71 / 1,051`; truly-missing 3,237 / 1,044,886 -> `3,228 / 1,044,687`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve top remaining priority eras — SCE preferred trusts, Themes Airlines ETF, Medley notes, Gabelli, SPDR SASB, O'Shares, iPath (batch 31).
  Resolved `12` eras / `557` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `SCE-J#001` 270 → SCE Trust IV 5.375% trust preference (1627425); `SCE-F*#001` 82 → SCE Trust I 5.625% trust preference (1122391); `SCE-E#001` 20 → Southern California Edison 4.78% Series Cumulative Preferred (92103); `AIRL#001` 30 → Themes Airlines ETF (1976322; Themes ETF Trust); `MCV#002` 27 → Medley Capital 6.125% Senior Notes due 2023 (1536577); `MCX#001` 26 + `MCX#003` 11 + `MCX#004` 15 → Medley Capital senior notes (1536577); `GAST#001` 22 → Gabelli Automation ETF (1748425; Gabelli ETFs Trust); `RDMX#001` 20 → SPDR Bloomberg SASB Developed Markets ex US ESG Select ETF (1168164; SPDR Index Shares Funds); `OEUR#001` 17 → O'Shares FTSE Europe Quality Dividend ETF (1479599; FQF Trust); `GBB#010` 17 → Barclays iPath GBP/USD Exchange Rate ETN (312070). Priority queue: 579 / 2,585 -> `567 / 2,028`.
  Cumulative: `identity_fact_total` 23,728 -> `23,740`; usable default 22,373 -> `22,385 / 25,622` eras (`87.37%`), rows 1,033,287,472 -> `1,033,288,029 / 1,034,332,915` (`99.90%`); corroborated 8,222 -> `8,234`; contested unchanged `71 / 1,051`; truly-missing 3,249 / 1,045,443 -> `3,237 / 1,044,886`. Corrects the earlier "SCE no_target" convention: SCE Trust I/IV have trust CIKs and SCE-E is the operating company's preferred. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, notes, unit, warrant and micro-cap validation (batch 30).
  Resolved `19` eras / `212` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `TIK#001` 11 + `TIK#005` 11 → Tel-Instrument Electronics (96885); `VHAI+B#001` 12 → Vocodia Holdings warrants (1880431); `BALB#001` 11 → Barclays iPath Bloomberg Cotton ETN (312070); `FXCO#002` 11 → Financial Strategies Acquisition (1817565); `HSPX#003` 11 → Horizons S&P 500 Covered Call ETF (1547950; Exchange Listed Funds Trust); `MBNAB#001` 11 → Mercantil Bank Holding Class B (1734342; now Amerant Bancorp AMTB); `NYMTO#001` 11 → New York Mortgage Trust Series C preferred (1273685); `PFK#001` 11 → Prudential Financial (1137774); repeats: `LCAHU#003` 12 → 1653247; `OACQW#001` 12 → 1619551; `CNFR#002` 11 → 1502292; `ISM#003` 11 → 1593538 (Navient, formerly SLM; ticker ISM); `ONP#001` 11 → 1358190 (IT Tech Packaging, formerly Orient Paper); `SIVBO#002` + `SIVBO#005` 11 each → 719739; `AHPAU#008` 11 → 1661181; `KAACW#003` 11 → 1692787; `CADC#006` 11 → 1392363. Priority queue: 598 / 2,797 -> `579 / 2,585`.
  Cumulative: `identity_fact_total` 23,709 -> `23,728`; usable default 22,354 -> `22,373 / 25,622` eras (`87.32%`), rows 1,033,287,260 -> `1,033,287,472 / 1,034,332,915` (`99.90%`); corroborated 8,203 -> `8,222`; contested unchanged `71 / 1,051`; truly-missing 3,268 / 1,045,655 -> `3,249 / 1,045,443`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, trust, notes, SPAC and micro-cap validation (batch 29).
  Resolved `26` eras / `316` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `YSAC+#001` 13 → Yellowstone Acquisition warrants (1823587; now Sky Harbour SKYH); `QVCB#001` 14 → Liberty Interactive QVC Group tracking stock (1355096; now QVC Group); `FSCFL#001` 12 → Fifth Street Finance preferred (1414932; now Oaktree Specialty Lending OCSL); `PUNK#001` 12 → Subversive Metaverse ETF (1650149; Series Portfolios Trust); `HHHHW#001` 12 → Wealthbridge Acquisition Corp. warrants (1753673; now Scienjoy Holding SJ); `DFBG#002` 12 → Differential Brands Group (844143); `QPAC#004` 12 → Quinpario Acquisition Corp. 2 (1620179; now Exela Technologies XELA); `MFO#001` 12 → MFA Financial senior notes (1055160); `PNTA#001` 12 → PennantPark Investment notes (1383414); `QWST#001` 12 → Harbor Small Cap Explorer ETF (1860434; Harbor ETF Trust); `VRTSP#002` 12 → Virtus Investment Partners preferred (883237); repeats: `OACQW#008` 13 → 1619551; `EWMC#003` 12 → 1208211; `MMV#006` 12 → 1074690; `MTGEP#010` 12 → 1516973; `NFEC#003` 12 → 1213660; `ONEK#004` 12 → 1064642; `QCAN#007` 12 → 1168164; `QQQC#002` 12 → 1432353; `RFT#004` 12 → 1045425; `TCCB#002` 12 → 1379785; `ZBK#003` 12 → 109380; `AMBCW#005` 12 → 874501; `HRMNW#001` 12 → 1612720; `HTGZ*#001` 12 → 1280784; `DPW#002` 12 → 896493. Priority queue: 624 / 3,113 -> `598 / 2,797`.
  Cumulative: `identity_fact_total` 23,683 -> `23,709`; usable default 22,328 -> `22,354 / 25,622` eras (`87.25%`), rows 1,033,286,944 -> `1,033,287,260 / 1,034,332,915` (`99.90%`); corroborated 8,177 -> `8,203`; contested unchanged `71 / 1,051`; truly-missing 3,294 / 1,045,971 -> `3,268 / 1,045,655`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated trust, ETF, notes, warrant and micro-cap validation (batch 28).
  Resolved `23` eras / `306` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `SDT#004` 14 → SandRidge Mississippian Trust I (1509228); `JW.B#001` 14 → John Wiley & Sons Class B (107140); `FPP#001` 13 + `FPP#003` 13 → FieldPoint Petroleum (316736); `KEMP#005` 13 → KraneShares FTSE Emerging Markets Plus ETF (1547576; KraneShares Trust); `MBFIP#008` 13 → MB Financial Series A preferred (1139812); `PZRX#003` 13 → PhaseRx (1429386); `GLACW#001` 13 → Greenland Acquisition Corp. warrants (1735041; now Greenland Technologies GTEC); `HTGY*#001` 13 → Hercules Capital 7.00% Notes due 2019 (1280784); `INAQU#002` 13 → Insight Acquisition Corp. units (1862463; now Alpha Modus Holdings AMOD); repeats: `RFTA#002` 14 → 1045425 (RAIT Financial Trust); `TANNL#001` 14 → 1378453; `TCCA#003` 14 → 1379785; `AMBCW#002` 14 → 874501; `LCAHU#005` 14 → 1653247; `AJXA#005` 13 → 1614806; `ISIG#006` 13 → 727634; `PHII#001` 13 → 350403; `PXLV#003`/`PXSG#005`/`PXSV#004` 13 each → 1209466; `WMLP#003` 13 → 1412347; `DYN+A#003` 13 → 1379895. Priority queue: 647 / 3,419 -> `624 / 3,113`.
  Cumulative: `identity_fact_total` 23,660 -> `23,683`; usable default 22,305 -> `22,328 / 25,622` eras (`87.14%`), rows 1,033,286,638 -> `1,033,286,944 / 1,034,332,915` (`99.90%`); corroborated 8,154 -> `8,177`; contested unchanged `71 / 1,051`; truly-missing 3,317 / 1,046,277 -> `3,294 / 1,045,971`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, trust, notes, warrant and micro-cap validation (batch 27).
  Resolved `22` eras / `320` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `LVHB#006` 15 → Innovator Lunt Low Vol/High Beta Tactical ETF (1595106; Innovator ETFs Trust II); `NGHCP#006` 15 → National General Holdings preferred (1578735); `NXTV#001` 15 → Simplify NEXT Intangible Value Index ETF (1810747; Simplify Exchange Traded Funds); `TSNU#001` 15 → Tyson Foods 6.5% Tangible Equity Units (100493); `BHACW#006` 15 → Barington/Hilco Acquisition Corp. warrants (1622175); `OPXAW#002` 15 → Opexa Therapeutics warrants (1069308); `ABRN#003` 14 → Arbor Realty Trust 7.375% Senior Notes (1253986); `ECCB#001` 14 → Eagle Point Credit Company (1604174; now ECC); `EXT#005` 14 → WisdomTree U.S. Total Earnings Fund (1350487); `FORD#003` 14 → Forward Industries (38264); `ITUS#001` 14 → ITUS Corporation (715446); `MORE#002` 14 → ASYMmetric Smart Income ETF (1833032; ASYMmetric ETFs Trust); `OMAA#002` 14 → OM Asset Management Class A (1611702; now BrightSphere Investment Group); repeats: `ISIG#003` 15 → 727634; `PBIB#004` 15 → 1358356; `SBRAP#003` 15 → 1492298; `AHPAW#002` 15 → 1661181; `HRMNW#003` + `HRMNW#005` 15 each → 1612720 (NextDecade); `CTHR#006` 14 → 1015155; `MDLX#003` 14 → 1536577; `PXSG#004` 14 → 1209466. Priority queue: 669 / 3,739 -> `647 / 3,419`.
  Cumulative: `identity_fact_total` 23,638 -> `23,660`; usable default 22,283 -> `22,305 / 25,622` eras (`87.05%`), rows 1,033,286,318 -> `1,033,286,638 / 1,034,332,915` (`99.90%`); corroborated 8,132 -> `8,154`; contested unchanged `71 / 1,051`; truly-missing 3,339 / 1,046,597 -> `3,317 / 1,046,277`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated trust, ETF, notes, warrant and micro-cap validation (batch 26).
  Resolved `22` eras / `348` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `GYB#003` 15 → CABCO Series 2004-101 Trust (Goldman Sachs Capital I) (1289838); `CSI#001` 16 → Cutwater Select Income Fund (30125; now Insight Select Income Fund INSI); `ABAC#003` 16 → Renmin Tianli Group (1486299; formerly Aoxin Tianli; Ticker ABAC); `AZRX#001` 16 → AzurRx BioPharma (1604191); `EVAR#005` 16 → Lombard Medical (1597426); `KMPA#001` 16 → Kemper Corporation 5.4% Subordinated Notes (860748); `NFEC#009` 16 → NF Energy Saving (1213660); `ZGEN#001` 16 → The Gen Z ETF (1592900; Alpha Architect/EA Series Trust); `AHPAW#003` 16 → Avista Healthcare Public Acquisition Corp. warrants (1661181; now Organogenesis ORGO); `DDEZ#005` 15 → WisdomTree Dynamic Currency Hedged Europe Equity Fund (1350487); `CTIB#001` 15 → CTI BioPharma (891293). Repeats: `ZBK#001` 17 → 109380; `BPFHP#008` 16 → 821127; `CUBN#003` 16 → 1606440; `DWIN#001` 16 → 1378872; `ISIG#004` 16 → 727634; `LLIT#001` 16 → 1474627; `NGHCZ#003` 16 → 1578735; `TCCB#004` 16 → 1379785; `YDIV#004` 16 → 1552740; `AYT#004` 15 → 312070; `GSHT#003` 15 → 1682745. Priority queue: 691 / 4,087 -> `669 / 3,739`.
  Cumulative: `identity_fact_total` 23,616 -> `23,638`; usable default 22,261 -> `22,283 / 25,622` eras (`86.97%`), rows 1,033,285,970 -> `1,033,286,318 / 1,034,332,915` (`99.90%`); corroborated 8,110 -> `8,132`; contested unchanged `71 / 1,051`; truly-missing 3,361 / 1,046,945 -> `3,339 / 1,046,597`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated preferred, ETF, ETN, notes and micro-cap validation (batch 25).
  Resolved `19` eras / `335` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `PPHMP#003` 18 → Peregrine Pharmaceuticals 10.50% Series E preferred (704562; now Avid Bioservices); `SBRAP#006` 18 → Sabra Health Care REIT senior notes (1492298); `SCRD#001` 18 → Janus Henderson Sustainable Corporate Bond ETF (1500604; Janus Detroit Street Trust); `SGGB#001` 18 → Barclays iPath Series B Bloomberg Sugar ETN (312070); `SSNT#002` 18 → SilverSun Technologies (1236275); `TANNL#002` 18 → TravelCenters of America 8.00% Senior Notes due 2029 (1378453); `TCBIL#004` 18 → Texas Capital Bancshares (1077428); `PLM^##002` 18 → PolyMet Mining (866028); `JMPC#005` 17 → JMP Group 7.25% Senior Notes due 2021 (1302350); `MTP#004` 17 → Midatech Pharma ADR (1643918); `DYNT#004` 17 → Dynatronics (720875); `ONEK#002` 18 → SPDR Russell 1000 ETF (1064642); `PXSV#001` 18 → Invesco Exchange-Traded Fund Trust (1209466); `GSHTW#003` 18 → Gores Holdings II warrants (1682745); `MPACU#005` 18 → Matlin & Partners units (1670349); `NGHCZ#001` 17 → National General 7.50% Series D preferred (1578735); `MDLX#006` 17 → Medley Capital (1536577); `RYJ#003` 17 → Rydex ETF Trust (1208211); `BDD#009` 17 → Deutsche Bank DB Base Metals Double Long ETN (1159508). Priority queue: 710 / 4,422 -> `691 / 4,087`.
  Cumulative: `identity_fact_total` 23,597 -> `23,616`; usable default 22,242 -> `22,261 / 25,622` eras (`86.88%`), rows 1,033,285,635 -> `1,033,285,970 / 1,034,332,915` (`99.90%`); corroborated 8,091 -> `8,110`; contested unchanged `71 / 1,051`; truly-missing 3,380 / 1,047,280 -> `3,361 / 1,046,945`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, preferred, notes, warrant and micro-cap validation (batch 24).
  Resolved `19` eras / `352` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `LLIT#004` 19 → Lianluo Smart (1474627; now Newegg NEGG); `MDLQ#004` 19 → Medley Management (1611110); `ORPN#002` 19 → BioBlast Pharma (1596812; now Enlivex ENLV); `PHMD#002` 19 → PhotoMedex (711665; now Gadsden Properties); `PXMV#004` 19 → Invesco Exchange-Traded Fund Trust (1209466); `SIVBO#003` 19 → SVB Financial Group senior notes (719739); `VCO#001` 19 → Vina Concha y Toro ADR (930543); `ZBK#004` 19 → Zions notes/preferred (109380); `CIC=#002` 19 → Capitol Investment Corp. IV units (1709682); `STI+A#002` 19 → SunTrust Banks Series A warrants (750556); `MBLX#001` 18 → Metabolix (1121702; now Yield10 Bioscience); `AIFE#001` 18 → Aifeex Nexus Acquisition (2030829); `BXRXV#001` 18 → Baudax Bio when-issued (1780097); `CNFR#005` 18 → Conifer Holdings (1502292; now Presurance PRHI); `CNFRZ#001` 18 → Conifer warrants/preferred (1502292; now PRHIZ); `CPTAL#002` 18 → Capitala Finance preferred (1571329); `HEBT#001` 18 → Hebron Technology (1603993); `HGSH#001` 18 → China HGS Real Estate (1158420; now Green Giant); `IBKCO#001` 18 → IBERIABANK senior notes (933141; now First Horizon). Priority queue: 729 / 4,774 -> `710 / 4,422`.
  Cumulative: `identity_fact_total` 23,578 -> `23,597`; usable default 22,223 -> `22,242 / 25,622` eras (`86.81%`), rows 1,033,285,283 -> `1,033,285,635 / 1,034,332,915` (`99.90%`); corroborated 8,072 -> `8,091`; contested unchanged `71 / 1,051`; truly-missing 3,399 / 1,047,632 -> `3,380 / 1,047,280`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated preferred, ETF, ETN, SPAC and micro-cap validation (batch 23).
  Resolved `18` eras / `353` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `AGNCB#002` 20 → AGNC Investment 7.75% Series B preferred (1423689); `AJXA#001` 20 → Great Ajax 7.25% Notes due 2024 (1614806); `BPFHP#002` 20 → Boston Private Financial Holdings 6.95% Series D preferred (821127); `DWIN#003` 20 → PowerShares DWA Tactical Multi-Asset Income Portfolio (1378872; Invesco Exchange-Traded Fund Trust II); `EMIH#005` 20 → Deutsche X-trackers Emerging Markets Bond - Interest Rate Hedged ETF (1503123; DBX ETF Trust); `HEBT#002` 20 → Hebron Technology (1603993); `LARE#010` 20 → Tierra XP Latin America Real Estate ETF (1467831; ETF Managers Trust); `ZBK#005` 20 → Zions Bancorporation notes/preferred (109380); `LTN=#001` 20 → Union Acquisition units (1725206); `OACQW#005` 20 → Origo Acquisition warrants (1619551); `TCCB*#001` 20 → Triangle Capital (1379785); `CCCR#002` 19 → China Commercial Credit (1556266); `CLDC#007` 19 → China Lending (1611852); `CADC#005` 19 → China Advanced Construction Materials Group (1392363; original filer); `BKWO#001` 19 → BNY Mellon Innovators ETF (1493580; BNY Mellon ETF Trust); `AYT#007` 19 → Barclays iPath GEMS Asia 8 ETN (312070); `CYTXZ#001` 19 → Cytori Therapeutics (1095981; now Cerenome); `JRJR#001` 19 → JRjr33 (1403085). Priority queue: 747 / 5,127 -> `729 / 4,774`.
  Cumulative: `identity_fact_total` 23,560 -> `23,578`; usable default 22,205 -> `22,223 / 25,622` eras (`86.73%`), rows 1,033,284,930 -> `1,033,285,283 / 1,034,332,915` (`99.90%`); corroborated 8,054 -> `8,072`; contested unchanged `71 / 1,051`; truly-missing 3,417 / 1,047,985 -> `3,399 / 1,047,632`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated closed-end fund, ETF, ETN, SPAC and micro-cap validation (batch 22).
  Resolved `18` eras / `385` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `MMV#004` 22 + `MMV#003` 21 → Eaton Vance Massachusetts Municipal Income Trust (1074690); `SLTB#002` 22 → Scorpio Bulkers (1587264); `THRK#003` 22 → SPDR Russell 3000 ETF (1064642); `IFON#002` 21 → InfoSonics (1274032; now Simply Inc.); `KPFS#001` 21 → Pepper Food Service (1740303); `TCRZ#004` 21 → THL Credit 6.75% Notes due 2022 (1464963); `UCI#002` 21 → UBS AG ETRACS CMCI Total Return ETN (1114446); `CIC=#003` 21 → Capitol Investment Corp. IV units (1709682; now Custom Truck One Source CTOS); `BOFIL#002` 21 → BofI Holding 6.25% Subordinated Notes due 2026 (1299709; now Axos Financial AX); `CWC#001` 21 → Clockwise Capital Innovation ETF (1587551; Capitol Series Trust); `AREA#001` 21 → Harbor AlphaEdge Next Generation REITs ETF (1860434; Harbor ETF Trust); `HBHCL#001` 22 → Hancock Holding 5.95% Subordinated Notes due 2045 (750577; now Hancock Whitney); `LMRKP#006` 22 → 1615346; `GPIAW#003` 22 → 1635282; `LCAHU#002` 22 → 1653247; `AIC#001` 21 → 1209028; `CFCOW#001` 21 → 1668428. Priority queue: 765 / 5,512 -> `747 / 5,127`.
  Cumulative: `identity_fact_total` 23,542 -> `23,560`; usable default 22,187 -> `22,205 / 25,622` eras (`86.66%`), rows 1,033,284,545 -> `1,033,284,930 / 1,034,332,915` (`99.90%`); corroborated 8,036 -> `8,054`; contested unchanged `71 / 1,051`; truly-missing 3,435 / 1,048,370 -> `3,417 / 1,047,985`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, ETN, SPAC and micro-cap validation (batch 21).
  Resolved `17` eras / `390` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `BEMO#004` 23 → Aptus Behavioral Momentum ETF (1540305; ETF Series Solutions); `LTN+#001` 24 → Union Acquisition Corp. warrants (1725206); `SPHA#001` 23 → Shepherd Ave Capital Acquisition (2030829; now Pantages Capital PGAC); `GRIF#002` 22 → Griffin Industrial Realty (1037390); `CIFS#001` 22 → China Internet Nationwide Financial Services (1687542; now Freight Technologies FRGT); `DAG#001` 23 → Deutsche Bank DB Agriculture Double Long ETN (1159508); `SBOT#003` 24 → Stellar Biotechnologies (1540159; now Edesa Biotech EDSA); `GSH#001` 24 → Guangshen Railway ADR (1012139); `COWNL#009` 22 → Cowen Inc. notes/preferred (1466538); `AMBCW#001` 23 → Ambac Financial warrants (874501; now Octave Specialty Group OSG); repeats: `CJJD#002` 23 → 1413263; `EMCG#006` 23 → 1350487; `ISIG#005` 23 → 727634; `ISM#002` 23 → 1593538; `ZX#004` 23 → 1506756; `LCAHU#006` 23 → 1653247; `CGG#001` 22 → 1037961. Priority queue: 782 / 5,902 -> `765 / 5,512`.
  Cumulative: `identity_fact_total` 23,525 -> `23,542`; usable default 22,170 -> `22,187 / 25,622` eras (`86.59%`), rows 1,033,284,155 -> `1,033,284,545 / 1,034,332,915` (`99.90%`); corroborated 8,019 -> `8,036`; contested unchanged `71 / 1,051`; truly-missing 3,452 / 1,048,760 -> `3,435 / 1,048,370`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, preferred, warrant and micro-cap validation (batch 20).
  Resolved `16` eras / `440` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `MGH#001` 33 → Minco Gold (1020825); `SPI#002` 32 → SPI Energy (1210618); `AFC#002` 30 → Allied Capital (3906); `KCAPL#001` 30 → KCAP Financial (1372807; now BCP Investment BCIC); `SBSA#001` 29 → Spanish Broadcasting System (927720); `TENG#001` 29 → Direxion Daily 5G Communications Bull 2X Shares (1424958); `BGCA#001` 28 → BGC Partners preferred/fixed income (1094831; now BGC Group); `PTEC#001` 31 → Global X PropTech ETF (1432353); `OKTX#001` 28 → Tradr 2X Long OKTA Daily ETF (1587982; Investment Managers Series Trust II); `VDNI#001` 26 → V-Shares US Leadership Diversity ETF (1511699; Managed Portfolio Series); `BCACW#004` 24 → Bison Capital Acquisition warrants (1697805; now Xynomic Pharmaceuticals); `MTGEP#011` 24 → MTGE Investment 8.125% Series A preferred (1516973; now Annaly); `IFLY#002` 24 → ETFMG Drone Economy Strategy ETF (1467831); `ONP#002` 24 → Orient Paper (1358190); `TWOK#005` 24 → SPDR Russell 2000 ETF (1064642); `KAACW#001` 24 → Kayne Anderson Acquisition warrants (1692787). Priority queue: 798 / 6,342 -> `782 / 5,902`.
  Cumulative: `identity_fact_total` 23,509 -> `23,525`; usable default 22,154 -> `22,170 / 25,622` eras (`86.53%`), rows 1,033,283,715 -> `1,033,284,155 / 1,034,332,915` (`99.90%`); corroborated 8,003 -> `8,019`; contested unchanged `71 / 1,051`; truly-missing 3,468 / 1,049,200 -> `3,452 / 1,048,760`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, ETN, notes and micro-cap validation (batch 19).
  Resolved `12` eras / `296` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CSH#001` 25 → Morgan Creek-Exos Active SPAC Arbitrage ETF (1683471; Listed Funds Trust); `CUBN#002` 25 → Commerce Union Bancshares (1606440; now Reliant Bancorp); `GBLIL#001` 25 → Global Indemnity 7.875% Subordinated Notes due 2047 (1494904); `KFI#001` 25 → KKR Financial Holdings 7.5% Senior Notes due 2042 (1403528; now Brookfield Oaktree Holdings); `PGHD#001` 25 → Pacer Global High Dividend ETF (1616668; Pacer Funds Trust); `OACQW#004` 25 → Origo Acquisition warrants (1619551); `KBSF#004` 25 → KBS Fashion Group (1546383; now JX Luxventure JXG); `GFNSL#002` 24 → General Finance 8.125% Senior Notes due 2021 (1342287); `ETPA#001` 24 → Ecofin Digital Payments Infrastructure Fund (1511699; Managed Portfolio Series; former TPAY); `BWV#004` 24 → Barclays iPath CBOE S&P 500 BuyWrite ETN (312070); `EMCG#002` 24 → WisdomTree Emerging Markets Consumer Growth Fund (1350487; WisdomTree Trust); `GSHT#005` 25 → Gores Holdings II Class A shares (1682745; now Verra Mobility VRRM). Priority queue: 810 / 6,638 -> `798 / 6,342`.
  Cumulative: `identity_fact_total` 23,497 -> `23,509`; usable default 22,142 -> `22,154 / 25,622` eras (`86.46%`), rows 1,033,283,419 -> `1,033,283,715 / 1,034,332,915` (`99.90%`); corroborated 7,991 -> `8,003`; contested unchanged `71 / 1,051`; truly-missing 3,480 / 1,049,496 -> `3,468 / 1,049,200`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated SPAC, warrant, ETF and bank/insurance micro-cap validation (batch 18).
  Resolved `14` eras / `372` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `LCAHU#009` 27 → Landcadia Holdings units (1653247); `IMUC+#005` 27 → ImmunoCellular Therapeutics warrants (822411); `GPIAU#001` 27 → GP Investments Acquisition units (1635282); `OHGI#001` 27 → One Horizon Group (225211; now Touchpoint); `BWINA#011` 26 → Baldwin & Lyons Class A (9346; now Protective Insurance); `PBIB#003` 27 → Porter Bancorp (1358356); `WMLP#002` 27 → Westmoreland Resource Partners (1412347); `JMU#003` 26 → JMU Limited (1527762; now Chaince Digital); `LIFWZ#001` 27 → MSP Recovery warrants (1802450); `QJPN#005` 26 → SPDR MSCI Japan StrategicFactors ETF (1168164); `TPGH=#002` 26 → TPG Pace Holdings units (1698991; now Accel Entertainment ACEL); `DYN+A#004` 26 → Dynegy Series A warrants (1379895); `MPACU#006` 27 → Matlin & Partners units (1670349); `CPAAU#002` 26 → Conyers Park units (1672985). Priority queue: 824 / 7,010 -> `810 / 6,638`.
  Cumulative: `identity_fact_total` 23,483 -> `23,497`; usable default 22,128 -> `22,142 / 25,622` eras (`86.42%`), rows 1,033,283,047 -> `1,033,283,419 / 1,034,332,915` (`99.90%`); corroborated 7,977 -> `7,991`; contested unchanged `71 / 1,051`; truly-missing 3,494 / 1,049,868 -> `3,480 / 1,049,496`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated warrant, preferred, ADR and micro-cap validation (batch 17).
  Resolved `16` eras / `452` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `AST+#004` 29 → Asterias Biotherapeutics warrants (1572552); `GSHTW#001` 29 → Gores Holdings II warrants (1682745; now Verra Mobility VRRM); `CGG#005` 28 → CGG SA ADR (1037961; now Viridien); `CTHR#003` 28 → Charles & Colvard (1015155); `ISIG#001` 28 → iSign Solutions (727634); `NGHCZ#005` 28 → National General Holdings 7.50% Series D depository shares (1578735); `CPTAG#002` 27 → Capitala Finance 5.75% convertible notes (1571329; now Logan Ridge Finance); `GETR+#001` 28 → Getaround warrants (1839608); `PMGMU#002` 28 → Priveterra Acquisition Corp II units (1837607; now AEON Biopharma); `TWOK#004` 29 → SPDR Russell 2000 ETF (1064642); `PIH#002` 28 → 1347 Property Insurance Holdings (1591890; now FGC); `TTFS#001` 28 → AdvisorShares Wilshire Buyback ETF (1408970); `CPAAU#001` 29 → Conyers Park Acquisition units (1672985; now ADV); `MPACU#003` 28 → Matlin & Partners Acquisition units (1670349); `RWGE=#001` 28 → Regalwood Global Energy units (1717961); `DHCP+B#001` 29 → Ditech Holding Series B warrants (1040719). Priority queue: 840 / 7,462 -> `824 / 7,010`.
  Cumulative: `identity_fact_total` 23,467 -> `23,483`; usable default 22,112 -> `22,128 / 25,622` eras (`86.36%`), rows 1,033,282,595 -> `1,033,283,047 / 1,034,332,915` (`99.90%`); corroborated 7,961 -> `7,977`; contested unchanged `71 / 1,051`; truly-missing 3,510 / 1,050,320 -> `3,494 / 1,049,868`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, ETN, trust, preferred and micro-cap validation (batch 16).
  Resolved `17` eras / `512` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `PEK#001` 32 → VanEck ChinaAMC CSI 300 ETF (1137360); `WEAR#005` 33 → The WEAR ETF (1547950; Exchange Listed Funds Trust); `ACWF#002` 32 → iShares Edge MSCI Multifactor Global ETF (1100663); `AIC#002` 31 → Arlington Asset Investment 6.75% Senior Notes due 2025 (1209028); `NYMTH#001` 31 → New York Mortgage Trust preferred (1273685; now Adamas Trust ADAM); `BORN#001` 30 → China New Borun ADR (1490366); `ROCI#001` 30 → ROC ETF (1592900; EA Series Trust); `SINV#001` 30 → ETFMG Prime 2x Daily Inverse Junior Silver Miners ETF (1467831); `RWGE+#001` 30 → Regalwood Global Energy warrants (1717961); `MDLX#002` 29 → Medley LLC 7.00% notes (1536577); `OILB#002` 29 → Barclays iPath Series B S&P GSCI Crude Oil ETN (312070); `MSON#002` 29 → Misonix (880432); `PXLG#001` 29 → Invesco PXLG ETF (1209466); `RJD#001` 29 → Raymond James Financial (720005); `SSN#004` 30 → Samson Oil & Gas ADR (1404079); `ALN#004` 29 → American Lorain (1117057; now Planet Green PLAG); `NYMTO#002` 29 → New York Mortgage Trust 7.875% Series C preferred (1273685). Priority queue: 857 / 7,974 -> `840 / 7,462`.
  Cumulative: `identity_fact_total` 23,450 -> `23,467`; usable default 22,095 -> `22,112 / 25,622` eras (`86.30%`), rows 1,033,282,083 -> `1,033,282,595 / 1,034,332,915` (`99.90%`); corroborated 7,944 -> `7,961`; contested unchanged `71 / 1,051`; truly-missing 3,527 / 1,050,832 -> `3,510 / 1,050,320`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated SPAC, ETF, ETN and micro-cap validation (batch 15).
  Resolved `14` eras / `444` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CHAQ=#001` 32 → Chardan Healthcare Acquisition units (1799850; now Renovacor RCOR); `KAACW#004` 32 → Kayne Anderson Acquisition warrants (1692787; now Kinetik Holdings KNTK); `ADRT+#001` 31 → Ault Disruptive Technologies units/warrants (1864032); `AEHAW#001` 31 → Aesther Healthcare Acquisition warrants (1869974; now Ocean Biomedical OCEA); `RMG=#001` 31 → RMG Acquisition Corp. units (1757932; now Romeo Power); `MSON#001` 32 → Misonix (880432); `ONP#003` 32 → Orient Paper (1358190); `SSNT#005` 31 → SilverSun Technologies (1236275; now QXO); `WPXP#001` 31 → WPX Energy Series A mandatory convertible preferred (1569095); `SUBS#001` 32 → Fount Subscription Economy ETF (1452937; Exchange Traded Concepts Trust); `ZX#006` 33 → China Zenix Auto International ADR (1506756); `DOD#003` 32 → Deutsche Bank ELEMENTS Dogs of the Dow ETN (1159508); `EWMC#001` 32 → Guggenheim/Invesco S&P MidCap 400 Equal Weight ETF (1208211); `TPGE=#004` 32 → TPG Pace Energy Holdings units (1698990). Priority queue: 871 / 8,418 -> `857 / 7,974`.
  Cumulative: `identity_fact_total` 23,436 -> `23,450`; usable default 22,081 -> `22,095 / 25,622` eras (`86.23%`), rows 1,033,281,639 -> `1,033,282,083 / 1,034,332,915` (`99.90%`); corroborated 7,930 -> `7,944`; contested unchanged `71 / 1,051`; truly-missing 3,541 / 1,051,276 -> `3,527 / 1,050,832`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated trust-preferred, ETF, ETN and warrant validation (batch 14).
  Resolved `10` eras / `362` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `PYS#001` 45 → PPLUS Trust Series RRD-1 (1354371; Merrill Lynch Depositor trust preferred); `DHCP+A#001` 36 → Ditech Holding Series A warrants (1040719; formerly Walter Investment); `ABHY#001` 33 → Abacus Tactical High Yield ETF (1604813; Abacus FCF ETF Trust); `DBAP#008` 33 → Xtrackers MSCI Asia Pacific ex Japan Hedged Equity ETF (1503123; DBX ETF Trust); `EWMC#002` 33 → Guggenheim/Invesco S&P MidCap 400 Equal Weight ETF (1208211; Rydex ETF Trust); `KSEA#001` 33 → KraneShares Rockefeller Ocean Engagement ETF (1547576); `PLXP#002` 33 → PLx Pharma (1497504); `MNTL#001` 46 → Tema Neuroscience and Mental Health ETF (1944285; Tema ETF Trust); `DOD#002` 35 → Deutsche Bank ELEMENTS Dogs of the Dow ETN (1159508); `GCE#002` 35 → Goldman Sachs Claymore CEF Index-Linked GS Connect ETN (886982). Priority queue: 881 / 8,780 -> `871 / 8,418`.
  Cumulative: `identity_fact_total` 23,426 -> `23,436`; usable default 22,071 -> `22,081 / 25,622` eras (`86.18%`), rows 1,033,281,277 -> `1,033,281,639 / 1,034,332,915` (`99.90%`); corroborated 7,920 -> `7,930`; contested unchanged `71 / 1,051`; truly-missing 3,551 / 1,051,638 -> `3,541 / 1,051,276`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated warrant, note, ETF and micro-cap validation (batch 13).
  Resolved `12` eras / `423` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `FPAY#006` 40 → FlexShopper (1397047); `JBR#002` 37 → J.C. Penney Debenture-Backed Series 2006-1 Trust (1379404); `FNTEW#001` 36 + `FNTEW#007` 35 → FinTech Acquisition Corp. II warrants (1683695; now International Money Express IMXI); `ISM#005` 35 → Navient medium-term notes (1593538); `OASM#002` 35 → Oasmia Pharmaceutical ADR (1607245); `XNY#001` 35 → China Xiniya Fashion (1499494; now Eason Technology DXF); `WENAW#001` 35 → Redwoods Acquisition / ANEW Medical warrants (1907223; ECA2024-298); `PXMG#006` 34 → Invesco S&P MidCap Momentum ETF (1209466); `HRMNW#002` 34 → Harmony Merger warrants (1612720; now NextDecade NEXT); `TPGE=#002` 34 → TPG Pace Energy Holdings units (1698990); `PXLG#002` 33 → Invesco PXLG ETF (1209466). Priority queue: 893 / 9,203 -> `881 / 8,780`.
  Cumulative: `identity_fact_total` 23,414 -> `23,426`; usable default 22,059 -> `22,071 / 25,622` eras (`86.14%`), rows 1,033,280,854 -> `1,033,281,277 / 1,034,332,915` (`99.90%`); corroborated 7,908 -> `7,920`; contested unchanged `71 / 1,051`; truly-missing 3,563 / 1,052,061 -> `3,551 / 1,051,638`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, trust certificate, note and micro-cap validation (batch 12).
  Resolved `14` eras / `517` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `SAVN#001` 40 → LifeGoal Conservative Wealth Builder ETF (1518042; Northern Lights Fund Trust II); `XKE#003` 40 → Lehman ABS Corp. 7.75% Toys R Us Debenture-Backed Trust Certificates Series 2001-31 (1267753); `FSCE#003` 38 → Fifth Street Finance Corp. (1414932; now Oaktree Specialty Lending OCSL); `JIB#001` 38 → Janus Henderson Sustainable & Impact Core Bond ETF (1500604; Janus Detroit Street Trust); `TIK#002` 38 → Tel-Instrument Electronics (96885); `CAW#004` 37 → CCA Industries (721447); `TCCB#009` 37 → Triangle Capital 6.375% Notes due 2022 (1379785; now Barings BDC); `TCCA*#001` 36 → Triangle Capital notes (1379785); `GLACR#002` 36 → Global Lights Acquisition rights (1897971); `JRJR#003` 36 → JRjr33 (1403085); `TWOK#001` 36 → SPDR Russell 2000 ETF (1064642); `PXLV#005` 35 → Invesco PXLV ETF (1209466); `PYDS#001` 35 → Payment Data Systems (1088034; now Usio USIO); `USATP#007` 35 → USA Truck preferred/notes (883945). Priority queue: 907 / 9,720 -> `893 / 9,203`.
  Cumulative: `identity_fact_total` 23,400 -> `23,414`; usable default 22,045 -> `22,059 / 25,622` eras (`86.09%`), rows 1,033,280,337 -> `1,033,280,854 / 1,034,332,915` (`99.90%`); corroborated 7,894 -> `7,908`; contested unchanged `71 / 1,051`; truly-missing 3,577 / 1,052,578 -> `3,563 / 1,052,061`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated SPAC, warrant, share-class and micro-cap validation (batch 11).
  Resolved `14` eras / `542` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `APN+#001` 40 → Apeiron Capital Investment warrants (1849011); `SAMAU#001` 40 → Schultze Special Purpose Acquisition units (1754824); `WRLSW#001` 40 → Pensare Acquisition warrants (1704760; now American Virtual Cloud); `IAMXW#002` 39 → I-AM Capital Acquisition warrants (1708410; now Simplicity Esports); `LHC=#001` 39 → Leo Holdings units (1725134; now Digital Media Solutions); `LSACU#001` 39 → LifeSci Acquisition units (1796129; now Vincerx Pharma); `CJJD#001` 38 → China Jo-Jo Drugstores (1413263); `PLLL#001` 38 → Piedmont Lithium Ltd. (1728205; Nasdaq May 2018, ticker changed to PLL Dec 2018); `PHII#004` 37 → PHI, Inc. (350403); `MRDB+#001` 38 → MariaDB plc warrants (1929589); `BHFWV#001` 41 → Brighthouse Financial when-issued spin-off from MetLife (1685040); `MPACU#002` 37 → Matlin & Partners Acquisition units (1670349); `PXSV#002` 38 → Invesco PXSV ETF (1209466); `CBS.A#003` 38 → CBS Corporation Class A shares (813828). Priority queue: 921 / 10,262 -> `907 / 9,720`.
  Cumulative: `identity_fact_total` 23,386 -> `23,400`; usable default 22,031 -> `22,045 / 25,622` eras (`86.04%`), rows 1,033,279,795 -> `1,033,280,337 / 1,034,332,915` (`99.90%`); corroborated 7,880 -> `7,894`; contested unchanged `71 / 1,051`; truly-missing 3,591 / 1,053,120 -> `3,577 / 1,052,578`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated ETF, trust-preferred, note and micro-cap validation (batch 10).
  Resolved `12` eras / `554` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CBND#001` 52 → SPDR Barclays Issuer Scored Corporate Bond ETF (1064642); `SMD#001` 50 → SPDR S&P 1000 ETF (1064642); `RFTA#001` 48 → RAIT Financial Trust preferred/fixed income (1045425); `SBNA#002` 47 → Scorpio Tankers senior notes (1483934); `HSPX#001` 46 → Horizons S&P 500 Covered Call ETF (1547950; Exchange Listed Funds Trust); `IGIH#007` 46 → Xtrackers Investment Grade Bond Interest Rate Hedged ETF (1503123); `PXLV#004` 46 → Invesco S&P 500 Value with Momentum ETF (1209466); `TTFS#004` 46 → AdvisorShares Wilshire Buyback ETF (1408970); `AFST#001` 44 → AmTrust Financial Services preferred/notes (1365555); `CCCL#002` 43 → China Ceramics (1470683; now Antelope Enterprise AEHL); `CFCO#004` 43 → CF Corporation (1668428; now FGL Holdings FG); `VRML#001` 43 → Vermillion, Inc. (926617). Priority queue: 933 / 10,816 -> `921 / 10,262`.
  Cumulative: `identity_fact_total` 23,374 -> `23,386`; usable default 22,019 -> `22,031 / 25,622` eras (`85.98%`), rows 1,033,279,241 -> `1,033,279,795 / 1,034,332,915` (`99.90%`); corroborated 7,868 -> `7,880`; contested unchanged `71 / 1,051`; truly-missing 3,603 / 1,053,674 -> `3,591 / 1,053,120`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated warrant, preferred, ETF and ADR validation (batch 9).
  Resolved `11` eras / `461` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `GAQ+#001` 46 → Generation Asia I Acquisition warrants (1852061); `MACQW#002` 43 → M I Acquisitions warrants (1653558; now Priority Technology PRTH); `STI+B#004` 43 → SunTrust Banks Class B warrants (750556); `LMRKP#007` 42 → Landmark Infrastructure Partners 8.00% Series A preferred units (1615346); `PIH#004` 42 → 1347 Property Insurance Holdings (1591890; now FG Communities FGC); `WUSA#004` 42 → Simplify Wolfe US Equity 150/50 ETF (1810747); `BKHU#005` 41 → Black Hills Corp. equity units (1130464); `MDSY#002` 41 → ModSys International (1029581); `RESI#002` 41 → Kelly Residential & Apartment REIT ETF (1873280); `FFHL#002` 40 → Fuwei Films (1381074; now Baijiayun); `VCO#002` 40 → Viña Concha y Toro ADR (930543). Priority queue: 944 / 11,277 -> `933 / 10,816`.
  Cumulative: `identity_fact_total` 23,363 -> `23,374`; usable default 22,008 -> `22,019 / 25,622` eras (`85.94%`), rows 1,033,278,780 -> `1,033,279,241 / 1,034,332,915` (`99.90%`); corroborated 7,857 -> `7,868`; contested unchanged `71 / 1,051`; truly-missing 3,614 / 1,054,135 -> `3,603 / 1,053,674`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated SPAC, ETF, debt and micro-cap validation (batch 8).
  Resolved `12` eras / `591` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `VERT=#001` 61 → Vertiv Holdings Co units (1674101; now VRT); `MPACU#001` 46 → Matlin & Partners Acquisition Corp. units (1670349; now U.S. Well Services); `NETE#002` 45 → Net Element (1499961; now Bollinger Innovations BINI); `PVTD#001` 54 → PrivateBancorp preferred/depositary shares (889936); `TCCA#008` 44 → Triangle Capital 6.375% Notes due 2022 (1379785; now Barings BDC); `NEWTZ#008` 43 → Newtek Business Services notes (1587987; now NewtekOne); `BIQI#001` 44 → Renmin Tianli Group (1486299); `ARU#001` 58 → Ares Capital 4.375% Notes due 2023 (1287750); `DYY#001` 56 → Deutsche Bank PowerShares DB Commodity Double Long ETN (1159508); `DVP#002` 54 → Deep Value ETF (1540305); `SSN#001` 53 → Samson Oil & Gas ADR (1404079); `INFR#003` 43 → ClearBridge Sustainable Infrastructure ETF (1655589). Priority queue: 956 / 11,868 -> `944 / 11,277`.
  Cumulative: `identity_fact_total` 23,351 -> `23,363`; usable default 21,996 -> `22,008 / 25,622` eras (`85.89%`), rows 1,033,278,189 -> `1,033,278,780 / 1,034,332,915` (`99.90%`); corroborated 7,845 -> `7,857`; contested unchanged `71 / 1,051`; truly-missing 3,626 / 1,054,726 -> `3,614 / 1,054,135`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated warrant, spin-off and preferred validation (batch 7).
  Resolved `10` eras / `471` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CPAAU#004` 64 → Conyers Park Acquisition Corp. units (1672985); `C+A#001` 50 → Citigroup Inc. Class A warrants (831001); `ONSIW#005` 46 + `ONSIW#006` 45 → Leap Therapeutics, Inc. warrants (1509745; formerly ONSIW); `RXIIW#009` 46 → RXi Pharmaceuticals warrants (1533040; now Phio PHIO); `PECKW#001` 44 → PECK Co Holdings warrants (1634447; now ISUN); `FTDRV#001` 44 → frontdoor, inc. when-issued spin-off from ServiceMaster (1727263); `EHAB##001` 43 → Enhabit, Inc. when-issued spin-off from Encompass Health (1803737); `SBRAP#001` 44 → Sabra Health Care REIT preferred (1492298); `MTBCP#006` 45 → Medical Transcription Billing preferred (1582982; now CareCloud CCLDP). Priority queue: 966 / 12,339 -> `956 / 11,868`.
  Cumulative: `identity_fact_total` 23,341 -> `23,351`; usable default 21,986 -> `21,996 / 25,622` eras (`85.85%`), rows 1,033,277,718 -> `1,033,278,189 / 1,034,332,915` (`99.90%`); corroborated 7,835 -> `7,845`; contested unchanged `71 / 1,051`; truly-missing 3,636 / 1,055,197 -> `3,626 / 1,054,726`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated spin-off, warrant, trust-preferred and micro-cap validation (batch 6).
  Resolved `10` eras / `762` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `CCSIV#001` 116 → Consensus Cloud Solutions when-issued spin-off from j2 Global (1866633; Nasdaq ECA2021-205); `JSYNW#004` 102 + `JSYN#005` 58 → Jensyn Acquisition Corp. warrants/common (1634447; now ISUN); `DXB*#001` 86 → Deutsche Bank Contingent Capital Trust II (1399584); `OHGI#003` 68 → One Horizon Group (225211; now Touchpoint Group); `YZC#002` 64 → Yanzhou Coal Mining ADR (1048098; now Yankuang); `C+A#002` 70 → Citigroup Class A warrants (831001); `ELON#002` 80 → Tidal Trust III Battleshares TSLA vs F ETF (1722388); `PZRX#002` 58 → PhaseRx Inc. (1429386); `UZA#001` 60 → United States Cellular Corp. preferred/fixed income (821130; now Array Digital). Priority queue: 976 / 13,101 -> `966 / 12,339`.
  Cumulative: `identity_fact_total` 23,331 -> `23,341`; usable default 21,976 -> `21,986 / 25,622` eras (`85.81%`), rows 1,033,276,956 -> `1,033,277,718 / 1,034,332,915` (`99.90%`); corroborated 7,825 -> `7,835`; contested unchanged `71 / 1,051`; truly-missing 3,646 / 1,055,959 -> `3,636 / 1,055,197`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated debt, when-issued and micro-cap ticker validation (batch 5).
  Resolved `9` eras / `811` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `ALN#001` 97 → American Lorain Corp. (1117057; now Planet Green Holdings PLAG); `CTZ#001` 84 → Qwest Corp. 7.00% Notes due 2052 (68622); `DTQ#001` 65 → DTE Energy 5.25% Junior Subordinated Debentures (936340); `ISG*#001` 133 → Information Services Group Inc. (1371489); `VZA*#001` 101 → Verizon Communications 5.90% Notes due 2054 (732712); `VTRB#001` 133 → Ventas Realty LP / Ventas Capital Corp. 5.45% Senior Notes due 2043 (740260); `CISSV#001` 60 → C3is Inc. spin-off when-issued (1951067; Nasdaq ECA2023-342); `SGDVV#001` 65 → Safe & Green Development Corp. when-issued (1959023; ECA2023-478); `INZ*#001` 73 → ING Groep N.V. 7.20% Perpetual Debt Securities (1039765). Priority queue: 985 / 13,912 -> `976 / 13,101`.
  Cumulative: `identity_fact_total` 23,322 -> `23,331`; usable default 21,967 -> `21,976 / 25,622` eras (`85.77%`), rows 1,033,276,145 -> `1,033,276,956 / 1,034,332,915` (`99.90%`); corroborated 7,816 -> `7,825`; contested unchanged `71 / 1,051`; truly-missing 3,655 / 1,056,770 -> `3,646 / 1,055,959`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue curated SPAC, warrant and micro-cap ticker validation (batch 4).
  Resolved `4` eras / `362` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_efts_curated`): `QPACW#002` (93 rows) → Quinpario Acquisition Corp. 2 warrants (1620179; now Xponential Fitness XELA); `CPAAU#003` (86) → Conyers Park Acquisition Corp. units (1672985; now Advantage Solutions ADV); `SRUN#001` (78) → Silver Run Acquisition Corp II (1690769; IPO Apr 2017; later Alta Mesa Resources); `EZY#001` (105) → Ezy Cloud Holding Inc. (1497251; OTC). Priority queue: 989 / 14,274 -> `985 / 13,912`.
  Cumulative: `identity_fact_total` 23,318 -> `23,322`; usable default 21,963 -> `21,967 / 25,622` eras (`85.73%`), rows 1,033,275,783 -> `1,033,276,145 / 1,034,332,915` (`99.90%`); corroborated 7,812 -> `7,816`; contested unchanged `71 / 1,051`; truly-missing 3,659 / 1,057,132 -> `3,655 / 1,056,770`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue preferred-root issuer curation (batch 4, 18 roots).
  Resolved `64` eras / `552` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_preferred_series`): `NW` 9/95 → National Westminster Bank plc preference shares 702162; `DTLA` 4/86 → Brookfield DTLA Fund Office Trust Investor 1575311; `ADK` 4/58 → Regional Health Properties / AdCare Health 1004724; `LTS` 3/55 → Ladenburg Thalmann 1029730; `TCB` 9/39 → Texas Capital Bancshares 1077428; `HLM` 7/38 → Hillman Companies 1029831; `ARH` 4/33 → Arch Capital Group 947484; `KSU` 7/27 → Kansas City Southern 54480; `CMO` 2/24 → Capstead Mortgage 766701; `HCN` 3/24 → Welltower 766704; `NYCB` 3/22 → New York Community Bancorp 910073; `BML` 2/16 → Bank of America 70858; `TGP` 1/10 → Teekay LNG Partners 1308106; `RF` 1/7 → Regions Financial 1281761; `FHN` 1/6 → First Horizon 36966; `NEE` 1/6 → NextEra Energy 753308; `INN` 1/3 → Summit Hotel Properties 1497645; `AHP` 2/3 → Ashford Hospitality Prime / Braemar 1574085. Priority queue: 1,053 / 14,826 -> `989 / 14,274`.
  Cumulative: `identity_fact_total` 23,254 -> `23,318`; usable default 21,899 -> `21,963 / 25,622` eras (`85.72%`), rows 1,033,275,231 -> `1,033,275,783 / 1,034,332,915` (`99.90%`); corroborated 7,748 -> `7,812`; contested unchanged `71 / 1,051`; truly-missing 3,723 / 1,057,684 -> `3,659 / 1,057,132`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue preferred-root issuer curation (batch 3, 26 roots).
  Resolved `122` eras / `1,189` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_preferred_series`): `TOO` 4/93 → Teekay Offshore Partners 1382298; `SSW` 6/78 → Seaspan 1332639; `CHSP` 7/60 → Chesapeake Lodging Trust 1473078; `OFC` 4/55 → Corporate Office Properties Trust 860546; `SPLP` 5/55 → Steel Partners Holdings 1452857; `EQC` 5/54 → Equity Commonwealth 803649; `NM` 3/53 → Navios Maritime Holdings 1333172; `KFN` 2/52 → KKR Financial Holdings 1386926; `OAKS` 5/52 → Oaktree Strategic Income 1577791; `NRF` 6/51 → NorthStar Realty Finance 1273801; `CBB` 6/50 → Cincinnati Bell 716133; `CHK` 2/49 → Chesapeake Energy 895126; `GGP` 4/48 → GGP Inc. 1496048; `TNP` 23/47 → Tsakos Energy Navigation 1166663; `ENH` 1/46 → Endurance Specialty Holdings 1179755; `CORR` 4/42 → CorEnergy Infrastructure 1347652; `ALR` 3/41 → Alere 1145460; `NILE` 1/34 → Blue Nile 1091171; `CIO` 4/33 → City Office REIT 1593222; `NGLS` 1/30 → Targa Resources Partners 1379661; `NAV` 4/29 → Navistar 808450; `CPE` 7/29 → Callon Petroleum 928022; `SNV` 2/27 → Synovus 18349; `JE` 2/27 → Just Energy 1538789; `GLOG` 4/27 → GasLog Ltd 1534126; `MTL` 7/27 → Mechel 1302362. Priority queue: 1,175 / 16,015 -> `1,053 / 14,826`; remaining preferred roots 31 / 1,209 rows (SCE trust preferreds 452 left by convention).
  Cumulative: `identity_fact_total` 23,132 -> `23,254`; usable default 21,777 -> `21,899 / 25,622` eras (`85.47%`), rows 1,033,274,042 -> `1,033,275,231 / 1,034,332,915` (`99.90%`); corroborated 7,626 -> `7,748`; contested unchanged `71 / 1,051`; truly-missing 3,845 / 1,058,873 -> `3,723 / 1,057,684`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue preferred-root issuer curation (batch 2, 22 roots).
  Resolved `280` eras / `2,775` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_preferred_series`): `STAR` 35/306 → iStar Inc. 1095651; `LHO` 15/242 → LaSalle Hotel Properties 1053532; `PEI` 14/191 → Pennsylvania REIT 77281; `AFSI` 13/162 → AmTrust Financial Services 1365555; `TCO` 13/152 → Taubman Centers 890319; `CYS` 13/145 → CYS Investments 1396446; `RPAI` 9/145 → Retail Properties of America 1222840; `CLNY` 5/132 → Colony Capital/DigitalBridge 1679688; `TCF` 10/131 → TCF Financial 814184; `DS` 24/120 → Drive Shack 1175483; `RAS` 11/117 → RAIT Financial Trust 1045425; `RSO` 15/113 → Resource Capital / ACRES 1332551; `WPG` 11/111 → Washington Prime Group 1594686; `RXN` 4/102 → Rexnord 1439288; `TMK` 13/84 → Torchmark/Globe Life 320335; `DDR` 17/82 → DDR/SITE Centers 894315; `BGE` 9/81 → Baltimore Gas & Electric 9466; `BRG` 21/81 → Bluerock Residential Growth REIT 1442626; `AF` 6/78 → Astoria Financial 910322; `UBP` 17/68 → Urstadt Biddle 1029800; `GST` 3/67 → Gastar Exploration 1431372; `GXP` 2/65 → Great Plains Energy 1143068. Priority queue: 1,455 / 18,790 -> `1,175 / 16,015`.
  Cumulative: `identity_fact_total` 22,852 -> `23,132`; usable default 21,497 -> `21,777 / 25,622` eras (`84.99%`), rows 1,033,271,267 -> `1,033,274,042 / 1,034,332,915` (`99.90%`); corroborated 7,346 -> `7,626`; contested unchanged `71 / 1,051`; truly-missing 4,125 / 1,061,648 -> `3,845 / 1,058,873`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue preferred-root issuer curation (batch 1).
  Resolved `124` eras / `1,768` rows via `validated_priority_efts_ticker` (`sec_submissions_priority_preferred_series`), binding old preferred roots to their issuer CIKs: `CLNS` (38/518) → Colony NorthStar / DigitalBridge Group (1679688; former names/tickers); `PSB` (18/340) → PS Business Parks (866368); `RBS` (14/205) → Royal Bank of Scotland / NatWest Group (844150); `FRC` (15/175) → First Republic Bank (1132979); `DFS` (4/173) → Discover Financial Services (1393612); `HT` (11/165) → Hersha Hospitality Trust (1063344); `ZB` (11/90) → Zions Bancorporation (109380; old ZB preferred series); `ANH` (13/102) → Anworth Mortgage Asset Corp (1047884). Priority queue: 1,579 / 20,558 -> `1,455 / 18,790`; remaining priority preferred roots: 78 -> 70 roots (6,437 rows before).
  Cumulative: `identity_fact_total` 22,728 -> `22,852`; usable default 21,373 -> `21,497 / 25,622` eras (`83.90%`), rows 1,033,269,499 -> `1,033,271,267 / 1,034,332,915` (`99.90%`); corroborated 7,222 -> `7,346`; contested unchanged `71 / 1,051`; truly-missing 4,249 / 1,063,416 -> `4,125 / 1,061,648`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated current-evidence micro-cap, foreign-listed and when-issued ticker validation.
  Resolved `6` eras / `229` rows via `validated_current_evidence_filing_ticker`: `HH#002`/`HH#003` → Hooper Holmes Inc. (741815; NYSE MKT: HH; 2017 merger 8-K; 122 rows); `BCOM#001`/`BCOM#002`/`BCOM#005` → B Communications Ltd. (1402606; Nasdaq: BCOM; 6-K; 53); `XRX##001` → old Xerox Corp. (108772; when-issued `XRX#` Dec 2016, pre-Conduent spin-off 8-K; 54). Remaining current-evidence bucket: 134 / 3,884 -> `128 / 3,655` (dominated by synthetic/test symbols: ZXZZT 2,250 rows, NTEST 603, ZTEST 49; plus unresolved CTY 130, SPYB 69, PUK- 43, T$ 43, PPLC 37).
  Cumulative: `identity_fact_total` 22,722 -> `22,728`; usable default 21,367 -> `21,373 / 25,622` eras (`83.42%`), rows 1,033,269,270 -> `1,033,269,499 / 1,034,332,915` (`99.90%`); corroborated 7,216 -> `7,222`; priority unchanged `1,579 / 20,558`; contested unchanged `71 / 1,051`; truly-missing 4,255 / 1,063,645 -> `4,249 / 1,063,416`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: preferred-series, share-class and warrant validation for remaining current-evidence eras.
  Resolved `46` eras / `276` rows. Payload/style: `LXP-C` eras (6/27) → LXP Industrial Trust LXP-PC (910108) via `validated_preferred_series_style`; share classes `CIG.C` (6/26) → payload `CIG-C` (1157557) and `AKO.A` (8/42) → payload `AKO-A` (925261) via `validated_current_evidence_filing_ticker`. Curated: `DYN+#001` → Dynegy warrants (1379895; 23 rows); `HT-D#002` → Hersha Series D (1063344; 12); `BIOA+#001` → BioAmber warrants (1534287; 35; Dec 2016 424B5); `RC-D#001` → Ready Capital 7.625% Series D (1527590; payload ticker RCD; 13); `AGM-B` eras (9/47) → Farmer Mac Series B preferred (845877); `ZB-H` eras (6/26) → Zions Series H preferred (109380; 2013 424B2); `GAINN` eras (7/25) → Gladstone Investment 6.25% Notes due 2028 (1321741). Remaining current-evidence bucket: 180 / 4,160 -> `134 / 3,884`.
  Cumulative: `identity_fact_total` 22,676 -> `22,722`; usable default 21,321 -> `21,367 / 25,622` eras (`83.39%`), rows 1,033,268,994 -> `1,033,269,270 / 1,034,332,915` (`99.90%`); corroborated 7,170 -> `7,216`; priority unchanged `1,579 / 20,558`; contested unchanged `71 / 1,051`; truly-missing 4,301 / 1,063,921 -> `4,255 / 1,063,645`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: bulk preferred-series style mapping across current-evidence residual preferred eras.
  Resolved `231` eras / `1,930` rows in one pass: `161` eras via `validated_preferred_series_style` (`sec_submissions_preferred_series_style`), matching each era `ROOT-SERIES` to the SEC submissions payload `ROOT-P<series>` ticker for the same issuer (roots include MITT, EPR, GAB, DLNG, CMRE, USB, GUT, GS, GAM, TY, GGN, BCV, MFA, SPG, SB, PSA, CIM, PBI, DSX, PW, GSL, SLG, PMT, HL, GLU, BAC, JPM, CODI, CDR, SCE, AHT, BML). Curated `70` eras via `validated_current_evidence_filing_ticker` for roots whose series are absent from current tickers: `PCG-*` → PG&E Corp first preferred (1004980; 46 eras/161 rows), `C-P`/`C-L` → Citigroup (831001; 8/68), `CMS-B` → Consumers Energy Co. 4.50% Series B (201533; 6/61), `EP-C` → El Paso Energy Capital Trust I 4.75% trust preferred (1051363; 2/78), `NM-G` → Navios Maritime Holdings preferred Series G (1333172; 5/51), `ALL-E` → Allstate (899051; 1/44), `AMT-B` → American Tower (1053507; 2/30). Remaining current-evidence bucket: 411 / 6,090 -> `180 / 4,160`.
  Cumulative: `identity_fact_total` 22,445 -> `22,676`; usable default 21,090 -> `21,321 / 25,622` eras (`83.21%`), rows 1,033,267,064 -> `1,033,268,994 / 1,034,332,915` (`99.90%`); corroborated 6,939 -> `7,170`; priority unchanged `1,579 / 20,558`; contested unchanged `71 / 1,051`; truly-missing 4,532 / 1,065,851 -> `4,301 / 1,063,921`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: preferred-series style mapping and SPAC-unit validation for current-evidence residual eras (batch 3).
  Resolved `9` eras / `623` rows: `4` preferred eras via `validated_preferred_series_style`: `GS-C#001` → Goldman Sachs GS-PC (886982), `PSA-S#001` → Public Storage PSA-PS (1393311), `DSX-B#001` → Diana Shipping DSX-PB (1318885), `SB-C#002` → Safe Bulkers SB-PC (1434754). Curated via `validated_current_evidence_filing_ticker`: `C-C#001`/`C-C#002`/`C-C#003` and `C-L*#001` → Citigroup Inc. preferred depositary shares (831001; redeemed series absent from current submissions tickers; QuantumOnline); `HCAC=#001` → Hennessy Capital Acquisition Corp. III units (1703038; NYSE MKT HCAC.U / HCAC=; IPO June 2017; now NRC Group Holdings). Remaining current-evidence bucket: 420 / 6,713 -> `411 / 6,090`.
  Cumulative: `identity_fact_total` 22,436 -> `22,445`; usable default 21,081 -> `21,090 / 25,622` eras (`82.31%`), rows 1,033,266,441 -> `1,033,267,064 / 1,034,332,915` (`99.90%`); corroborated 6,930 -> `6,939`; priority unchanged `1,579 / 20,558`; contested unchanged `71 / 1,051`; truly-missing 4,541 / 1,066,474 -> `4,532 / 1,065,851`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated debt, rights, spin-off and small-cap ticker validation for priority and current-evidence leftovers.
  Priority: resolved `9` eras / `1,408` rows (`sec_submissions_curated_ticker_priority`): `RIF^#001` → RMR Real Estate Income Fund subscription rights (1452477; now Seven Hills Realty Trust; 497ad); `CTX*#001`/`CTU*#001`/`CTU#001` → Qwest Corp notes CTX/CTU (68622; CIK not 1001807); `VSNTV#001` → Versant Media Group when-issued, Comcast spin-off (2067876; Nasdaq ECA2025-683); `SMTA##001` → Spirit MTA REIT, Spirit Realty spin-off (1722992; now SMTA Liquidating Trust); `RJD*#001` → Raymond James Financial subordinated notes (720005); `GEH*#001`/`GEB*#001` → General Electric Capital Corp notes, General Electric Co. filer/guarantor (40545). Current-evidence: `CTW*#001` → Qwest Corp 7.50% Notes due 2051 (68622; 66 rows) via `validated_current_evidence_filing_ticker`. SCE Trust IV has no separate SEC CIK (filings under Southern California Edison 92103), so `SCE-J#001` stays unassigned by trust convention. Remaining priority no-snapshot: 50 / 4,607 -> `41 / 3,199`; current-evidence bucket: 421 / 6,779 -> `420 / 6,713`.
  Cumulative: `identity_fact_total` 22,426 -> `22,436`; usable default 21,071 -> `21,081 / 25,622` eras (`82.28%`), rows 1,033,264,967 -> `1,033,266,441 / 1,034,332,915` (`99.90%`); corroborated 6,920 -> `6,930`; priority queue 1,588 / 21,966 -> `1,579 / 20,558`; contested unchanged `71 / 1,051`; truly-missing 4,551 / 1,067,948 -> `4,541 / 1,066,474`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated issuer/security validation for high-row priority small-cap, warrant, debt and ETF leftovers.
  Resolved `11` eras / `2,186` rows via curated issuer/security evidence (`sec_submissions_curated_ticker_priority`; status `validated_priority_efts_ticker`): `LEI#001` → Lucas Energy, Inc. (1309082; renamed Camber Energy Jan 2017); `VSR#001` → Versar, Inc. (803647; NYSE delisted 2017, OTC VSRI); `INZ#001` → ING Groep N.V. 7.20% ING Perpetual Debt Securities (1039765); `ELU#001` → Entergy Louisiana, LLC First Mortgage Bond (1348952); `CJNK#001` → SPDR Series Trust / SPDR ICE BofAML Crossover Corporate Bond ETF (1064642; 497K); `SRSC#003` → Sears Canada Inc. (1550910); `CNTF#002` → China TechFaith Wireless Communication Technology Ltd. (1316317); `FMCIW#001` → Forum Merger Corporation warrants, now ConvergeOne (1697152; 8-K); `HRMNW#004` → Harmony Merger Corp. warrants, now NextDecade (1612720; Nasdaq ETA 2017-169); `VREXV#001` → Varex Imaging when-issued, Varian spin-off (1681622; Nasdaq ETA 2017-12); `YDIV#009` → First Trust Exchange-Traded Fund VI International Multi-Asset Diversified Income Index Fund (1552740). Remaining priority no-snapshot: 50 eras / `4,607` rows.
  Cumulative: `identity_fact_total` 22,415 -> `22,426`; usable default 21,060 -> `21,071 / 25,622` eras (`82.24%`), rows 1,033,262,781 -> `1,033,264,967 / 1,034,332,915` (`99.90%`); corroborated 6,909 -> `6,920`; priority queue 1,599 / 24,152 -> `1,588 / 21,966`; contested unchanged `71 / 1,051`; current-evidence bucket unchanged `421 / 6,779`; truly-missing 4,562 / 1,070,134 -> `4,551 / 1,067,948`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated preferred/warrant series validation for remaining current-evidence residual eras.
  Resolved `7` eras / `893` rows via `validated_current_evidence_filing_ticker` (`sec_submissions_current_evidence_filing_ticker`): `SHO-E#001`/`SHO-E#002` → Sunstone Hotel Investors Series E preferred (1295810; 424B5); `HT-D#001` → Hersha Hospitality Trust 6.50% Series D preferred (1063344; 424B5); `BAC-C#001` → Bank of America 6.20% Series CC depositary shares (70858; note series CC, not C); `AMT-B#003` → American Tower 5.50% Mandatory Convertible Series B depositary shares (1053507); `DYN+#003` → Dynegy Inc. warrants (1379895; merger 8-K); `KCAC+#003` → Kensington Capital Acquisition Corp. IV Class 1 warrants (1899287; 10-Q). Remaining current-evidence bucket: 428 / 7,672 -> `421 / 6,779`.
  Cumulative: `identity_fact_total` 22,408 -> `22,415`; usable default 21,053 -> `21,060 / 25,622` eras (`82.19%`), rows 1,033,261,888 -> `1,033,262,781 / 1,034,332,915` (`99.90%`); corroborated 6,902 -> `6,909`; priority unchanged `1,599 / 24,152`; contested unchanged `71 / 1,051`; truly-missing 4,569 / 1,071,027 -> `4,562 / 1,070,134`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated preferred-series validation for high-row priority leftovers (Alta/Atlas, First Republic, REIT/finance preferreds).
  Scope: 71 priority manual no-snapshot eras / `9,217` rows (plus `ALR-B#003` from the 7-era manual-issuer leftover). Resolved `10` eras / `2,424` rows via curated preferred-issuer/series evidence (`sec_submissions_curated_preferred_priority`; status `validated_priority_efts_ticker`): `ATCO-G#001`/`ATCO-E#001` → Atlas Corp. 8.20% Series G / 8.25% Series E preferred (1794846; **not ATCO Ltd**; redeemed 2021-07-01; 1,342 rows); `FRC-D#001`/`FRC-C#001` → First Republic Bank Series D/C preferred (1132979; not First Republic Preferred Capital Corp 1143834); `GXP-B#001` → Great Plains Energy 7.00% Series B mandatory convertible preferred (1143068); `HCN-J*#001` → Welltower Inc. Series J preferred (766704; former HCN); `AGN-A#001` → AGNC Investment Corp. / American Capital Agency Series A preferred (1423689); `CFC-B#001` → Countrywide Capital V 7.00% Capital Securities (1162717); `ALR-B#002`/`ALR-B#003` → Alere Inc. Series B convertible preferred (1145460). Remaining priority no-snapshot: 61 eras / `6,793` rows.
  Cumulative: `identity_fact_total` 22,398 -> `22,408`; usable default 21,043 -> `21,053 / 25,622` eras (`82.17%`), rows 1,033,259,464 -> `1,033,261,888 / 1,034,332,915` (`99.90%`); corroborated 6,892 -> `6,902`; priority queue 1,609 / 26,576 -> `1,599 / 24,152`; contested unchanged `71 / 1,051`; current-evidence bucket unchanged `428 / 7,672`; truly-missing 4,579 / 1,073,451 -> `4,569 / 1,071,027`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: preferred-series ticker style mapping and fund filing ticker validation for current-evidence residual eras.
  Scope: 425 residual no-snapshot eras / `8,669` rows. Resolved `21` eras / `4,005` rows: `20` preferred eras / `3,655` rows via `validated_preferred_series_style` (`sec_submissions_preferred_series_style`) mapping the 2016-17 hyphen style to the SEC submissions payload's current `-P<series>` ticker for the same parent issuer: `AXS-E#001` → AXIS Capital AXS-PE (1214816), `JPM-D#002` → JPMorgan Chase JPM-PD (19617), `MS-A#001` → Morgan Stanley MS-PA (895421), `STT-G#001` → State Street STT-PG (93751), `BAC-E#001` → Bank of America BAC-PE (70858), `CIM-A#001` → Chimera CIM-PA (1409493), `SLG-I#001` → SL Green SLG-PI (1040971), `BML-J#001`/`BML-H#001` → Bank of America BML-PJ/BML-PH, `PBI-B#002`/`PBI-B#004` → Pitney Bowes PBI-PB (78814), `CMRE-C#001` → Costamare CMRE-PC (1503584), `CODI-A#001` → Compass Diversified CODI-PA (1345126), `PMT-B#001` → PennyMac PMT-PB (1464423), `CDR-B#003` → Cedar Realty CDR-PB (761648), `AHT-G#001`/`AHT-F#001` → Ashford Hospitality AHT-PG/AHT-PF (1232582), `AHL-D#001`/`AHL-D#002` → Aspen Insurance AHL-PD (1267395); curated `ALL-E#001` → Allstate Corp (899051; preferred Series E redeemed 2019). `KBWR#001` → PowerShares Exchange-Traded Fund Trust II (1378872; 497K cover KBWR) via `validated_current_evidence_filing_ticker` (`sec_submissions_current_evidence_filing_ticker`).
  Remaining current-evidence residual: 404 eras / `4,664` rows (top: `SHO-E#001`/`SHO-E#002`, `BAC-C#001`, `DYN+#003`, `AMT-B#003`, `CTY#001`, `HT-D#001`, `C-L*#001`, `KCAC+#003`, `HH#002`, `CTW*#001`).
  Cumulative: `identity_fact_total` 22,377 -> `22,398`; usable default 21,022 -> `21,043 / 25,622` eras (`82.13%`), rows 1,033,255,459 -> `1,033,259,464 / 1,034,332,915` (`99.90%`); corroborated 6,871 -> `6,892`; priority unchanged `1,609 / 26,576`; contested unchanged `71 / 1,051`; current-evidence bucket 449 / 11,677 -> `428 / 7,672`; truly-missing 4,600 / 1,077,456 -> `4,579 / 1,073,451`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated ticker validation for high-row priority no-snapshot leftovers (funds, spin-off when-issued, delisted issuers).
  Scope: 84 remaining priority manual no-snapshot eras / `14,631` rows. Resolved `13` eras / `5,414` rows via curated filing/issuer-notice evidence (`sec_submissions_curated_ticker_priority`; status `validated_priority_efts_ticker`): `DRAG#001` → Roundhill ETF Trust / Roundhill China Dragons ETF (1976517; 497K cover states Cboe DRAG); `GLBKV#001` → GCI Liberty, Inc. / Liberty Capital Corp/NV (2057463; Nasdaq ECA #2025-338 states when-issued Series C ticker GLBKV, becomes GLIBK); `IMN#001` → Imation Corp. / GlassBridge Enterprises (1014111); `NHF-A#001` → NexPoint Strategic Opportunities Fund / NexPoint Diversified Real Estate Trust (1356115; preferred listing); `MHG#001` → Marine Harvest ASA (1578526); `FIPWV#001` → FTAI Infrastructure Inc. (1899883; parent FTAI release states when-issued FIPWV); `STV#001` → China Digital TV Holding Co., Ltd. (1405503); `ILLM#001` → illumin Holdings / AcuityAds (1861233; ticker change exhibit); `CHX##001` → ChampionX Corp. (1723089); `DW#001` → Drew Industries / LCI Industries (763744); `WBDWV#001` → Warner Bros. Discovery, Inc. (1437107; AT&T 8-K describes WBDWV when-issued); `EXCU#001` → Exelon Corp (1109357; convertible unit); `IEQ#001` → Lazard Active ETF Trust (2051630; N-1A lists IEQ). Remaining priority no-snapshot: 71 eras / `9,217` rows.
  Cumulative: `identity_fact_total` 22,364 -> `22,377`; usable default 21,009 -> `21,022 / 25,622` eras (`82.05%`), rows 1,033,250,045 -> `1,033,255,459 / 1,034,332,915` (`99.90%`); corroborated 6,858 -> `6,871`; priority queue 1,622 / 31,990 -> `1,609 / 26,576`; contested unchanged `71 / 1,051`; current-evidence bucket unchanged `449 / 11,677`; truly-missing 4,613 / 1,082,870 -> `4,600 / 1,077,456`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: current-evidence residual SEC submissions payload ticker validation (preferreds, ETNs, spin-off when-issued symbols).
  Scope: 612 residual no-snapshot eras / `12,357` rows. Resolved `187` eras / `3,688` rows via `validated_current_evidence_submissions_ticker` (`sec_submissions_current_evidence_ticker`): strict base-symbol match in SEC submissions payload tickers (exact match after stripping only `+`/`#`/`=`/`*`/`^` when-issued suffixes; **do not** strip a hyphen), first filing <= era end, and issuer-name token agreement with the IEX/triage issuer. Resolved includes `PRH#001` → Prudential Financial (1137774), `CHSCO#001`/`CHSCP#001`/`CHSCP#002` → CHS Inc. (823277), `AGNCP#001` → AGNC Investment Corp. (1423689), `HOVNP#001`, `WHLRD#004`/`WHLRP#002`, `MHLA#001`, `HBANP#005`, `BPOPM#003`, `TVE#001`, and spin-off when-issued `BEPC##001`, `VTS##001`, `CXT##001`, `CURB##001`, `TIMB##001`, `SEG##001`, `VNT##001`, `PRG##001`, `MGR*#001`. Curated: `DFNS=#001` → LGL Systems Acquisition Corp. / IronNet (1777946; same issuer as `DFNS+`, triage candidate T3 Defense only began using DFNS in 2026).
  Guard: hyphen is significant — rejected `ALL-E#001` (Allegion ALLE), `MS-A#001` (MSA Safety), `SHO-E#001`/`SHO-E#002` (Shoe Carnival), `C-C#001`/`C-C#003` (Chemours), `C-L*#001` (Colgate), `HT-D#001` (John Hancock fund). Remaining current-evidence residual: 425 eras / `8,669` rows (top preferreds with no payload candidate: `AXS-E#001`, `JPM-D#002`, `KBWR#001`, `STT-G#001`, `BAC-E#001`, `CIM-A#001`, `AHT-G#001`, `SLG-I#001`, `BML-J#001`).
  Cumulative: `identity_fact_total` 22,177 -> `22,364`; usable default 20,822 -> `21,009 / 25,622` eras (`82.00%`), rows 1,033,246,357 -> `1,033,250,045 / 1,034,332,915` (`99.90%`); corroborated 6,671 -> `6,858`; contested unchanged `71 / 1,051`; priority unchanged `1,622 / 31,990`; current-evidence bucket 636 / 15,365 -> `449 / 11,677`; truly-missing 4,800 / 1,086,558 -> `4,613 / 1,082,870`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: contested OpenFIGI no-snapshot adjudication via SEC submissions payload ticker + issuer-name agreement.
  Scope: 204 contested eras / `24,342` rows. Resolved `133` eras / `23,291` rows via new status `validated_contested_submissions_ticker` (`evidence_method=sec_submissions_contested_ticker`): SEC submissions payload tickers include the era symbol (exact or normalized dash/dot variant), candidate first filing <= era end, and the SEC issuer name (or a former name) shares tokens with the OpenFIGI/canonical issuer. Largest: `UHALB#001` → U-Haul Holding Co /NV/ (4457; ticker UHAL-B; former AMERCO), `PSIX#001` → Power Solutions International (1137091), `BITA#002` → iShares Bitcoin Premium Income ETF (2089969), and numerous closed-end funds/ETFs whose SEC payload tickers matched. Curated exception: `ACAT#001` → Arctic Cat Inc. (719866; EDGAR company lookup; contested candidate 1781726 NP Life Sciences first filing is after the era) — 3,369 rows.
  Rejected no-name-overlap rows (71 eras / `1,051` rows remain manual): e.g., `GLDI#001`/`GLDI#002`/`GLDI#003` (OpenFIGI UBS ETN vs SEC Credit Suisse), `DGZ#001`/`DGZ#002`/`DGZ#003` (product ETN vs Deutsche Bank), `BNJ#001`/`BNJ#002`/`BNJ#003` (OpenFIGI BlackRock NJ Muni vs SEC Brookfield), `RCD#001`/`RCD#002`/`RCD#003`/`RCD#004`/`RCD#005` (OpenFIGI Invesco S&P 500 Equal Weight vs SEC Ready Capital), `OPP#001` (abbreviated fund name), `WTID`/`WTIU`/`GRN`/`DULL`/`TAPR`/`OILD` ETN rows, `USOI#001`. Import guard updated: `validated_contested_submissions_ticker` is accepted and flagged `contested_submissions_ticker_validated`.
  Cumulative: `identity_fact_total` 22,044 -> `22,177`; usable default 20,689 -> `20,822 / 25,622` eras (`81.27%`), rows 1,033,223,066 -> `1,033,246,357 / 1,034,332,915` (`99.89%`); corroborated 6,538 -> `6,671`; contested 204 / 24,342 -> `71 / 1,051`; priority unchanged `1,622 / 31,990`; remaining current-evidence bucket unchanged `636 / 15,365`; truly-missing 4,933 / 1,109,849 -> `4,800 / 1,086,558`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated ticker validation for high-row current-evidence residual no-snapshot SPAC/unit/warrant/preferred eras.
  Scope: top 12 residual eras / `29,255` rows; resolved all `12` / `29,255` rows via audited SEC filing covers/exhibits and parent spin-off exhibits (`sec_submissions_efts_ticker_priority`): `GIG#001` → GigPeak, Inc. (1432150; NYSE MKT GIG; not GigCapital); `DFNS+#001` → LGL Systems Acquisition Corp. / IronNet, Inc. (1777946; Nasdaq DFNSU units/DFNS+ warrants; triage candidate T3 Defense was wrong); `FUSE+#001`/`FUSE=#001` → Fusion Acquisition Corp. / MoneyLion Inc. (1807846; NYSE FUSE.U); `KCAC=#002`/`KCAC+#002` → Kensington Capital Acquisition Corp. II (1841304); `KCAC+#001` → Kensington Capital Acquisition Corp. / QuantumScape Corp. (1811414); `HYLN+#001` → Hyliion Holdings Corp. (1759631); `ACIC+#001`/`ACIC=#001` → Atlas Crest Investment Corp. / Archer Aviation Inc. (1824502; NYSE ACIC.U); `CARR##001` → Carrier Global Corp. (1783180; UTX when-issued exhibit); `OTIS##001` → Otis Worldwide Corp. (1781335).
  Cumulative: `identity_fact_total` 22,032 -> `22,044`; usable default 20,677 -> `20,689 / 25,622` eras (`80.75%`), rows 1,033,193,811 -> `1,033,223,066 / 1,034,332,915` (`99.89%`); corroborated 6,526 -> `6,538`; priority queue unchanged `1,622 / 31,990`; contested unchanged `204 / 24,342`; remaining current-evidence bucket 648 / 44,620 -> `636 / 15,365`; truly-missing 4,945 / 1,139,104 -> `4,933 / 1,109,849`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: curated SEC filing/exhibit ticker validation for 13 additional no-snapshot priority eras.
  Scope: 14 high-row manual eras / `16,478` rows; resolved `13` eras / `15,136` rows via audited SEC filing covers/exhibits and issuer/spinoff announcements (`sec_submissions_efts_ticker_priority`): `SOLSV#001` → Solstice Advanced Materials Inc. (2064953; Honeywell 8-K exhibit states when-issued `SOLSV`); `CBR#001` → Ciber Inc. / CMTSU Liquidation, Inc. (918581; NYSE CBR); `EMG#001` → Emergent Capital, Inc. (1494448; NYSE EMG); `CAP=#001`/`CAP+#001` → Capitol Investment Corp. V / Doma Holdings (1722438; NYSE CAP.U); `RCF=#001` → RCF Acquisition Corp. / Perception Capital Corp. IV (1870143; NYSE RCFA/RCFA.U units); `AAPGV#001` → Ascentage Pharma Group International ADR (2051116); `BIVVV#001` → Bioverativ Inc. (1681689; when-issued BIVVV); `APY##001` → Apergy Corp. / ChampionX Corp. (1723089); `SZC^#002` → Cushing Renaissance Fund (1506488; SZC/NXG); `PLM^#002` → PolyMet Mining Corp. (866028); `TGD#001` → Timmins Gold Corp. / Alio Gold Inc. (1502154; NYSE MKT TGD); `SNDKV#001` → Sandisk Corp. (2023554; 8-K states when-issued `SNDKV`). Left manual: `ATCO-G#001`/`ATCO-E#001` (1,342 rows; preferred classes not tied to an SEC ticker record).
  Cumulative: `identity_fact_total` 22,019 -> `22,032`; usable default 20,664 -> `20,677 / 25,622` eras (`80.70%`), rows 1,033,178,675 -> `1,033,193,811 / 1,034,332,915` (`99.89%`); corroborated 6,513 -> `6,526`; priority queue 1,635 / 47,126 -> `1,622 / 31,990`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `648 / 44,620`; truly-missing 4,958 / 1,154,240 -> `4,945 / 1,139,104`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: audited issuer-exhibit ticker mentions for remaining no-snapshot priority eras.
  Scope: top remaining no-snapshot priority eras; primary-form EFTS filtered out press-release exhibits (`EX-99.*`) that explicitly state the issuer's exchange/ticker. Date-bounded EFTS plus document-text audit resolved `10` eras / `13,531` rows via `sec_submissions_efts_ticker_priority` (`selection_basis=efts_ticker_mention_audited`): `HVBT#001` → HIVE Blockchain Technologies / HIVE Digital Technologies (1720424; 6-K exhibit says "NASDAQ: HVBT"); `HGG#001` → hhgregg, Inc. (1396279; "NYSE: HGG"); `WCST#001` → Wecast Network / Ideanomics (837852; announcement of new ticker "WCST"); `OIBR^#001` → OI S.A. (1160846; OIBR US$); `ENIA^#001` → Enel Americas S.A. (912505; "NYSE: ENIA"); `RICE+#001`/`RICE=#001` → Rice Acquisition Corp. / Archaea Energy (1823766; XBRL mentions `RICE:Warrants` and RICE units); `BSN+#001`/`BSN=#001` → Broadstone Acquisition Corp. (1815805; "NYSE: BSN, BSN-UN and BSN-WT"); `TGNA##001` → TEGNA Inc. (39899; "NYSE: TGNA").
  Cumulative: `identity_fact_total` 22,009 -> `22,019`; usable default 20,654 -> `20,664 / 25,622` eras (`80.65%`), rows 1,033,165,144 -> `1,033,178,675 / 1,034,332,915` (`99.89%`); corroborated 6,503 -> `6,513`; priority queue 1,645 / 60,657 -> `1,635 / 47,126`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `648 / 44,620`; truly-missing 4,968 / 1,167,771 -> `4,958 / 1,154,240`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: date-bounded EFTS ticker pass over remaining no-snapshot priority eras.
  Scope: 133 eras / `73,742` rows remaining after the unbounded ticker pass. Added Microsoft/EFTS `dateRange=custom` surrounding the era (`first_day - 90` to `last_day + 90`) with combined `forms=8-K,424B3,20-F,6-K,10-K`, CIK aggregation, `hits >= 2` and `2x` dominance. Result: raw `34` eras / `32,415` rows; after audit rejected 9 ticker-word/adjacent-issuer false positives (`BSN=#001`→LendingClub, `DW#001`→LendingClub, `LEI#001`→GSK legal-entity identifier, `CHX##001`→Allstate, `RIF^#001`→CAF, `CTU*#001`→Vodafone, `ALN#001`→Akoustis, `C+A#001`→America First, `SBNA#002`→Banco Santander), and added `NBA=#001` (New Beginnings Acquisition Corp / Airspan, CIK 1823882; date-bounded hits 4 vs 2) from the manual complement. Final `26` eras / `30,444` rows validated via `sec_submissions_efts_ticker_priority`.
  Bindings: `LFL#001` → LATAM Airlines Group S.A. (1047716); `ATAC=#001`/`ATAC+#001` → Blue Owl Capital / Altimar Acquisition (1823945); `SPP#001` → Evolve Transition Infrastructure / Sanchez Production Partners (1362705); `SBGL^#001`/`SBGL^##001` → Sibanye Gold Ltd (1561694); `DM+#001` → Desktop Metal (1754820); `NSH+#001`/`NSH=#002` → Spire Global / NavSight Holdings (1816017); `PDAC+#001`/`PDAC=#001` → Peridot Acquisition Corp (1821317); `PACE+#001`/`PACE=#001` → Nerdy / TPG Pace Tech Opportunities (1819404); `OBSV#001` → ObsEva SA (1685316); `NTCO##001` → Natura & Co Holding S.A. (1776967); `ADF#001`/`ADF=#002`/`ADF+#001` → Hagerty / Aldel Financial (1840776); `NGA=#001` → Northern Genesis Acquisition Corp (1815495); `VAPEW#001` → BNB Standard Corp / CEA Industries (1482541); `INXB#001` → Inhibrx Biosciences (2007919); `NBA+#001`/`NBA=#001` → New Beginnings Acquisition Corp / Airspan (1823882); `SRC##001` → SRC Energy (1413507); `BIOP#001` → Riot Platforms / Bioptix (1167419); `MTBCP#004` → CareCloud / Medical Transcription Billing (1582982).
  Cumulative: `identity_fact_total` 21,983 -> `22,009`; usable default 20,628 -> `20,654 / 25,622` eras (`80.61%`), rows 1,033,134,700 -> `1,033,165,144 / 1,034,332,915` (`99.89%`); corroborated 6,477 -> `6,503`; priority queue 1,671 / 91,101 -> `1,645 / 60,657`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `648 / 44,620`; truly-missing 4,994 / 1,198,215 -> `4,968 / 1,167,771`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: EDGAR company-name issuer lookups for priority-manual and current-evidence-residual no-SEC-issuer rows.
  Priority manual scope (25 eras / `12,736` rows remaining after batch 3 EFTS issuer pass): resolved `18` eras / `12,157` rows via `sec_submissions_edgar_company_search` (status `validated_priority_efts_issuer`). Bindings: `DKT#001`/`DKT*#001` → Deutsche Bank Contingent Capital Trust V (1433609); `DTLA-#005` → Brookfield DTLA Fund Office Trust Investor Inc. (1575311); `KTP#001` → Structured Products Corp. CorTS Trust for J.C. Penney Debentures (1283602); `POL+#001` → Polished.com Inc. (1810140); `DAG#007` → Deutsche Bank AG (1159508); `ACIM#001` → SPDR Index Shares Funds (1168164); `PXMV#002`/`RTM#002` → Invesco Exchange-Traded Fund Trust (1209466); `ONEK#003` → SPDR Series Trust (1064642); `FINU#002` → ProShares Trust (1174610); `AYT#001` → Barclays Bank PLC (312070); `HSPX#002` → Horizons ETF Trust I (1551030); `YMLP#001` → VanEck ETF Trust (1137360); `PSB-V#007` → PS Business Parks, Inc. (866368); `DWIN#002` → PowerShares Exchange-Traded Fund Trust II (1378872); `AFC#001` → Allied Capital Corp (3906); `GDVD#002` → Principal Exchange-Traded Funds (1572661). Left manual: `YDIV#009` (First Trust fund trust not verified), `ALR-B#002`/`ALR-B#003` (Alere CIK not resolved via EDGAR search), `JSYN#005`/`JSYNW#004` (Jensyn Acquisition CIK not resolved), `DVP#002`, `NW-C#005` → 7 eras / 579 rows.
  Current-evidence residual no-SEC-issuer scope (31 eras / `10,654` rows): resolved `7` eras / `7,646` rows via same method: `CIG.C#008` → Companhia Energetica de Minas Gerais (1157557); `AKO.A#009` → Andina Bottling Co Inc / Embotelladora Andina (925261); `PFH#003`/`PFH#001` → CABCO Trust for J.C. Penney Debentures (1269980); `EP-C#002`/`EP-C#004` → El Paso Corp/DE (1066107); `FTW#006` → First Trust Exchange-Traded AlphaDEX Fund II (1510337). `24` eras / `3,008` rows remain manual (mostly NASDAQ/NYSE test stocks, `SPYB`, `PPLC`, `ZYN`).
  Cumulative: `identity_fact_total` 21,958 -> `21,983`; usable default 20,603 -> `20,628 / 25,622` eras (`80.51%`), rows 1,033,114,897 -> `1,033,134,700 / 1,034,332,915` (`99.88%`); corroborated 6,452 -> `6,477`; priority queue 1,689 / 103,258 -> `1,671 / 91,101`; contested unchanged `204 / 24,342`; remaining current-evidence bucket 655 / 52,266 -> `648 / 44,620`; truly-missing 5,019 / 1,218,018 -> `4,994 / 1,198,215`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority batch 4 snapshot lookup + EFTS ticker fallback refinement (151 no-snapshot eras).
  Batch 4 snapshot scope: top 1,000 remaining priority eras / `123,960` rows; `99` eras / `2,080` rows validated via `sec_submissions_symdir_priority_lookup` (in-era and bounded adjacent snapshots), including preferreds/notes `KODK+A#004` → Eastman Kodak (31235); `PBB#004` → Prospect Capital (1287032); `AEK*#001` → Aegon Ltd (769218); `DTQ#006` → DTE Energy (936340); `SLMAP#002` → SLM Corp (1032033); `ISP*#001` → ING Groep (1039765); `KMPA#002` → Kemper (860748); `LBYAV#002` → Liberty Global (1570585); `FORD#005` → Forward Industries (38264); `BPOPN#003` → Popular (763901); `JW.B#003` → John Wiley & Sons (107140); `OSBCP#001` → Old Second Bancorp (357173); `AOUTV#001` → American Outdoor Brands (1808997); `TNP-B#012` → Tsakos Energy Navigation (1166663); `CCV*#001` → Comcast (1166691); `MFINL#002` → Medallion Financial (1000209); `BGCA#008`/`BGCA#007` → BGC Group (1094831); `SBLKL#004` → Star Bulk Carriers (1386716); `HBANN#007` → Huntington Bancshares (49196); `SGZA#003` → Selective Insurance (230557); `IRDMB#006` → Iridium Communications (1418819); `WMW#002` → Deutsche Bank AG (1159508); `PSA-C#005` → Public Storage (1393311).
  Ticker EFTS refinement: re-ran the 151 remaining no-snapshot eras / `94,308` rows with aggregated-by-CIK hits, a single combined primary-form query (`8-K,424B3,20-F,6-K,10-K`), fall-through across forms, in-era dominance (`inwin >= 2` and `>= 2x` runner-up) and `^`/`*` symbol stripping. `20` eras / `20,827` rows initially matched; rejected `SMTA##001` (Spirit Realty Capital vs Spirit MTA REIT) and `GEH*#001` (Midway Gold) after audit, auto-rejected `NBA+#001`/`NBA=#001` (MSG Knickerbockers/MSG Sports, not New Beginnings Acquisition); final `18` eras / `20,566` rows validated via `sec_submissions_efts_ticker_priority`: `GSAH+#002`/`GSAH=#002` → Mirion Technologies / GS Acquisition Holdings II (1809987); `FSR+#001` → Fisker (1720990); `NTT#001` → Nippon Telegraph & Telephone (769594); `AONE=#001`/`AONE+#001` → Markforged (1816613); `STPK=#001` → STEM (1758766); `CBAH+#001`/`CBAH=#001` → Altus Power (1828723); `MFGP##001` → Micro Focus International (1359711); `PANA=#001`/`PANA+#001` → Nuvation Bio / Panacea Acquisition (1811063); `RBS-S*#001` → NatWest Group / former Royal Bank of Scotland (844150); `ETRN##001` → Equitrans Midstream (1747009); `OPXAW#003` → Acer Therapeutics / Opexa (1069308); `KLRE#003` → Rosehill Resources / KLR Energy (1659122); `SPHAR#001`/`SPHAU#001` → Pantages Capital Acquisition / Shepherd Ave Capital (2030829).
  Cumulative: `identity_fact_total` 21,841 -> `21,958`; usable default 20,486 -> `20,603 / 25,622` eras (`80.41%`), rows 1,033,092,251 -> `1,033,114,897 / 1,034,332,915` (`99.88%`); corroborated 6,335 -> `6,452`; priority queue 1,806 -> `1,689 / 103,258`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing 5,136 / 1,240,664 -> `5,019 / 1,218,018`. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue EFTS issuer-name pass for no-SEC-issuer snapshots (batch 3).
  Scope: `91` eras / `51,620` rows left manual after priority snapshot batch 3 (`89` no-SEC-issuer / `50,803` + `2` multiple / `817`). EFTS product-name matching yielded `37` eras / `4,382` rows; targeted in-era snapshot issuer-name queries resolved the large preferred/ADR/fund names (not present in `company_tickers.json`, which supplied the prior name index): `29` targeted eras / `34,502` rows, with 5 efts-product false positives rejected/overridden. Combined: `66` eras / `38,884` rows validated via `sec_submissions_efts_priority_issuer`; `25` eras / `12,736` rows remain manual.
  Bindings: `AESC#001` → AES Corp (874761); `ITR#001` → SPDR Series Trust (1064642); `CLY#001` → iShares Trust (1100663); `GFA#001` → Gafisa S.A. (1389207); `AEH#001`/`AEB#001`/`AEH*#001`/`AED*#001` → Aegon Ltd / former Aegon NV (769218); `ISF#002`/`ISF*#001`/`ISF#001` → ING Groep NV (1039765); `CNCO#001` → Cencosud S.A. (1544856); `ARNC-B#001`/`ARNC-#007` → Howmet Aerospace / former Arconic Inc. (4281); `SOL#001` → Emeren Group / former ReneSola (1417892); `ZB-G#004`/`ZB-A#007` → Zions Bancorporation N.A. (109380); `PEK#003` → VanEck ETF Trust (1137360); `UCI#006`/`UCI#005` → UBS AG (1114446); `WDTI#001` → WisdomTree Trust (1350487); `CBS.A#008`/`CBS.A#006` → Paramount Global / former CBS Corp (813828); `GDV-G#005` → Gabelli Dividend & Income Trust (1260729); `FINU#001`/`FINU#002`/`FINU#003` → ProShares Trust (1174610); `MTK#001` → SPDR Series Trust (1064642); `VCO#005`/`VCO#003` → Concha y Toro Winery (930543); plus EFTS product-name bindings `GBUY#001` → Goldman Sachs ETF Trust (1479026); `DVEM#009` → WisdomTree Trust (1350487); `CBND#007` → SPDR Series Trust (1064642); `OEUR#002` → OSI ETF Trust (1672826); `TTFS#007` → AdvisorShares Trust (1408970); `KEM#002` → Krane Shares Trust (1547576); `CLNR#001` → NYLIM ETF Trust (1415995); `OLEM#004` → Barclays Bank PLC (312070); `MPCT#008` → iShares Trust (1100663); `PXUS#002` → Principal Exchange-Traded Funds (1572661); `EPRE#001` → First Trust Exchange-Traded Fund VIII (1667919); `THRK#004` → SPDR Series Trust (1064642); `XFIX#001` → RBB Fund (831114); `PXMV#006` → Invesco Exchange-Traded Fund Trust (1209466); `RTM#003` → Invesco Exchange-Traded Fund Trust (1209466); `QINC#008` → First Trust Exchange-Traded Fund VI (1552740); `EQUL#001` → NYLIM ETF Trust (1415995); `REC#001` → Emles Trust (1755351); `PXLV#006` → Invesco Exchange-Traded Fund Trust (1209466); `FONE#008` → First Trust Exchange-Traded Fund II (1364608); `ROGS#008` → Lattice Strategies Trust (1605803); `VR#002` → Global X Funds (1432353); `FOMO#001` → Collaborative Investment Series Trust (1719812); `TLTM#001` → Investment Managers Series Trust II (1587982); `ADRA#005` → Invesco BLDRS Index Funds Trust (1169717); `TAXR#001` → Listed Funds Trust (1683471); `BJO#001` → Barclays Bank PLC (312070); `PIY#003` → Merrill Lynch Depositor PreferredPlus Trust (1157987); `EQWM#005` → Invesco Exchange-Traded Fund Trust (1209466); `HYXE#002` → iShares Trust (1100663); `CETF#001` → DriveWealth ETF Trust (1954014); `UGCE#001` → Uncommon Investment Funds Trust (1785243); `FIVR#001` → Strategy Shares (1506213); `HYIH#002` → DBX ETF Trust (1503123); `DYY#007` → Deutsche Bank AG (1159508); `REC` etc.
  Pre-import rejections: `DAG#007` (Swedish Export Credit Corp vs Deutsche Bank), `YDIV#009` (Stone Ridge Trust V vs First Trust), `ONEK#003` (PIMCO vs SPDR), `GDVD#002` (Principal Variable Contracts vs Principal Exchange-Traded Funds); `FINU#002` overridden from Virtu KCG to ProShares Trust; `DTLA-#005` left manual (EFTS only matched MPG Office Trust/Maguire, not Brookfield DTLA); `DKT#001`/`DKT*#001` (Deutsche Bank Contingent Capital Trust V), `KTP#001` (CorTS 7.625 preferred), `POL+#001` (Polished Inc. warrants), and 21 smaller rows remain manual.
  Cumulative: `identity_fact_total` 21,775 -> `21,841`; usable default 20,420 -> `20,486 / 25,622` eras (`79.95%`), trade rows `1,033,053,367` -> `1,033,092,251 / 1,034,332,915` (`99.88%`); corroborated `6,269` -> `6,335`; priority queue 1,872 -> `1,806 / 125,904`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,202 / 1,279,548` -> `5,136 / 1,240,664` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue EFTS ticker pass for no-snapshot eras.
  Scope: the `298` no-snapshot eras / `341,447` rows from priority snapshot batch 3. Queried EFTS for the base ticker on primary filing documents only (`8-K`, `424B3`, `10-K`, `20-F`, `6-K`; filtered `file_type` to the form, not exhibits), required candidate first filing <= era end, at least one primary hit within ±90 days of the era, and either payload ticker direct match or a >=2x dominant CIK with >=3 hits. Result: `147` eras / `247,139` rows validated via `sec_submissions_efts_ticker_priority`; `151` eras / `94,308` rows remain no-snapshot manual.
  Notable bindings: `CCCM#001` → Columbus Circle Capital Corp I (2056263); `IPOC+#001`/`IPOC=#002` → Clover Health / Social Capital Hedosophia III (1801170); `CVLB#001` → LifeMD / Conversion Labs (948320); `DWDP##001` → DuPont de Nemours (1666700); `SBG#001`/`SBG=#001`/`SBG+#001` → Owlet / Sandbridge Acquisition (1816708); `IPOE=#001` → SoFi Technologies (1818874); `STIC=#001`/`STIC+#001` → Bark / Northern Star Acquisition (1819574); `BFT=#001` → Foley Trasimene Acquisition II (1818355); `ATMR=#001`/`ATMR+#001` → Fathom Digital Manufacturing / Altimar Acquisition II (1836176); `ELIQ#001`/`ELIQ+#001` → Electriq Power (1827871); `BMRG#001` → Eos Energy / B. Riley Principal Merger II (1805077); `WPF+#001`/`WPF=#001` → Alight / Foley Trasimene Acquisition (1809104); `AJAX=#001`/`AJAX+#001` → Ajax I (1824963); `ROT=#001` → Palladyne AI / Rotor Acquisition (1826681); `STPC=#001` → Benson Hill / Star Peak Corp II (1830210); `RTP=#001` → Joby Aviation / Reinvent Technology Partners (1819848); `SWBK=#001` → Switchback II (1829730); `SPRQ=#001` → Sunlight Financial / Spartan Acquisition II (1821850); `IPOB+#001`/`IPOB=#002` → Opendoor / Social Capital Hedosophia II (1801169); `GIK+#001` → Lightning eMotors (1802749); `JWS+#001`/`JWS=#001` → Cano Health / Jaws Acquisition (1800682); `CCXX=#001`/`CCXX+#001` → Claritev / Churchill Capital III (1793229); `SOAC+#001`/`SOAC=#001` → TMC the metals Co (1798562); `DGNR=#001`/`DGNR+#001` → CCC Intelligent Solutions / Dragoneer (1818201); `DMYI=#001`/`DMYI+#001` → IonQ / dMY III (1824920); `HZAC+#001`/`HZAC=#001` → Horizon Acquisition (1817071); `CLII+#001`/`CLII=#001` → EVgo (1821159); `SPNV+#001`/`SPNV=#001` → Offerpad (1825024); `DNMR+#001` → Danimer Scientific (1779020); `DMYD+#001`/`DMYD=#001` → dMY II (1816101); `KAR##001` → OPENLANE / KAR Auction Services (1395942); `LGVW+#001`/`LGVW=#001` → Butterfly Network (1804176); `IPV+#001` → Aeva (1789029); `VGAC+#001`/`VGAC=#001` → Chrome Holding / VG Acquisition (1804591); `SNPR=#001`/`SNPR+#001` → Volta / Tortoise Acquisition II (1819584); `DMYT+#001`/`DMYT=#001` → Rush Street Interactive (1793659); `NGAB=#001` → Embark / Northern Genesis II (1827980); `FRX+#001`/`FRX=#001` → Beachbody / Forest Road (1826889); `IAA##001` → IAA (1745041); `EMPW=#001` → Holley (1822928); `RMO+#001` → Romeo Power (1757932); `FVAC+#001`/`FVAC=#001` → MP Materials (1801368); `LOKB=#001`/`LOKB+#001` → Navitas Semiconductor / Live Oak II (1821769); `PCPL+#001`/`PCPL=#001` → E2open (1800347); `CLA+#001`/`CLA=#001` → Ouster (1816581); `LIII#001`/`LIII=#001` → Local Bounti / Leo Holdings III (1840780); `SPFR+#001`/`SPFR=#001` → Velo3D (1825079); `ASPL+#001`/`ASPL=#001` → Wheels Up (1819516); `ISOS=#001` / `ISOS+#001` → Lucky Strike / Isos Acquisition (1840572); `ACND+#001`/`ACND=#001` → MarketWise / Ascendant (1805651); `LOAK+#001`/`LOAK=#001` → Danimer Scientific (1779020); `XL+#001` → Spruce Power / XL Fleet (1772720); `FGNA+#001`/`FGNA=#001` → OppFi (1818502); `STRY+#001` → Starry Group (1884697); `LFG+#001` → Archaea Energy (1823766); `CTAC+#001`/`CTAC=#001` → Cerberus Telecom Acquisition (1824577); `GNPK=#001`/`GNPK+#001` → Redwire (1819810); `PRSP##001` → Perspecta (1724670); `IIAC=#001`/`IIAC+#001` → Investindustrial Acquisition (1825042); `TPLM#001` → Triangle Petroleum (1281922); `QNGY+#001` → Quanergy (1794621); `RTPZ=#001`/`RTPZ+#001` → Hippo (1828105); `PTK+#001`/`PTK=#001` → PTK Acquisition (1797099); `IACA+#001`/`IACA=#001` → ION Acquisition 1 (1821018); `CHFW=#001`/`CHFW+#001` → Surrozen (1824893); `CHAQ+#001` → Renovacor (1799850); `MCZ#001` → Mad Catz (1088162); `VSCO##001` → Victoria's Secret & Co (1856437); `HNRA=#001` → EON Resources (1842556); `CHEB+#001` → Chenghe Acquisition II (2016420); `RRTS^#001` → Roadrunner Transportation (1440024); `UTX##001` → RTX (101829); `AXAC=#001` → Axios Sustainable Growth Acquisition (1898019); `FCRW#001`/`FCRZ#001` → First Eagle Alternative Capital BDC (1464963); `BFX#001` → Bowflex (1078207); `SSWN#001` → Seaspan (1332639); `MDLQ#001` → Medley LLC (1536577).
  Pre-import rejections (EFTS ticker false positives): `CBR#001` (ThermoGenesis vs Ciber), `CHX##001` (Allstate vs ChampionX), `GEB*#001` (Siebert Financial), `CTX*#001` (CRISPR Therapeutics), `VERT=#001` (Canopy Growth); also rejected all `497`/`NPORT-P`/`40-APP` ticker matches (`ATAC=`, `DM+`, `PACE+`, `EMG`, `RCF=`, `DRAG`) because fund filings list many unrelated tickers; removed the fund form pass from ticker validation.
  Manual remainder from this scope: `151` eras / `94,308` rows no-snapshot (top: `HVBT#001`, `LFL#001`, `GSAH+#002`, `FSR+#001`, `SOLSV#001`, `GSAH=#002`, `SPP#001`, `SBGL^#001`, `NSH+#001`, `NTT#001`, `AONE=#001`, `PDAC+#001`, `STPK=#001`, `PDAC=#001`, `WCST#001`, `CBAH+#001`, `ENIA^#001`, `RICE+#001`, `OBSV#001`, `CAP=#001`, `OIBR^#001`, `NTCO##001`, `AAPGV#001`, `ADF#001`, `NGA=#001`, `BIVVV#001`, `AONE+#001`, `APY##001`, `ATCO-G#001`, `SNDKV#001`, `HGG#001`, `CBAH=#001`, `NSH=#002`, `TGNA##001`, `VAPEW#001`, `TGD#001`, `CAP+#001`, `GLBKV#001`, `ATCO-E#001`, `IMN#001`).
  Cumulative: `identity_fact_total` 21,628 -> `21,775`; usable default 20,273 -> `20,420 / 25,622` eras (`79.7%`), trade rows `1,032,806,228` -> `1,033,053,367 / 1,034,332,915` (`99.88%`); corroborated `6,122` -> `6,269`; priority queue 2,019 -> `1,872 / 164,788`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,349 / 1,526,687` -> `5,202 / 1,279,548` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue snapshot batch 3 — adjacent-window and base-ticker snapshots.
  Scope: top next `1,000` priority eras / `541,956` rows. Added fallbacks when no in-era snapshot exists: nearest adjacent snapshot within `120` days before era start or `90` days after era end, and base-ticker snapshot for variant symbols (`+`, `#`, `=`, `.`). Result: `611` eras / `148,889` rows validated (`375` in-era, `236` adjacent-window; by selection basis: 375 in-era, 113 adjacent 2016-10-30, 80 adjacent 2017-06-08, 39 adjacent 2017-09-12, 2 adjacent 2017-09-22, 1 adjacent 2018-06-10, 1 adjacent 2021-04-17).
  Notable bindings: `UNXL#001` → Uni-Pixel (1171012); `RGSE#001` → Real Goods Solar (1425565); `SSH#001` → Nuwellis / Sunshine Heart (1506492); `CSAL#001` → Uniti Group (1620280); `BDE#001` → Clarus (913277); `TSRA#001` → Tessera Technologies (1261694); `ATUS##001` → Optimum Communications / Altice USA (1702780); `MYOS#001` → MedAvail (1402479); `ISLE#001` → Isle of Capri Casinos (863015); `NAKD#002` → Naked Brand Group (1383097); `PANA#001` → Panacea Acquisition Corp II (1828989); `TKAI#001` → Eledon / Tokai (1404281); `DRWI#001` → DragonWave (1178946); `VNR#001` → Grizzly Energy (1384072); `RXII#001` → Phio (1533040); `SWHC#001` → Smith & Wesson Brands (1092796); `LMCA#001`/`LMCK#001` → Starz Acquisition / former Liberty Media Corp (1507934); `THLD#001` → Molecular Templates (1183765); `AMDA#001` → Sintx (1269026); `NVLS#001` → Alpine Immune (1626199); `MPET#001` → Tellurian (61398); `TPGH=#001` → Accel Entertainment (1698991); `TPGE=#001` → Magnolia Oil & Gas (1698990); `GM+B#001` → General Motors (1467858); `BAC+B#001` → Bank of America (70858); `EAE#001` → Entergy Arkansas (7323); `DNAI#001` → Sierra Oncology (1290149); `NEOT#001` → Evofem (1618835); `OPXA#001` → Acer Therapeutics (1069308); `OGXI#001` → Achieve Life Sciences (949858); `DPRX#001` → PLx Pharma (1497504); `PRAN#001` → Alterity Therapeutics (1131343); `ROIAK#001` → Urban One (1041657); `CTHR#001` → Charles & Colvard (1015155); `SGNL#001` → Viridian Therapeutics (1590750); `ORPN#001` → Enlivex (1596812); `WILN#001` → Quarterhill (1518419); `SPU#001` → Future FinTech (1066923); `KTOV#002` → Purple Biotech (1614744); `FXCM#001` → Global Brokerage (1499912); `SGOC#006` → Troops (1412095); `MIRN#001` → Synlogic (1527599); `PANA` etc.
  Manual remainder from this batch: `298` eras / `341,447` rows no snapshot or adjacent snapshot; `89` eras / `50,803` rows snapshot but no SEC issuer match (including `DKT#001`, `AESC#001`, `ITR#001`, `CLY#001`, `GFA#001`, `AEH#001`, `AEB#001`, `DTLA-#005`, `ISF#002`, `KTP#001`, `CNCO#001`, `ARNC-B#001`, `SOL#001`, `PEK#003`, `UCI#006`, `WDTI#001`, `CBS.A#008`, `GDV-G#005`, `POL+#001`); `2` eras / `817` rows multiple issuers.
  Cumulative: `identity_fact_total` 21,017 -> `21,628`; usable default 19,662 -> `20,273 / 25,622` eras (`79.12%`), trade rows `1,032,657,339` -> `1,032,806,228 / 1,034,332,915` (`99.85%`); corroborated `5,511` -> `6,122`; priority queue 2,630 -> `2,019 / 411,927`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,960 / 1,675,576` -> `5,349 / 1,526,687` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve priority-queue fund/ADR issuers via EFTS (batch 2 manual follow-up).
  Scope: the `89` manual eras / `143,985` rows from priority snapshot batch 2 (`87` no-SEC-issuer / `142,955` + `2` multiple / `1,030`). EFTS product-name queries validated `64` eras / `99,605` rows; `24` eras / `43,759` rows remain no-SEC-issuer; `1` era / `621` rows multiple (`ZB-G`).
  Fund/trust bindings: SPDR `SCPB#001`/`ITE#001`/`IPE#001`/`MBG#001`/`TLO#001`/`LWC#001`/`CJNK#006` → SPDR Series Trust (1064642); SPDR `FEU#001`/`GWL#001`/`ACIM#004` → SPDR Index Shares Funds (1168164); `MJX#001` → ETF Managers Trust (1467831); `SCIF#001`/`YMLP#002`/`GEX#002` → VanEck ETF Trust (1137360); `RHS#001`/`#002`, `RGI#001`/`#002`, `RTM#004`, `RYU#002`, `RYJ#008`, `PXMG#007`, `PXSG#007`, `PXLG#006`, `PXSV#005` → Invesco Exchange-Traded Fund Trust (1209466); `RYE#001`/`RYF#001`/`EWMC#004` → Rydex ETF Trust (1208211); `DVP#007`/`PSY#001`/`BEMO#005` → ETF Series Solutions (1540305); `ACWF#004`/`IDAT#001`/`KLD#001` → iShares Trust (1100663); `EUSC#001`/`EXT#008`/`EMCG#007` → WisdomTree Trust (1350487); `ISG#001` → ING Groep NV (1039765); `FGRO#001` → Fidelity Covington Trust (945908); `RAYS#001`/`QQQC#005` → Global X Funds (1432353); `SOGU#001` → Collaborative Investment Series Trust (1719812); `OEUR#003` → OSI ETF Trust (1672826); `TPHE#001` → Timothy Plan (916490); `XOUT#001` → GraniteShares ETF Trust (1689873); `UGIC#001` → UGI Corp (884614); `JPGB#002` → J.P. Morgan Exchange-Traded Fund Trust (1485894); `SSPX#001` → Janus Detroit Street Trust (1500604); `CLSC#001` → Exchange Listed Funds Trust (1547950); `GBUY#002` → Goldman Sachs ETF Trust (1479026); `HCOM#002` → Hartford Funds Exchange-Traded Trust (1501825); `HSPX#007` → Horizons ETF Trust I (1551030); `BYTE#001`/`MVP#001` → Listed Funds Trust (1683471); `LVHB#007` → Innovator ETFs Trust II (1595106); `TRES#001`/`AMDU#001`/`HOOI#001` → Tidal Trust II (1924868); `SMLE#001` → DBX ETF Trust (1503123); `INFR#002` → Legg Mason ETF Investment Trust (1645194); `PIY#005` → Merrill Lynch Depositor PreferredPlus Trust (1157987); `DWIN#004` → Invesco Trust II (1378872).
  Pre-import rejections: EFTS false positives excluded — `AESC#001` (AES Red Oak LLC subsidiary vs AES Corp), `CLY#001` (Anchor Series Trust holding vs iShares Trust), `WDTI#001` (Stone Ridge Trust V vs WisdomTree), `GDV-G#005` (GAMCO adviser vs Gabelli Dividend trust), `FINU#003` (Virtu KCG vs ProShares Trust), `ZB-G#004` (Precision Drilling vs Zions Bancorporation).
  Remaining `24` no-SEC-issuer: mostly foreign operating/ADR/preferred names (`DKT`, `GFA`, `AEH`, `AEB`, `ISF`, `CNCO`, `SOL`, `CBS.A`, `ARNC-B`, `MBNKP`, `KTP`, `DTLA-`, SPDR `ITR`, VanEck `PEK`, UBS `UCI`, `HSPX` etc.); `DKT` is Deutsche Bank Contingent Capital Trust V trust preferred.
  Cumulative: `identity_fact_total` 20,953 -> `21,017`; usable default 19,598 -> `19,662 / 25,622` eras (`76.74%`), trade rows `1,032,557,734` -> `1,032,657,339 / 1,034,332,915` (`99.84%`); corroborated `5,447` -> `5,511`; priority queue 2,694 -> `2,630 / 560,816`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `6,024 / 1,775,181` -> `5,960 / 1,675,576` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: priority-queue snapshot resolution batch 2 (top next 1,000 priority rows).
  Scope: top `1,000` remaining priority eras / `855,913` rows. In-era snapshots validated `626` eras / `293,955` rows. Manual remainder: `285` eras / `417,973` rows no snapshot; `87` eras / `142,955` rows snapshot present but no SEC issuer match (mostly SPDR/iShares/Invesco/WisdomTree ETFs, Aegon/ING perpetuals, Gafisa ADR, ETFMG/VanEck/AXS/ALPS/Fidelity/Global X/Timothy Plan funds, plus DKT Deutsche Bank trust preferred); `2` eras / `1,030` rows multiple issuers (`ZB-G`, `HSPX`).
  Notable bindings: `TACA=#001` → Trepont Acquisition Corp I (1826991); `OCFCP#001` → OceanFirst Financial (1004702); `SDR#002` → SandRidge Mississippian Trust II (1538267); `NWGI#001` → Elys BMG Group (1080319); `BACA#001` → Berenson Acquisition Corp I (1869673); `PLYM-A#001` → Plymouth Industrial REIT (1515816); `LCAHU#010` → Golden Nugget Online Gaming (1768012); `RRAC=#001` → Rigel Resource Acquisition (1860879); `RCLFW#001` → Spectral AI (1833498); `KYO#001` → Kyocera (57083); `BRG-D#008` → Bluerock Residential Growth REIT (1442626); `XPDB#001` → AirJoule Technologies (1855474); `ACAB#001` → Abpro Holdings (1893219); `GSLD#001` → Global Ship Lease (1430725); `CISN+#001` → Cision (1701040); `BRMK+#001` → Broadmark Realty Capital (1784797); `ABLLL#001` → Abacus Global Management (1814287); `PSPC#001` → Post Holdings Partnering (1843716); `GOGN=#001` → GoGreen Investments (1852940); `VLAT#001` → Valor Latitude Acquisition (1843091); `RXN-A#006` → Zurn Elkay Water Solutions (1439288); `ACACU#001` → PLAYSTUDIOS (1823878); `EOCW+#001` → Elliott Opportunity II (1843862); `GOAC+#001` → GO Acquisition (1816176); `OPA+#001` → Magnum Opus Acquisition (1843121); `OXAC#001` → Jet.AI (1861622); `NM-H#006` → Navios Maritime Holdings (1853691); `LTSL#001` → Ladenburg Thalmann (1029730); `CNDB#001` → GCT Semiconductor (1851961); `ML+#001` → MoneyLion (1807846); `TCOA#001` → Zalatoris Acquisition (1846750); `RBCP#001` → RBC Bearings (1324948); `YGE#001` → Yingli Green Energy (1394029); `OXUS#001` → Borealis Foods (1852973); `HWCPL#001` → Hancock Whitney (750577); `YORKW#001` → Yorkville Acquisition (2064658); `ANDA#009` → Stryve Foods (1691936); `BHAC#009` → Focus Impact BH3 Acquisition (1851612); `ESM#001` → ESM Acquisition (1841420); `DMS+#001` → Digital Media Solutions (1725134).
  Cumulative: `identity_fact_total` 20,327 -> `20,953`; usable default 18,972 -> `19,598 / 25,622` eras (`76.49%`), trade rows `1,032,263,779` -> `1,032,557,734 / 1,034,332,915` (`99.83%`); corroborated `4,821` -> `5,447`; priority queue 3,320 -> `2,694 / 660,421`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `6,650 / 2,069,136` -> `6,024 / 1,775,181` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: start priority-queue snapshot resolution (approved plan step 3, bounded top-1,000 batch).
  Scope: top `1,000` rows of `unresolved_priority_queue.parquet` / `2,426,748` rows. In-era snapshot issuer lookup validated `801` eras / `1,944,567` rows (`80.1%` of eras, `80.1%` of rows). Manual remainder: `154` eras / `357,092` rows no snapshot; `45` eras / `125,089` rows snapshot present but no SEC issuer match (mostly SPDR/iShares/Invesco/WisdomTree ETFs, Guggenheim/Invesco equal-weight funds, broker ETN/preferred trusts, and a few ADRs such as Gafisa/Aegon/ING).
  Notable bindings: `DALN#001` → DallasNews (1413898); `FRC-H#001` → First Republic Bank (1132979); `DFHT#001` → CareMax (1813914); `ITUS#004` → Anixa Biosciences (715446); `AHAC#001` → Humacyte (1818382); `AUS=#001` → Austerlitz Acquisition Corp I (1838207); `FFHL#003` → Baijiayun (1381074); `CYTX#001` → Cerenome (1095981); `ETP-C#001` → Energy Transfer Operating (1161154); `CFVIW#001` → RUM Group (1830081); `OPES#001` → BurgerFi (1723580); `PSV#001` → Hermitage Offshore (1597659); `CGA#004` → Enlightify (857949); `SOJB#001` → Southern Co (92122); `CCCL#004` → Antelope Enterprise (1470683); `AURC#001` → Better Home & Finance (1835856); `MPLN+#001` → Claritev (1793229); `ACTT#001` → Whole Earth Brands (1753706); `KAHC=#001` → KKR Acquisition Holdings I (1843212); `LEV+#001` → Lion Electric (1834974); `OPINL#001` → Office Properties Income Trust (1456772); `NADL#001` → North Atlantic Drilling (1560186); `FLKS#001` → Decoy Therapeutics (1615219); `MYOS#002` → MedAvail (1402479); `VIACP#001` → Paramount Global (813828); `PKD#002` → Parker Drilling (76321); `DCP-B#001` → DCP Midstream (1338065); `IMMY#001` → Harrow (1360214); `PSTH+#001` → Pershing Square Tontine (1811882); `RBZ#001` → Reebonz (1752108); `PGH#001` → Pengrowth Energy (1088166); `RILYM#001` → BRC Group Holdings / former B. Riley Financial (1464790); `TPGE#002` → Magnolia Oil & Gas (1698990); `WSBCP#001` → WesBanco (203596); `PNFPP#001` → Pinnacle Financial (1115055); `AOI#001` → Pyxus International (939930); `FAM#003` → First Trust/abrdn Global Opportunity Income Fund (1302624); `MCMJ#001` → Leafly (1785592); `PSB-Z#001` → PS Business Parks (866368).
  Cumulative: `identity_fact_total` 19,526 -> `20,327`; usable default 18,171 -> `18,972 / 25,622` eras (`74.05%`), trade rows `1,030,319,212` -> `1,032,263,779 / 1,034,332,915` (`99.80%`); corroborated `4,020` -> `4,821`; priority queue 4,121 -> `3,320 / 954,376`; contested unchanged `204 / 24,342`; remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `7,451 / 4,013,703` -> `6,650 / 2,069,136` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: resolve remaining contested ETN/fund issuers via EDGAR full-text search (approved plan step 2 follow-up).
  Scope: `255` contested eras / `4,838,904` rows after snapshot re-adjudication. EFTS product-name/ticker queries (forms `424B2`/`424B3`/`424B5`, `NPORT-P`/`497`/`10-K`/`40-APP`/`424B3`, and `6-K`/`20-F` for operating names) bound legal issuers, rejecting ticker-word false positives by restricting brand/ticker fallbacks to ETN/fund rows and requiring sponsor/dominance.
  Result: `51` eras / `4,814,562` rows validated and imported (`49` EFTS / `4,804,569` rows + `2` snapshot / `9,993` rows), leaving `204` contested eras / `24,342` rows with no snapshot. Key issuer bindings: `VXX#002`/`VXX#001` → Barclays Bank PLC (312070), `VXZ#002`/`#001` → Barclays, `GRN#007`/`#006` → Barclays; `FNGU#001` → Bank of Montreal (927971); MicroSectors `OILD#003`, `NRGU#001`, `NRGD#001`, `OILU#002`, `BNKU#001`, `BNKD#001` → Bank of Montreal; `WEAT#003`/`#002`, `SOYB#008`, `CANE#004`/`#003`, `TAGS#004`/`#003` → Teucrium Commodity Trust (1471824); `USOI#002`, `MLPB#002`/`#001`, `WTIU#003`/`#002`, `WTID#005`/`#004`, `AMUB#002`/`#001`, `BDCZ#003`/`#002`, `UCIB#004`/`#003` → UBS AG (1114446); `DZZ#002`/`#001`, `DGZ#005`/`#004` → Deutsche Bank AG (1159508); `GLDI#004` → Credit Suisse AG (1053092); `OILU#001`, `OILD#002`, `YCL#007`/`#006`, `ULE#003` → ProShares Trust II (1415311); `RCD#006` → Invesco Exchange-Traded Fund Trust (1209466); `GBUG#002` → Sprott Funds Trust (1728683); `DOO#001` → WisdomTree Trust (1350487); `MTAL#001` → MAC Copper Ltd (1950246) via 20-F; `BBDO#007`/`#006` → Banco Bradesco SA /ADR/ (1035683); `CNDA#009`/`#007` → NYLIM ETF Trust (1415995). Spurious brand/ticker matches (`METALS` → Citigroup Funding; `CANE`/`TAGS` → Citigroup entities; `Teucrium` → Listed Funds Trust) were eliminated before import; ETV snapshots use `424B3` first.
  Cumulative: `identity_fact_total` 19,475 -> `19,526`; usable default 18,120 -> `18,171 / 25,622` eras (`70.92%`), trade rows `1,025,504,650` -> `1,030,319,212 / 1,034,332,915` (`99.61%`); corroborated `3,969` -> `4,020`; contested 255 -> `204` (24,342 rows, all no-snapshot); remaining current-evidence bucket unchanged `655 / 52,266`; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `7,502 / 8,828,265` -> `7,451 / 4,013,703` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: re-adjudicate contested OpenFIGI facts via in-era snapshots (approved plan step 2).
  Scope: `523` eras / `9,377,169` rows with `openfigi_asserted` facts flagged contested. In-era NasdaqTrader snapshot issuer lookup validated `268` eras / `4,538,265` rows or `48.4%` of contested rows, adding corroborated facts that outrank the contested openfigi facts. This also corrected many ticker-reuse / legal-issuer mismatches in the OpenFIGI layer: `BITA#001` → Bitauto (1499781), not the later iShares Bitcoin ETF; `ETH#001` → Ethan Allen (896156), not Grayscale Ethereum; `BTX#001` → Lineage Cell Therapeutics/BioTime (876343) and `BTX#002` → Ernexa/Brooklyn ImmunoTherapeutics (748592), not BlackRock Tech & Private Equity; `NCI#001` → Navigant Consulting (1019737), not Neo-Concept; `RAIN#001` → Rain Oncology (1724979), not Rain Enhancement; `ALUR#001` → Allurion Technologies (1964979), not Allure Cosmetics; `JAN#001` → JanOne / AI Financial (862861) vs `JAN#002` → Janus Living (2100805); `SEAH#001` → Sports Entertainment Acquisition (1820852), not Seahawk Recycling; `GV#002` → Visionary Holdings (1892274), not Goldfield; `DOO#002` → BRP Inc (1748797); `FNGU#002` → Bank of Montreal (927971); `SIVR#002` → abrdn Silver ETF Trust (1450922); `BTC#002` → Grayscale Bitcoin Mini Trust ETF (2015034); `ETH#002` → Grayscale Ethereum Staking Mini ETF (2020455); `CPER#006` → United States Commodity Index Funds Trust (1479247); `CPN#001` → Calpine Corp (916457); `CONE#001` → CyrusOne Holdco (1553023); `ITG#001` → Virtu ITG Holdings (920424).
  Remaining contested (`255` eras / `4,838,904` rows): `48` eras / `4,628,008` rows have snapshots but no SEC issuer match (mostly Barclays/BMO/UBS ETNs and Teucrium/ProShares fund trusts: VXX, FNGU#001, WEAT, OILD, NRGU, OILU, NRGD, BNKU, SOYB, CANE, etc.), `204` eras / `24,342` rows have no snapshot, `3` eras / `186,554` rows resolve to multiple issuers.
  Cumulative: `identity_fact_total` 19,207 -> `19,475`; usable default 17,852 -> `18,120 / 25,622` eras (`70.72%`), trade rows `1,020,966,385` -> `1,025,504,650 / 1,034,332,915` (`99.15%`); corroborated `3,701` -> `3,969`; contested 523 -> `255`; remaining current-evidence bucket unchanged `655 / 52,266`; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `7,770 / 13,366,530` -> `7,502 / 8,828,265` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: second residual validation pass on 678 remaining current-evidence eras / 59,408 rows (debt-trust and preferred snapshots).
  Resolver improvements: abbreviation normalization (`BK`→BANK, `TR`→TRUST, `CAP`→CAPITAL, `CP`→CORP, `STRUCTURES`→STRUCTURED, `REOURCES`→RESOURCES), compact-name fallback for dotted initialisms (`CRESUD S.A.C.I.F. y A.`), trust-debt snapshots no longer filtered as funds (only ETF/FUND/PORTFOLIO), and triage-candidate reinstatement when it shares ≥2 specific snapshot tokens (fixes series trusts whose security description starts with the parent name). Resolved: `DTK#001`/`DTK*#001` → Deutsche Bank Contingent Capital Trust III (1425965); `CRESW#001` → Cresud (1034962); `GGN-B#007`/`#006` → GAMCO Global Gold Natural Resources & Income Trust (1313510); `KTN#010`/`#009` → Structured Products Corp CorTS Trust for Aon (1283337), not parent 894356; `IPB#009`/`#007` → Merrill Lynch Depositor IndexPlus Trust Series 2003-1 (1267332), not parent 65100; `GJS#009`/`#008` → STRATS(SM) Trust for Goldman Sachs Group Securities (1356284), not parent 886982; `KTH#010`/`#009` → CorTS Trust for Peco Energy Capital Trust II (1283464); `PYT#007`/`#006` → PPLUS Trust Series GSC-2 (1294808); `GJO`/`GJP`/`GJR`/`GJT` STRATS series trusts (Wal-Mart 1340909, Dominion 1343491, P&G 1353226, plus parent 1140396 where the description names the issuer).
  Result: `23` eras / `7,142` rows validated and imported; `624` eras / `41,612` rows remain manual no-snapshot; `31` eras / `10,654` rows remain manual no SEC issuer (test symbols, CIG.C/AKO.A translation names, and fund/ETF descriptions).
  Cumulative: `identity_fact_total` 19,184 -> `19,207`; usable default 17,829 -> `17,852 / 25,622` eras (`69.67%`), trade rows `1,020,959,243` -> `1,020,966,385 / 1,034,332,915` (`98.71%`); corroborated `3,678` -> `3,701`; remaining current-evidence bucket 678 -> `655` eras / `52,266` rows; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `7,793 / 13,373,672` -> `7,770 / 13,366,530` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: validate 23 high-volume residual current-evidence eras (372,069 rows) where the triage candidate was the later/current issuer and in-era snapshots identify the actual era issuer.
  Resolution: in-era NasdaqTrader snapshot security name → SEC name index → submissions metadata (first filing ≤ era end, name agreement, in-era filing activity). Resolved ticker-reuse cases: `STRC#001` → Sarcos Technology and Robotics / Palladyne AI (1826681), not Strategy; `ECR#001` → Eclipse Resources / Montage Resources (1600470), not Encore; `JONE#001` → Jones Energy (1573166), not Jones Ventures; `NANO#001` → Nanometrics / Onto Innovation (704532), not ATII; `OP#001` → OceanPal / SVRN (1869467), not OpenPayd; `AAC#001` → AAC Holdings (1606180), not Ares Acquisition Corp III; `AAC#002` → Ares Acquisition Corp (1829432), not Ares III; `BACQ#001` → Bleichroeder / Inflection Point Acquisition Corp IV / Merlin (2028707); `SVACU#001` → Starboard Value Acquisition / Cyxtera (1794905); `CTY#002` → Qwest Corp (68622); `PELI#001` → Pelican Acquisition Corp (2037431), not Pelican II; `GIG#003` → GigCapital4 / BigBear.ai (1836981); `MLAC#001`/`MLACU#001` → Malacca Straits Acquisition (1807594), not Mountain Lake; `HYAC=#001` → Haymaker Acquisition Corp 4 (1970509); `GJ…`/`JBK#007`/`FGMCU#001`/`PORT=#001`/`IAM#001`/`GIG#002`/`BREZU#001` likewise resolved. Fund-like snapshot names require a real trust-like entity (First Trust Corp excluded).
  Result: `23` eras / `372,069` rows validated (`validated_residual_snapshot_lookup`, `sec_submissions_symdir_residual_lookup`; 86.24% of the residual bucket's rows); `624` eras / `41,612` rows remain manual with no snapshot; `54` eras / `17,796` rows remain manual with no SEC issuer match.
  Cumulative: `identity_fact_total` 19,161 -> `19,184`; usable default 17,806 -> `17,829 / 25,622` eras (`69.58%`), trade rows `1,020,587,174` -> `1,020,959,243 / 1,034,332,915` (`98.71%`); corroborated `3,655` -> `3,678`; remaining current-evidence bucket 701 -> `678` eras / `59,408` rows; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `7,816 / 13,745,741` -> `7,793 / 13,373,672` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: validate `no_sec_name_match` eras (68 eras / 525,076 rows) with in-era snapshots, the SEC mutual-fund ticker map and EDGAR full-text search.
  Resolution priority: in-era snapshot issuer-name lookup (catches ticker reuse: `CA#001` is CA Inc during 2016-2018, not the later Xtrackers ETF; `IMRA#001` is IMARA Inc (later Enliven Therapeutics); `SNPX#001` is Synaptogenix (later TAO Synergies); `SMAP#001` is SportsMap Tech Acquisition (later MultiSensor AI); `PORT#001` is Southport Acquisition (later Angel Studios); `BCOM#007` is B Communications, not the later Rareview ETF), then `company_tickers_mf.json` trust binding, then EFTS exact ticker / snapshot fund-name search with sponsor filtering (avoids ticker-word false positives such as Stone Ridge Trust V for `KRMA`/`GDFN` and Starboard Investment Trust for `BJK`; sponsor-less ticker fallbacks are skipped). Resolved ETF trusts: `PHB`/`SPVU`/`KBWR`/`GBLD` → Invesco Exchange-Traded Fund Trust II (1378872), `PIN` → Invesco India Exchange-Traded Fund Trust (1419139), `IHYF`/`HIYS` → Invesco Actively Managed ETF Trust (1418144), `KRMA` → Global X Funds (1432353), `BJK` → VanEck ETF Trust (1137360), `SIXG` → ETF Series Solutions (1540305), `MBCC` → Northern Lights Fund Trust IV (1644419), `STRV`/`STXI` → EA Series Trust (1592900), `WPAY` → Roundhill ETF Trust (1976517), `JPMO`/`DISO` → Tidal Trust II (1924868), `GDFN` → Tema ETF Trust (1944285), `MSOO`/`COIO` → Themes ETF Trust (1976322), `ESIX` → SSGA Active Trust (1516212), `ESK` → ETF Opportunities Trust (1771146), `HYRM`/`CA#002` → DBX ETF Trust (1503123), etc.
  Result: `51` eras / `524,492` rows validated (99.89% of rows, 75% of eras): 22 eras / 396,647 rows snapshot lookup, 20 eras / 124,088 rows EFTS fund trust, 9 eras / 3,757 rows fund ticker map; `17` eras / `584` rows left manual.
  Cumulative: `identity_fact_total` 19,110 -> `19,161`; usable default 17,755 -> `17,806 / 25,622` eras (`69.49%`), trade rows `1,020,062,682` -> `1,020,587,174 / 1,034,332,915` (`98.67%`); corroborated `3,604` -> `3,655`; remaining current-evidence bucket 752 -> `701` eras / `431,477` rows; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `7,867 / 14,270,233` -> `7,816 / 13,745,741` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: validate `iex_name_missing` eras (444 eras / 496,430 rows) from in-era NasdaqTrader snapshot security names + SEC submissions.
  These eras have no IEX issuer name and no SEC current-map candidate; most are preferred/note securities (`-` 355, no-suffix 77, `+` 6, `.` 6). The snapshot security name issuer prefix is looked up in the SEC name index (`cik-lookup-data.txt` + `company_tickers.json`) and validated against submissions (first filing ≤ era end, name agreement, in-era filing activity), with strict/core/compact token matching and ticker-bearing entity preference. Examples: `CTBB`/`CTDD` → Qwest Corp (CIK 68622), `JPM-D` → JPMorgan Chase & Co (19617), `USB-H`/`USB-A` → U.S. Bancorp (36104, not the no-ticker duplicate 919092), `QVCC`/`QVCD` → QVC Group (1254699), `QVCGP` → Old QVC Group (1355096), `SCE-G` → SCE Trust II (1122392), `APO-A#001` → Apollo Asset Management (1411494) and `APO-A#002` → Apollo Global Management (1858681), `RILYK` → BRC Group Holdings (1464790), `AHH-A` → AH Realty Trust (1569187), `MITT-B` → TPG Mortgage Investment Trust (1514281).
  Result: `161` eras / `484,645` rows validated (`validated_iex_name_missing`; 97.63% of rows, 36.26% of eras); `259` eras / `6,735` rows left manual with no in-era snapshot; `24` eras / `5,050` rows left manual with no SEC issuer match. Imported as `corroborated` facts with `evidence_method=sec_submissions_symdir_iex_name_missing`.
  Cumulative: `identity_fact_total` 18,949 -> `19,110`; usable default 17,594 -> `17,755 / 25,622` eras (`69.30%`), trade rows `1,019,578,037` -> `1,020,062,682 / 1,034,332,915` (`98.62%`); corroborated `3,443` -> `3,604`; remaining current-evidence bucket 913 -> `752` eras / `955,969` rows; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `8,028 / 14,754,878` -> `7,867 / 14,270,233` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: validate symbol-variant eras (`symbol_variant_needs_mapping`, 811 eras / 915,071 rows) against in-era NasdaqTrader snapshots and SEC submissions.
  Exact ACT/NASDAQ symbol snapshots resolve preferreds, warrants, rights, when-issued and units; when the stripped-base candidate is wrong, the snapshot issuer name is looked up in the SEC name index (`cik-lookup-data.txt` + `company_tickers.json`) and validated against submissions current/former names, first filing date and in-era filing activity. Examples: `MS-A` → Morgan Stanley (not MSA Safety), `GS-K` → Goldman Sachs Group (not GSK plc), `NS-A`/`NS-C` → NuStar Energy (not National Storage/Norfolk Southern), `ET-D` → Energy Transfer (not Ethan Allen), `BAC-C` → Bank of America (not Blue Acquisition), `AAC=` → Ares Acquisition Corp (not Ares Acquisition Corp III), `MTAL+` → Metals Acquisition Corp (not Metals Acquisition II). Base-ticker fallback is limited to `^`/`#`/`+` and requires a near-era base-ticker snapshot (within 365 days) plus exact current SEC ticker match; this prevents ticker-reuse errors such as `ACIC+` (Atlas Crest Investment Corp in 2020-21 vs American Coastal Insurance from 2023). Preferreds (`-`) and units (`=`) require exact snapshots; no base fallback.
  Result: `636` eras / `886,556` rows validated (`validated_symbol_variant`; 96.88% of rows, 78.42% of eras); `47` eras / `5,546` rows rejected because the candidate entity postdates the era; `6` eras / `7,309` rows rejected on snapshot issuer mismatch; `122` eras / `15,660` rows left manual. Imported as `corroborated` facts with `evidence_method=sec_submissions_symdir_symbol_variant` and `symbol_variant_suffix` flags.
  Cumulative: `identity_fact_total` 18,313 -> `18,949`; usable default 16,958 -> `17,594 / 25,622` eras (`68.67%`), trade rows `1,018,691,481` -> `1,019,578,037 / 1,034,332,915` (`98.57%`); corroborated `2,807` -> `3,443`; remaining current-evidence bucket 1,549 -> `913` eras / `1,440,614` rows; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `8,664 / 15,641,434` -> `8,028 / 14,754,878` rows. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: extend current-evidence validation to historical CIK matches and snapshot-corroborated matches.
  (1) Historical-CIK groups (`historical_cik_match_unique` 48 eras / 7,669,628 rows; `historical_cik_match_multiple` 18 eras / 4,752,414 rows) validated against cached SEC submissions for 53 candidate CIKs, disambiguating multiple CIKs by in-era filing activity: `61` eras / `12,409,507` rows validated (46 `validated_event_rename`, 15 `validated_event_ticker_change`); `3` GIG eras / `9,197` rows rejected because earliest SEC filings postdate the era; `1` multi-CIK era (`KCAC=#002`, 3,338 rows) left manual; `1` zero-row era (`FGXCU#001`) rejected on name-interval mismatch. Tighter SPAC-sequel matching guard: truncated-prefix matching no longer collapses `II`/`III`/`IV`/`V` sequels, and compact-name matching is token-level (initials collapse; only state-suffix prefixes allowed). Imported as `corroborated` facts with `evidence_method=sec_submissions_current_evidence`.
  (2) SEC-matched eras lacking an IEX issuer name (`sec_confirmed_no_iex_name`, `ready_current_name_match`, `current_sec_name_match_same_symbol`: 282 eras / 469,365 rows) validated with in-era NasdaqTrader snapshots plus SEC submissions: `72` eras / `280,039` rows validated (`validated_same_ticker`), `13` eras / `80,360` rows rejected where the candidate entity postdates the era (AAC/FTW reuse), `26` eras / `105,338` rows rejected where the in-era snapshot issuer disagreed (e.g., STRC#001 was Sarcos, not Strategy), and `171` eras / `3,628` rows left manual for no in-era snapshot/name evidence. Imported with `evidence_method=sec_submissions_symdir_snapshot`.
  Cumulative after both passes: `identity_fact_total` 18,180 -> `18,313`; usable default 16,825 -> `16,958 / 25,622` eras (`66.19%`), trade rows `1,006,001,935` -> `1,018,691,481 / 1,034,332,915` (`98.49%`); corroborated `2,674` -> `2,807`; remaining current-evidence bucket 1,682 -> `1,549` eras / `2,327,170` rows; priority queue unchanged `4,121 / 2,898,943`; truly-missing report `8,797 / 28,330,980` -> `8,664 / 15,641,434` rows. Importer now honors per-row `evidence_method` and snapshot flags. 699 tests pass; ruff/diff check clean. `[CA][REH][KBT][CDiP]`

- feat: triage and validate the excluded current-evidence dead-ticker bucket. Dry-run
  triage classified all `1,757` `needs_resolution` eras / `30,495,037` rows excluded
  from the priority queue by current-listing evidence (`reports/dead-ticker-review/current-evidence-triage/`):
  candidate-ready 282 eras / 469,365 rows; event/status check 86 / 15,667,053; SEC filing
  validation 48 / 7,669,628; disambiguation 18 / 4,752,414; symbol/lane mapping 811 / 915,071;
  no deterministic SEC match 68 / 525,076; IEX name missing 444 / 496,430. Validated the
  86-era event/status group against cached SEC submissions (`53` CIKs; current/former
  registrant-name intervals, current ticker list, and earliest SEC filing date):
  `75` eras / `15,478,321` rows validated; `10` eras / `188,442` rows rejected because
  the candidate entity's first SEC filing postdates the era (symbol reuse: ECR, JONE, NANO,
  BACQ, SVACU#001, PELI, MLAC#001, MLACU#001, FGMCU#001, BREZU#001); `1` era / `290` rows
  (`SQLLW#001`) rejected on a name-interval mismatch. New
  `utils/import_current_evidence_ticker_identity_facts.py` imported the 75 eras as
  `corroborated` facts from SEC submissions metadata (`identity_fact_total` 18,105 -> 18,180).
  Rebuilt queues/reports: usable default 16,750/25,622 -> `16,825/25,622` eras (65.67%),
  `990.52M` -> `1,006.00M / 1,034.33M` trade rows (`97.26%`); corroborated 2,599 -> 2,674;
  remaining current-evidence bucket 1,757 -> 1,682 eras / 15.02M rows; priority queue unchanged
  `4,121 / 2.90M`; truly-missing report `8,872 / 43.81M` -> `8,797 / 28.33M` rows; 699 tests
  pass; ruff clean. `[CA][REH][KBT][CDiP]`

- feat: complete the curated top-750 dead-ticker cohort locally (`750/750` usable,
  84.71M trade rows; was 438/750) with cached deterministic sources and no subagents.
  New `utils/refresh_name_curation_directory_evidence.py` rescans the 119 Wayback
  NasdaqTrader captures; `utils/nasdaq_symdir.py` maps IEX preferred `+` to NYSE `$`
  (`BAC+A` → `BAC$A`), filling 20 rows / 585,860 rows. Extend the name-curation importer
  with `--cik-resolution-path` and `--include-web-lead`: `name-curation-import-2`
  imported 50 eras / 1,954,033 rows; `name-curation-import-3` imported 24 eras /
  407,941 rows (23 web-lead + 1 refreshed directory). New
  `utils/import_sec_filing_ticker_identity_facts.py` imported the final 10 eras /
  101,049 rows from in-era primary filings (10-K cover/Item 5 or 8-K exhibit), correcting
  symbol-reuse CIK errors for PACE (1819404 TPG Pace Tech Opportunities), CLA (1816581
  Colonnade Acquisition), NSH (1816017 NavSight Holdings) and recording `BFT+` via the
  IEX `+`→NYSE `.U` unit mapping. Re-ran lane parent import (13 eras / 117,064 rows).
  Rebuilt queues: usable default 16,750/25,622 eras, 990.52M/1,034.33M trade rows
  (`95.76%`); corroborated 2,287 → 2,599; priority queue 4,429/9.10M → 4,121/2.90M;
  truly-missing report 9,184/50.45M → 8,872/43.81M; 695 tests pass. `[CA][REH][KBT][CDiP]`

- fix: adjudicate OpenFIGI contested eras with usable Form 25 issuer names (prefer
  `catalog_issuer`, drop security descriptions / state tags / display annotations, compare
  through `normalize_name` + descriptor stripping + guarded prefix); 1,315 contested ->
  656 `corroborated`, 136 uncorroborated `openfigi_asserted`, 523 still contested
  (`utils/issuer_name_agreement.py`, `utils/adjudicate_openfigi_contested.py`).
  Fix the instrument classifier to prefer usable canonical OpenFIGI instrument classes and
  curated lane seeds (`utils/build_lane_instrument_seeds.py`, 116 seeds; review fund_or_trust
  588 -> 7,250, operating 17,839 -> 10,920). Import 51 unresolved instrument-lane eras
  (782,064 trade rows) as `corroborated` parent-issuer identity facts from cached SEC
  submissions metadata (`utils/import_lane_parent_identity_facts.py`). Rebuilt queues and V3
  local/apply (cohort digest 20d17093…, stage `4b57bfd60961277511f6`): usable default
  15,595 -> 16,438 eras / 83.8% -> 95.1% of trade rows; priority queue 4,567 -> 4,429 eras,
  10.63M -> 9.10M trade rows; truly-missing report 10,268 -> 9,184 eras / 190.5M -> 50.45M
  rows. `[CA][REH][KBT][CDiP]`

- feat: import wave batches 04/06/07/09/10 (124 verified overrides; overrides 581 -> 705;
  verified identity 1,035 -> 1,159; verified events 348 -> 472; priority queue 4,691 -> 4,567
  eras / 18.14M -> 10.63M trade rows; V3 stage 8ffd8769…; TCB left needs_manual_review).
  `[CA][REH][KBT][CDiP]`

- fix: accept overrides whose era was segmented after the legacy remap snapshot
  (`_translate_rows` current-cohort passthrough); retract the stale SOL#001 override and
  stored facts left by the Dec SOL split; import wave batches 02/03 (49 verified; overrides
  533 -> 581; verified identity 987 -> 1035; verified events 300 -> 348; priority queue
  4,739 -> 4,691 eras / 25.54M -> 18.14M trade rows). `[CA][REH][KBT][CDiP]`

- fix: gate the IEX instrument fund rules (`iex_product_hint`, `iex_latest_issuer`) to
  in-era snapshot confidences (new `IEX_ERA_HINT_CONFIDENCES`; optional
  `iex_entity_confidence` argument on `classify_instrument`), so a 2026 ETF/ETN reusing
  a delisted ticker no longer classifies the old operating-company era as
  fund/trust; rebuild moves 1,283 `iex_current_symbol_only` rows back to
  `probable_operating_company` (fund_or_trust 1,871 -> 588). Import the 69 verified
  overrides left unimported by the 2026-12-23 wave (batches 01/05/08; overrides CSV
  464 -> 533; verified identity 918 -> 987, verified events 231 -> 300; priority queue
  4,808 -> 4,739 eras / 33.64M -> 25.54M trade rows), refresh the review-cohort
  manifest for the enrichment-driven `instrument_type` changes (cohort digest
  b5a985ad…), and update the migration test pins (533/296). `[CA][REH][KBT][CDiP]`

- feat: include IEX snapshot availability in the truly-missing-eras gap analysis;
  rebuild IEX entity enrichment and dead-ticker queues with recovered
  `2026-11-06`–`2026-12-11` snapshots and `2026-12-23` (114 valid snapshots /
  14,622 entity symbols / 1,451,489 rows; truly missing eras with IEX evidence
  2,145 -> 2,208, unmatched 8,123 -> 8,060; priority queue 4,829 -> 4,808 rows).
  `[CA][CDiP][KBT]`

- feat: productize the snapshot-curation pipeline into `utils/nasdaq_symdir.py` and
  `utils/nasdaq_symdir_cik.py` with tests, add instrument-lane parent resolution
  (`utils/instrument_lane_resolution.py`, `utils/build_instrument_lane_resolution.py`),
  import 50 more event-backed overrides (top operating rows from the current queue and
  ranks 251-500; verified identity 868 -> 918, verified events 181 -> 231; priority queue
  4,879 -> 4,829 rows / 34.11M trade rows), confirm all 24 ranks 501-750 web-lead names,
  and record the tail-coverage decision note. `[CA][REH][KBT][CDiP]`

- fix: make `resolution_v2_outputs.snapshot_cohort` order-independent by sorting
  cohort rows by `symbol_era_id` before fingerprinting; priority re-sorts after override
  imports no longer trip the stable-cohort guard. Refreshed `cohort_manifest.json` and
  `review_cohort.jsonl` to the sorted hash; added 2 tests. Also imported the next 25
  event-backed overrides (verified identity 843 -> 868; event verified 156 -> 181;
  priority queue 4,904 -> 4,879 rows), resolved batch-251-500 CIK gaps, routed 116
  instrument/fund rows to an instrument-lane report, added ranks 501-750 name curation
  (250/250 names, 184 selected CIKs; cumulative top-750 96.6% of original queue volume),
  and refreshed `~/projects/PROJECTS.md`. `[CA][REH][KBT][CDiP]`

- feat: resolve the top 25 unresolved ticker eras with event-backed manual overrides,
  clear all 40 same-name multi-registrant CIK ambiguities by SEC submissions era filing
  activity, route 7 fund/ETN rows out of the operating lane, propagate through the V3
  local program (verified identity 818 -> 843, event verified 127 -> 156; priority queue
  4,929 -> 4,904 rows), and add a ranks 251-500 name-curation batch (250/250 names, 217
  selected CIKs; cumulative top-500 covers 93.6% of original unresolved priority volume).
  No code changes; override CSV 364 -> 389 rows; review queue restored to cohort order
  after rebuild because membership was unchanged. `[CA][REH][KBT][CDiP]`

- feat: a blank-SIC candidate that clears the existing `blank_sic_lead_high_confidence`
  bar (`entityType="operating"` + a substantive filing landing in the era) *and* has
  ever filed Form N-54A — the formal, self-filed, one-time legal election to be
  regulated as a Business Development Company — is now promoted from an informational
  research lead to an accepted `matched` result (`BASIS_VERIFIED_BDC_ELECTION`),
  revisiting Phase 19's deliberate decision to never auto-accept a blank-SIC candidate
  with genuinely new evidence. Unlike every prior signal, N-54A can only ever be filed
  by the registrant itself, never by an unrelated third party about a CIK — closing
  the exact gap Phase 19's own docstring named ("no reliable way to tell 'genuinely the
  right company, files elsewhere' from 'coincidental secondary filer'"). Blank SIC is
  structurally expected for a BDC (an investment vehicle, not classified by product/
  service industry). `sec_sic_client.fetch_filing_activity` gained `bdc_election_filed`;
  `edgar_company_search_match._find_verified_bdc_match` applies the promotion. Every
  other blank-SIC lead (BDC-shaped or not) that doesn't also clear this bar stays
  exactly as informational-only as before. Downstream needed zero changes:
  `build_era_sector_enriched.py` already has a dedicated `cik_no_sic` coverage status
  for "CIK resolved, SIC genuinely absent." Live-confirmed all 13 then-current
  high-confidence leads have exactly one N-54A filing each, zero archived-shard risk.
  6 new tests (including an explicit regression proving a lead without N-54A stays
  informational, unchanged); 600 pass (was 596), ruff/bandit clean. Real run: 14 BDCs
  promoted to matches (13 from the sample plus `MVC CAPITAL INC`, live-spot-checked
  correct). `blank_sic_lead_high_confidence_count` dropped from 13 to 0. Resolved-CIK
  era rows 14,616 -> 14,635 (+19); distinct CIKs resolved 8,792 -> 8,799; `cik_no_sic`
  coverage now 590 era rows; manual-research worklist 10,710 -> 10,691 eras, 121.4M ->
  120.8M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: `sec_name_cik_lookup.normalize_name` now fuses a possessive-contraction
  apostrophe (`"CONN'S"` -> `"CONNS"`) before general punctuation-stripping would
  otherwise split it into a stray one-letter `"S"` token — SEC's own registered names
  drop the apostrophe entirely rather than replacing it with a space (`"CONNS INC"`,
  `"FLANIGANS ENTERPRISES INC"`, `"ARTS WAY MANUFACTURING CO INC"`, confirmed live).
  Narrow by construction: only an apostrophe immediately followed by a bare `"S"`
  fuses; elsewhere (e.g. `"O'Brien"`) it still becomes a space as before. Zero new
  ambiguous-name collisions across the full SEC current-listings index (22 either way).
  Cache-only quantification: 4 names newly resolve (`ART'S-WAY MANUFACTURING CO`,
  `CONN'S INC`, `FLANIGAN'S ENTERPRISES INC`, `RUTH'S HOSPITALITY GROUP INC`), zero
  network calls, zero cache misses, all spot-checked correct. 6 new tests; 596 pass
  (was 590), ruff/bandit clean. Real run: Tier E matched 3,186/4,314 -> 3,190/4,314;
  all 4 quantified names confirmed resolved. Resolved-CIK era rows 14,598 -> 14,616
  (+18); distinct CIKs resolved 8,788 -> 8,792; manual-research worklist 10,728 ->
  10,710 eras, 122.2M -> 121.4M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: widen `sec_name_cik_lookup.JURISDICTION_SUFFIX` to accept a backslash alongside
  the forward slash — SEC's own submissions data occasionally uses a backslash for the
  jurisdiction tag (`"AGILITI, INC."` + backslash-state, confirmed directly against
  `data.sec.gov`, not a rendering artifact). Zero occurrences in the current-listings
  index (only reachable via the Phase 30 ticker fallback), so the collision check found
  nothing new either way. Cache-only quantification: 6 rows across 4 distinct real
  companies newly resolve — `AGILITI INC`; `DIAMOND EAGLE ACQUISITION CO` (its real 2020
  SPAC merger into DraftKings Holdings); `LANDEC CORP` (renamed Lifecore Biomedical);
  `PROTAGENIC THERAPEUTIC`. Zero network calls, zero cache misses, all spot-checked
  correct. 4 new tests; 590 pass (was 587), ruff/bandit clean. Real run: Tier E matched
  3,180/4,314 -> 3,186/4,314; all 6 rows confirmed resolved. Resolved-CIK era rows
  14,592 -> 14,598 (+6); distinct CIKs resolved 8,786 -> 8,788; manual-research
  worklist 10,734 -> 10,728 eras, 122.6M -> 122.2M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: `sec_name_cik_lookup.normalize_name` now fuses dotted abbreviations
  (`"U.S."`/`"S.A."`/`"N.V."`/`"L.P."` -> `"US"`/`"SA"`/`"NV"`/`"LP"`) before general
  punctuation-stripping — previously each internal period became a token-splitting
  space, both breaking exact matches against OpenFIGI's unpunctuated form (`"US
  SILICA"` vs `"U S SILICA"`) and silently blocking `LEGAL_SUFFIXES`' whole-token check
  for `"SA"`/`"NV"`/`"LP"` (182 names in the current-listings index carry this shape).
  **Collision-risk check surfaced a genuine pre-existing correctness bug this fix
  retroactively exposed and corrected**, not just the usual "zero new collisions"
  result: 6 new ambiguous-name groups appeared, each a real "Corp + sibling LP" pair
  (Brookfield Infrastructure/Renewable, Cheniere Energy, Navios Maritime, Orion, Star).
  Tracing why revealed Tier D's `_prefix_match_name` had been silently resolving 4
  genuinely distinct real Navios Maritime registrants (Holdings, Midstream Partners,
  Containers, Acquisition Corp — live-confirmed against `data.sec.gov` as 4 different
  CIKs) all to the *same* CIK, because only Holdings' name (no periods) stripped
  cleanly enough to look like the sole unique candidate. Fixing the periods bug
  correctly exposed the ambiguity Tier D should have seen all along; a second full
  pipeline pass let Tier E's more careful per-candidate validation correctly resolve 2
  of the 5 affected symbols to their own distinct correct CIKs and honestly leave the
  other 3 unresolved — net: 0 previously-correct matches lost. Cache-only quantification
  (main yield): 30 names newly resolve (`US SILICA HOLDINGS INC`, `BUCKEYE PARTNERS LP`,
  `WILLIAMS PARTNERS LP`, `ARDAGH GROUP SA`, `CNOVA NV`, among others), zero network
  calls, zero cache misses, spot-checked correct. 8 new tests; 587 pass (was 581),
  ruff/bandit clean. Real run: Tier E matched 3,153/4,314 -> 3,180/4,314; resolved-CIK
  era rows 14,565 -> 14,592 (+27); distinct CIKs resolved 8,766 -> 8,786;
  manual-research worklist 10,761 -> 10,734 eras, 123.9M -> 122.6M trade rows.
  `[CA][IV][REH][CDiP][KBT]`

- fix: widen `sec_name_cik_lookup.DESCRIPTOR_PATTERNS`' bare trailing share-class-letter
  pattern to tolerate whitespace around the hyphen (`"TUSIMPLE HOLDINGS INC - A"`, not
  just the tight `"...INC-A"`) — Phase 30's one residual open case, root-caused: the
  un-stripped `" - A"` blocked the legal-suffix pop loop from ever reaching
  `"INC"`/`"HOLDINGS"` underneath it. Same spacing-tolerance precedent as the `-CL A`/
  `-CLASS A` patterns (Phase 12/24). Cache-only quantification: 17 of 23
  similarly-shaped names newly resolve (`TUSIMPLE HOLDINGS INC - A`, `SWITCH INC - A`,
  `ATRECA INC - A`, `COWEN INC - A`, `TRIBUNE MEDIA CO - A`, among others), zero network
  calls, zero cache misses, all spot-checked correct. No collision-risk replay needed
  (`DESCRIPTOR_PATTERNS` only ever strips the OpenFIGI query side, never SEC's own
  names). 3 new tests; 581 pass (was 578), ruff/bandit clean. Real run: Tier E matched
  3,130/4,314 -> 3,153/4,314 (+23); all 17 quantified names confirmed resolved.
  Resolved-CIK era rows 14,536 -> 14,565 (+29); distinct CIKs resolved 8,750 -> 8,766;
  manual-research worklist 10,790 -> 10,761 eras, 127.4M -> 123.9M trade rows.
  `[CA][IV][REH][CDiP][KBT]`

- feat: Tier E gains a ticker-lookup fallback (`utils.sec_company_search_client.lookup_cik_by_ticker`,
  `edgar_company_search_match._try_ticker_fallback`) for issuer names name-based search
  can never find at all — a company that renamed since the era in question (`SEAS`'s
  "SeaWorld Entertainment, Inc." -> "United Parks & Resorts Inc.") or dropped out of
  `browse-edgar`'s name-search index after going private (`HOLX`'s "Hologic Inc",
  confirmed live: intact submissions/filing history, invisible to any name query).
  `action=getcompany&CIK=<ticker>` resolves a ticker straight to its CIK via SEC's
  persistent ticker registry, independent of the name-search index; that single
  candidate goes through the same acceptance gate as everything else (blank-SIC guard,
  `_provably_disjoint` era check), so a stale/reused ticker is rejected on name mismatch
  like any other candidate source. Also added `_names_match_broad`
  (`_is_prefix_relation`'s "extra trailing tokens" branch, safe here because the ticker
  already narrows the field to one candidate before any name check runs — unlike Phase
  22's broad-search context where that branch was found unsafe). `unresolved_issuer_tickers`
  maps each name to its one symbol, skipping the ~2% of names shared by 2+ symbols.
  7 new tests; 578 pass (was 565), ruff/bandit clean. Two real gaps found and fixed via
  full pipeline runs (not just unit tests): the fallback wasn't reached from an early
  `ambiguous_candidates` return (fixed via a `_match_by_name` extraction), and
  `_names_match`'s narrower truncation rule was rejecting valid ticker-resolved
  candidates (fixed via the broader ticker-specific matcher). Extensively spot-checked,
  including live verification that Phase 22's two real false-positive cases (`TPG PACE
  BENEFICIAL II`, `PRIME NUMBER ACQUISITION`) now resolve to their *correct* entity via
  ticker lookup. Real run: Tier E matched 2,904/4,314 -> 3,130/4,314; resolved-CIK era
  rows 14,219 -> 14,536 (+317); distinct CIKs resolved 8,648 -> 8,750; manual-research
  worklist 11,107 -> 10,790 eras, 142.6M -> 127.4M trade rows — the largest single-phase
  drop in this cycle. `[CA][IV][REH][CDiP][KBT]`

- fix: add `"PUBLIC"` to `sec_name_cik_lookup.LEGAL_SUFFIXES` — OpenFIGI's `"PLC"`
  abbreviation pops as a trailing legal suffix, but SEC's own registered name for the
  same entity sometimes spells it out as `"Public Ltd Co"` (`"Horizon Therapeutics
  Public Ltd Co"` vs OpenFIGI's `"HORIZON THERAPEUTICS PLC"`); `"LTD"`/`"CO"` already
  pop, but `"PUBLIC"` wasn't a recognized suffix, stopping the pop loop one token short.
  Checked first: every current-listings name ending in bare `"PUBLIC"` does so as part of
  this exact `"PUBLIC LTD CO"` pattern (5 real names), never a genuine distinguishing
  final word. Replayed the entire SEC current-listings index: zero new ambiguous-name
  collisions (16 either way). Cache-only quantification: 2 names newly resolve (`HORIZON
  THERAPEUTICS PLC`, `KALERA PLC`), zero network calls, zero cache misses; both
  spot-checked correct. 4 new tests; 565 pass (was 561), ruff/bandit clean. Real run:
  both confirmed resolved and gone from the worklist. Resolved-CIK era rows 14,207 ->
  14,219 (+12); distinct CIKs resolved 8,645 -> 8,648; manual-research worklist 11,119
  -> 11,107 eras, 144.5M -> 142.6M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: widen `sec_name_cik_lookup.JURISDICTION_SUFFIX` to tolerate a second trailing
  slash after the tag (`"/DE/"`, not just `"/DE"`) — 253 names in the current-listings
  index carry this shape (`TERADATA CORP /DE/`, `AMERICAN TOWER CORP /MA/`, among
  others), found tracing Phase 27's `TRC COS INC` gap. The un-widened pattern's
  end-anchor left every one un-stripped, with the tag surviving as a stray token no real
  OpenFIGI name would replicate. Replayed the entire SEC current-listings index under old
  vs. new normalization: 3 new ambiguous-name groups (`CITIZENS`, `FIRST BANCORP`,
  `INDEPENDENT BANK`) — each genuinely different real companies sharing an identical base
  name post-strip; none were reachable matches before either, so nothing regresses (see
  the constant's own comment for detail — documented transparently rather than claiming a
  false "zero collisions"). Cache-only quantification: 24 names newly resolve (`AETNA
  INC`, `CYPRESS SEMICONDUCTOR CORP`, `LINEAR TECHNOLOGY CORP`, `PLANTRONICS INC`,
  `STILLWATER MINING CO`, `TRC COS INC`, `WEINGARTEN REALTY INVESTORS`, among others),
  zero network calls, zero cache misses; SIC codes spot-checked, all correct. 4 new
  tests; 561 pass (was 557), ruff/bandit clean. Real run: Tier E matched 2,856/4,321 ->
  2,878/4,321 (+22); all 24 quantified names confirmed resolved. Resolved-CIK era rows
  14,160 -> 14,207 (+47); distinct CIKs resolved 8,625 -> 8,645; manual-research
  worklist 11,166 -> 11,119 eras, 146.9M -> 144.5M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: `edgar_company_search_match._search_query_variants` now also tries an
  abbreviation-expanded form of every query (`QUERY_ABBREVIATION_EXPANSIONS`: `"COS"` ->
  `"COMPANIES"`, `"HLDGS"` -> `"HOLDINGS"`, `"INTL"` -> `"INTERNATIONAL"`). EDGAR's
  company search is a literal string-prefix match against the real registered name, and
  these three abbreviations (unlike `"CORP"`/`"INC"`/`"CO"`) aren't themselves a
  character-prefix of their spelled-out form, so the search found nothing at any
  truncation level even though the real registrant was an exact, unambiguous match once
  the right string was searched (`"MICHAELS COS INC/THE"` vs EDGAR's own `"Michaels
  Companies, Inc."`). Expanding the search query alone wasn't sufficient — `_names_match`
  needed the identical substitution applied during validation too, since `"COS"` isn't a
  string-prefix truncation of `"COMPANIES"` either; a regression test against the real
  Michaels case caught this gap before shipping. 4 new/changed tests; 557 pass (was
  553), ruff/bandit clean. Real run: Tier E matched 2,843/4,322 -> 2,856/4,321 (+13);
  13 of 17 sampled names confirmed correct via `eras_sector_enriched.parquet`. Resolved
  -CIK era rows 14,130 -> 14,160 (+30); distinct CIKs resolved 8,612 -> 8,625;
  manual-research worklist 11,196 -> 11,166 eras, 149.2M -> 146.9M trade rows.
  `[CA][IV][REH][CDiP][KBT]`

- fix: `sec_name_cik_lookup.normalize_name` now drops the spelled-out word `"AND"` the
  same way a literal `"&"` already vanishes under punctuation-stripping
  (`JOINER_WORDS`), filtered anywhere in the token stream. `"PETCO HEALTH AND WELLNESS
  CO"` (OpenFIGI) vs SEC's own `"Petco Health & Wellness Company, Inc."` was the
  motivating case — an exact registrant match that failed purely on this asymmetry.
  Shared by Tier D and Tier E; replayed the entire SEC current-listings index under old
  vs. new normalization: zero new ambiguous-name collisions. Cache-only Tier E
  quantification: 4 of 16 `"AND"`-containing unresolved names newly resolve (33
  `"&"`-containing names: zero, all blocked by unrelated ambiguity); all 4 spot-checked
  against SEC's live submissions payload. 4 new tests; 553 pass (was 549), ruff/bandit
  clean. Real run (shared infrastructure, so Tier D also gained matches beyond the
  narrow Tier E quantification): resolved-CIK era rows 14,107 -> 14,130 (+23); distinct
  CIKs resolved 8,607 -> 8,612; manual-research worklist 11,213 -> 11,196 eras, 150.7M
  -> 149.2M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: widen `sec_name_cik_lookup.JURISDICTION_SUFFIX` from an exact 2-letter trailing
  code (`/DE`, `/TX`) to any trailing `/WORD`. `BITFARMS LTD/CANADA` traced the gap:
  every one of the 22 unresolved names carrying a trailing `/WORD` is either SEC's
  `"/THE"` sorting artifact (`"EASTERN CO/THE"` = "The Eastern Company"), a `"/NEW"`
  successor tag, or a full state/country name (`/CANADA`, `/AUSTRALIA`, `/MISS`,
  `/OKLA`, `/OHIO`) — never part of a registrant's actual name. Since this touches
  `normalize_name` itself (shared by Tier D's bulk index, not just Tier E), replayed the
  entire SEC current-listings index under both patterns: zero new ambiguous-name
  collisions. Quantified Tier E yield cache-only: 28 names newly resolve. 4 new tests;
  549 pass (was 545), ruff/bandit clean. Real run: Tier E matched 2,823/4,339 ->
  2,848/4,334 (+25); 11 newly-matched names spot-checked by hand, all correct. Distinct
  CIKs resolved 8,589 -> 8,607; manual-research worklist 11,278 -> 11,213 eras, 152.5M
  -> 150.7M trade rows. `[CA][IV][REH][CDiP][KBT]`

- fix: add three ADR-suffix descriptor-pattern variants to
  `sec_name_cik_lookup.DESCRIPTOR_PATTERNS` (shared by Tier D and Tier E) — a
  differently-abbreviated `"SPONS ADR"` sibling of the existing `"SPON ADR"`, the fully
  spelled-out `"SPONSORED ADR"`, and a space between the hyphen and `"ADR"` (widening the
  old tight `-ADR$` pattern). Found tracing the worklist's top ADR-shaped rows (`SONY
  CORP-SPONSORED ADR`, `SIBANYE GOLD LTD-SPONS ADR`, `BRASKEM SA-CLASS A- ADR`), same
  abbreviation/spacing-variant category as Phase 8/9/12's earlier descriptor fixes.
  Quantified cache-only first: 11 names resolve immediately, 13 more blocked purely by
  cache misses (including the two motivating examples) — genuinely needed a live run to
  learn the true yield. 3 new test cases; 545 pass (was 542), ruff/bandit clean. Real
  run: Tier E matched 2,804/4,339 -> 2,823/4,339 (+19, confirming real additional yield
  beyond the cache-only floor). `SONY CORP-SPONSORED ADR` -> Sony Group Corp (SIC 3651),
  `SIBANYE GOLD LTD-SPONS ADR` -> Sibanye Gold Ltd (SIC 1040) — both correct;
  `BRASKEM SA-CLASS A- ADR` correctly stayed unresolved (none of its EDGAR candidates
  carry a real SIC). All 76 ADR-shaped names in the matched population spot-checked —
  no false positives. Distinct CIKs resolved 8,572 -> 8,589; manual-research worklist
  11,300 -> 11,278 eras, 154.6M -> 152.5M trade rows. `[CA][IV][REH][CDiP][KBT]`

- docs: extract `edgar_company_search_match.py`'s accumulated phase-by-phase design
  history (Phase 5-22, ~265 lines) out of the module docstring into
  `docs/EDGAR_COMPANY_SEARCH_MATCH_DESIGN.md` verbatim, replacing it with a concise
  technical summary of the current search/validation/tie-break/rejection/lead mechanisms
  and why each is safe. File 767 -> 559 lines (still over the 300-line CSD review
  threshold, but the remaining bulk is real code plus genuinely necessary per-function
  documentation, not narrative). Docstring-only change; 542 tests still pass, ruff clean,
  no behavior change. `[CA][CDiP]`

- feat: tolerate OpenFIGI's 28-character `identity_issuer` truncation in
  `edgar_company_search_match`'s name validation — the same gap Phase 9 already closed for
  Tier D (`sec_name_cik_lookup._is_prefix_relation`), never carried over to Tier E. EDGAR's
  own search already tolerates a truncated query (literal prefix matching finds the real
  registrant regardless), but exact-normalized-equality validation was rejecting the one
  real candidate it found anyway. Built the obvious fix (reuse `_is_prefix_relation`
  directly) and quantified 562 new matches cache-only, then caught two real, confirmed
  false positives before shipping via random-sampling the result set: `"TPG Pace Holdings
  Corp."` normalizes down to just `"TPG PACE"` (both `"Holdings"` and `"Corp."` are legal
  suffixes) and spuriously prefixed the unrelated sibling SPAC `"TPG Pace Beneficial
  Finance Corp."`; `"Prime Number Holding Ltd"` similarly collapsed to `"PRIME NUMBER"` and
  spuriously prefixed `"Prime Number Acquisition..."` — both real instances of the
  2020-2022 SPAC boom's pattern of one sponsor launching many similarly-named vehicles from
  a shared short prefix. That branch is only safe in Tier D because it additionally
  requires uniqueness across the *entire* SEC index; Tier E validates one
  already-EDGAR-searched candidate at a time with no equivalent check. New
  `_is_safe_final_token_truncation` keeps only the narrower "same token count, exact match
  on every token but the last" sub-case — a genuine mid-word cutoff of the final word only,
  never an entirely extra trailing word. Deliberately does not recover this fix's own
  original motivating example (`"INTERCEPT PHARMACEUTICALS IN"`, a whole extra token, not
  a same-position partial truncation) — no structural way to tell truncation noise apart
  from a real distinguishing word, so it stays unresolved rather than risk the unsafe
  branch. Re-quantified: 345 names under the safe rule (871 under the rejected broader
  rule); 80 fresh random samples of the safe-only result set found zero remaining false
  positives. 5 new tests; 542 pass (was 537), ruff/bandit clean. Real run: Tier E matched
  2,459/4,339 -> 2,804/4,339 (+345, exactly matching quantification — the largest
  single-phase yield this session); a fresh spot-check sample of 25 from the full matched
  population all correct. Distinct CIKs resolved 8,463 -> 8,572; manual-research worklist
  11,748 -> 11,300 eras, 161.1M -> 154.6M trade rows. `[CA][IV][REH][CDiP][KBT]`

- feat: add a filing-window-containment tie-break to `edgar_company_search_match` for
  genuine mid-era CIK successions the original disjoint-based tie-break can't resolve — e.g.
  `LAREDO PETROLEUM INC`'s original CIK (last filing 2019) vs. its holdco-reorg successor
  (`formerNames` carries the same name, now `Vital Energy, Inc.`, filing continuously
  2016-2025); both read `ACTIVITY_PLAUSIBLE` so the "exactly one plausible, others disjoint"
  rule can't separate them. New `_fully_contains_era` accepts the one candidate (among
  several plausible) whose own filing window fully spans the era — strictly stricter
  evidence than the "any filing lands inside" bar the single-candidate path and original
  tie-break already trust, so this never loosens acceptance, only resolves a narrower case.
  Labeled with a distinct `match_basis` (`filing_window_containment_tiebreak`). Deliberately
  doesn't resolve the sibling `LIFE STORAGE INC` shape (a REIT parent and its operating
  partnership, both filing continuously through and past the era — two legitimately
  co-existing entities, not a succession) since both candidates' windows fully contain the
  era there too; stays correctly ambiguous. Quantified cache-only first: 18 of 34 small
  (<=20-candidate) ambiguous ties resolve this way. 2 new tests; 537 pass (was 535),
  ruff/bandit clean. Real run: Tier E matched 2,441/4,339 -> 2,459/4,339 (+18, exactly
  matching quantification); all 18 spot-checked against known real companies via their
  resolved SIC — correct. Distinct CIKs resolved 8,448 -> 8,463; manual-research worklist
  11,783 -> 11,748 eras, 166.4M -> 161.1M trade rows. `[CA][IV][REH][CDiP][KBT]`

- feat: surface `blank_sic_lead_*` research-lead fields on the manual-research worklist for
  blank-SIC candidates with plausible filing activity — built first as auto-acceptance
  (`FIRST REPUBLIC BANK`, CIK 1132979, blank SIC, 42 filings spanning 2004-2024 covering its
  era, looked like strong evidence to accept), but auditing the resulting matches before
  shipping found the signal too weak: of a 34-name quantified population, roughly half had
  `entityType="other"` and zero substantive filings ever, their only history being
  ownership-disclosure forms (SC 13G, Form 3/4/5, 13F-NT) any unrelated party can file
  regardless of whether the CIK was ever the real operating entity — and tightening to
  require a substantive filing would have excluded `FIRST REPUBLIC BANK` itself too
  (plausibly a Section 12(i) case: its real 10-Ks are filed with its banking regulator, not
  SEC). No reliable way to distinguish "genuinely correct, files elsewhere" from
  "coincidental secondary filer" exists in this repo's data, so auto-acceptance was
  abandoned; redesigned as informational-only (mirrors the already-shipped `identity_disproven`
  pattern) — `blank_sic_lead_cik`/`_name`/`_high_confidence` surfaced as metadata, never
  changing `match_status`/`matched_cik`. New `sec_sic_client.SUBSTANTIVE_FORMS` distinguishes
  genuine operating/registration disclosure from ownership-disclosure forms for the
  confidence flag. 12 new tests; 535 pass (was 531), ruff/bandit clean. Real run caught a
  second real bug before it shipped: a lead found at a narrower query level was silently
  dropped when a later, broader query hit the candidate-count cap and returned early without
  carrying it forward — losing the `FIRST REPUBLIC BANK` lead itself. Fixed, regression test
  added, rerun: 34 leads found (12 high-confidence), match outcomes and CIK-resolution counts
  fully unchanged (informational-only, as designed). `[CA][IV][REH][CDiP][KBT]`

- feat: surface `identity_disproven` on the manual-research worklist — a name whose Tier E
  single-candidate match was proven filing-activity-disjoint (Phase 16) now carries that proof
  through to the worklist instead of staying a silent internal rejection. Root case: `UTX` (real
  ticker for United Technologies Corp, 919K trade rows) carries an OpenFIGI-asserted
  `identity_issuer` of `"ULTRATREX INC-A"`, a real but unrelated shell — OpenFIGI's ticker-keyed
  `/v3/mapping` isn't date-aware and now resolves `UTX` to whoever currently holds that ticker
  string, the same current-listing bias this project has hit at every other layer, one step
  further upstream (at the identity assertion itself, not CIK resolution). No available data
  source can recover the correct name for this case, but the worklist can now warn a researcher
  off it rather than presenting a plausible-looking wrong name. New `identity_disproven` field on
  `match_issuer_name`'s result (purely additive, no matching-logic change), threaded through
  `build_edgar_company_search_matches.py`, a new `apply_identity_disproven` side-channel in
  `sector_enrichment_inputs.py` that never touches `resolved_cik`/`cik_source`, and surfaced as a
  worklist column, summary count, and struck-through marker in the top-rows report. 8 new tests;
  522 tests pass (was 514), ruff/bandit clean. Real run confirmed byte-identical match outcomes
  except the new field: 82 names / 100 worklist eras flagged. `[CA][IV][REH][CDiP][KBT]`

- fix: gate `edgar_company_search_match`'s single-candidate accept on filing activity, closing
  the one path the filing-activity guard never covered — a lone validated candidate was accepted
  on name+SIC alone, filing history unchecked, even when provably disjoint from the era. Audited
  the 2,515 then-`matched` names cache-only (zero network calls): 82 provably disjoint (e.g.
  `AETNA INC` -> CIK 1013761, filings ending 2015 for an era starting 2016-12-12 — the real
  operating Aetna for those eras is a different CIK, 1122304), 42 more `ACTIVITY_UNKNOWN`
  (correctly left alone, same "quiet filer" reasoning the tie-break already applies). New
  `_provably_disjoint` rejects and falls through to a shorter query instead of returning a
  confidently-wrong match — lets the existing tie-break resolve some of the 82 to the *correct*
  CIK once the wrong one stops shadowing it, rather than just losing the match. 5 new tests,
  including the Phase-14 regression test rewritten to assert the new (correct) behavior; 514
  tests pass (was 510), ruff/bandit clean. Real run (two passes, second clearing 8 transient
  fetch errors): all 82 cleared out of `single_validated_candidate` — 8 resolved to a different,
  correct CIK via the tie-break (`EXTENDED STAY AMERICA INC` 1002579 -> 1581164 post-bankruptcy-
  reorg entity; `OSIRIS THERAPEUTICS INC` 912815 -> 1360886), 45 honestly `no_validated_match`,
  29 honestly `ambiguous_candidates`, zero left wrongly matched. Tier E matched 2,515/4,339 ->
  2,441/4,339 (-74, expected — correctness over coverage); distinct CIKs resolved 8,517 -> 8,448;
  manual-research worklist 11,683 -> 11,783 eras, 162.8M -> 166.4M trade rows.
  `[CA][IV][REH][CDiP][KBT]`

- feat: raise `edgar_company_search_match.MAX_CANDIDATES_TO_VALIDATE` from 8 to 20, now that the
  filing-activity guard (previous entry) proves candidates can be validated safely at scale — the
  original cap guarded against wasted requests on implausibly generic queries, not against
  validating more candidates being unsafe (validation is exact-match; a wrong candidate simply
  fails to validate). Genuinely unquantifiable for free first (unlike every other phase this
  session): names with 9-20 candidates were never validated at all under the old cap, so nothing
  sat in the cache to replay. Shipped as a real ~19-minute live SEC run. 2 tests updated to derive
  their over-cap candidate count from the real constant instead of a hardcoded `9`; 510 tests still
  pass, ruff/bandit clean. Real run: Tier E matched 2,495/4,339 -> 2,515/4,339 (+20); distinct CIKs
  resolved 8,500 -> 8,517; manual-research worklist 11,707 -> 11,683 eras, 169.7M -> 162.8M trade
  rows. Resolved the two running examples this module's own docstring has cited since Phase 5/7/11
  as "correctly staying unresolved" — `CFLT` (-> the real Confluent, Inc., CIK 1699838) and `MYLAN
  NV` (-> CIK 69499) — purely because their candidate counts had never fit under the old cap.
  `[CA][IV][REH][CDiP][KBT]`

- feat: add a filing-activity tie-break to `edgar_company_search_match` (Tier E) for genuine 2-way
  name collisions between real registrants — e.g. the real Continental Resources, Inc. (CIK 732834,
  ticker `CLR`) vs an unrelated same-named junior-mining shell whose last SEC filing was a 2013
  voluntary deregistration. `sec_sic_client.fetch_filing_activity` reads `filings.recent`/
  `filings.files` from the same already-fetched submissions payload `fetch_sic` uses (zero new
  network cost); a candidate is only accepted when every tied candidate gets a definite
  plausible/disjoint verdict against the era's date span and exactly one is plausible — a candidate
  whose history merely brackets the era without a filing inside it stays `unknown`, never rejected.
  Supersedes a reverted prior attempt using SEC's `tickers` field, which yielded 0 real matches
  since it only reflects current listing state. 16 new tests; 510 pass (was 494); ruff/bandit
  clean. Real run: Tier E matched 2,453/4,342 -> 2,495/4,339 (43 via the new tie-break); distinct
  CIKs resolved 8,470 -> 8,500; manual-research worklist 11,791 -> 11,707 eras, 180.8M -> 169.7M
  trade rows. All 43 newly-resolved matches spot-checked against known real companies (Raytheon,
  CIT Group, Mead Johnson Nutrition, Nuance Communications, Sealed Air, Callon Petroleum, IAC,
  Rexnord, Vivint Smart Home, GCI Liberty, MB Financial, Renewable Energy Group, Welbilt, among
  others) — all correct. `[CA][IV][REH][CDiP][KBT]`

- perf: parallelize the test suite with `pytest-xdist` (`-n auto` in the default
  `addopts`, so the canonical `uv run -m pytest -q` command runs parallel with no flag
  change needed). Verified safe first: every test's file I/O is `tmp_path`-scoped, no
  test `chdir`s the process, and no test mutates a shared real path or unguarded env var.
  A real, if latent, test bug surfaced immediately on the first parallel run —
  `test_workflow_emits_structured_progress_logs` set `caplog`'s level on the stale
  pre-`utils/legacy/` reorg logger name (`"utils.sec_high_impact_workflow"` instead of
  the real `"utils.legacy.sec_high_impact_workflow"`); it only ever passed under strict
  serial execution because an earlier test's global root-logger level (mutable,
  process-wide) happened to leak through in that fixed order. Fixed the logger name, not
  the symptom. Wall-clock: 494 tests, ~10.8s serial -> ~6.5s parallel on this machine. All
  494 tests pass 3x in a row post-fix; ruff/bandit clean. `[PA][REH][CDiP]`

- fix: tolerate two spacing variants in `sec_name_cik_lookup` normalization that were blocking
  otherwise-exact matches — `DESCRIPTOR_PATTERNS`' `-CLASS [A-Z]$` pattern now mirrors the
  already-tolerant `-CL A` pattern's spacing (`"SWEETGREEN INC - CLASS A"`, `"FIRST DATA CORP-
  CLASS A"`), and both patterns now also consume a space before the hyphen, closing a
  trailing-space artifact the original `-CL A` fix left behind (`"UCP INC - CL A"`).
  `JURISDICTION_SUFFIX` now tolerates a space between the slash and the state code (`"Alight Inc.
  / DE"`, as returned by SEC's own submissions payload), not just the tight `"/DE"` form. Found by
  replaying the actual `match_issuer_name` function against real worklist names rather than
  eyeballing candidate lists by hand — an earlier manual trace nearly mis-diagnosed one case
  (`HZNP`) as an unrelated `PLC`-suffix gap. Quantified from the existing request cache (zero new
  network calls): 15 names flip to a validated match. 6 new tests; 494 pass (was 488); ruff/bandit
  clean. Real run: Tier E matched 2,438/4,342 -> 2,453/4,342; distinct CIKs resolved 8,455 ->
  8,470; manual-research worklist 11,817 -> 11,791 eras, 187.7M -> 180.8M trade rows. Also traced,
  but deliberately left unfixed pending a ticker-based disambiguator: `normalize_name` treats
  "GROUP" as a droppable legal suffix, causing a real false-ambiguity collision between an
  unrelated shell (`"Continental Resources Group, Inc."`) and the real Continental Resources
  (`CLR`). `[CA][IV][REH][CDiP][KBT]`

- feat: drop `edgar_company_search_match.MIN_QUERY_WORDS` from 2 to 1 — a name already exactly 2
  words after descriptor-stripping (`"HOLOGIC INC"`, `"ZENDESK INC"`, `"ANAPLAN INC"`) could never
  truncate further under the old floor, so a literal-prefix mismatch against EDGAR's real
  registrant punctuation left it with zero candidates at every query tried (527 names/1,800
  eras/58.7M trade rows, the largest remaining worklist bucket). Live-verified before changing
  anything that the risk the floor was guarding against (the documented `CFLT`/`CONFLUENT`
  same-name-shell collision) is already handled by the existing SIC-must-exist guard, not the word
  count: 1-word queries for `HOLOGIC`/`ZENDESK`/`ANAPLAN` each found a real single candidate, with
  `HOLOGIC`'s blank-SIC unrelated-entity hit correctly rejected rather than accepted; re-checked
  `CONFLUENT` itself live and confirmed it now returns 9 candidates (over the validate cap), so
  `CFLT` still correctly stays unresolved via that separate guard. 3 new tests + 1 existing test
  updated; 488 pass (was 485); ruff/bandit clean. Real run (54m20s wall-clock, genuinely
  rate-limited): `no_candidates` 527 -> 54; `ambiguous_candidates` 263 -> 1,348 (the anticipated
  trade-off — a broader query surfaces real ambiguity more often, correctly left unresolved rather
  than guessed); `matched` 2,287 -> 2,438; distinct CIKs resolved 8,351 -> 8,455; manual-research
  worklist 12,007 -> 11,817 eras, 210.3M -> 187.7M trade rows. `[CA][IV][REH][CDiP][KBT]`

- feat: extend `edgar_company_search_match` (Tier E) to validate a candidate against SEC's
  `formerNames` history, not just its current registrant name — companies that renamed or merged
  since an era's ticker was active (`"CABOT OIL & GAS CORP"` -> now `"Coterra Energy Inc."`) were
  finding the right single-candidate CIK and then failing validation purely because the current
  name doesn't match. `sec_sic_client.fetch_sic` now surfaces `former_names` from the same
  already-fetched SEC submissions payload; the existing SIC-must-exist guard and
  2-validated-matches-is-ambiguous rule both still apply unchanged. Quantified first from the
  existing request cache (zero network calls): 515 names/724 eras/46.0M trade rows recoverable, 9
  names correctly staying ambiguous. Real run: only 21 new network requests (8,330 cache hits);
  Tier E matched 1,844/4,584 (40.2%) -> 2,287/4,342 (52.7%); distinct CIKs resolved 8,276 -> 8,351;
  manual-research worklist 12,691 -> 12,007 eras, 245.8M -> 210.3M trade rows. 485 tests pass (was
  480); ruff/bandit clean. `[CA][IV][REH][CDiP][KBT]`

- feat: add a word-boundary prefix-match fallback to `sec_name_cik_lookup.match_by_name` (Tier D),
  covering OpenFIGI's 28-character `name`-field truncation (sometimes mid-word) and un-expanded
  Bloomberg abbreviations (`HLDGS`, `INTL`) left over after normalization. Unambiguous only: ≥2
  tokens on the shorter side, exactly one distinct CIK across every candidate satisfying the
  relation. Guards a real false-positive risk found while building it — SPAC sequel numbering
  (`"...Corp II"` vs `"...Corp III"`) is a genuinely different company even though `"II"`
  string-prefixes `"III"` — via a Roman-numeral-remainder check. Quantified first: 220 names/~21M
  trade rows recoverable among names whose ticker was independently confirmed current-SEC-listed;
  50 genuine ticker-reuse cases (`IAC`, `USEG`) correctly stayed unmatched. Real run (`--skip-fetch`,
  zero network calls): distinct CIKs resolved 8,201 -> 8,276; manual-research worklist 13,131 ->
  12,691 eras, 264M -> 245.8M trade rows. 480 tests pass (was 475); ruff/bandit clean.
  `[CA][IV][REH][CDiP][KBT]`

- feat: extend `sec_name_cik_lookup.DESCRIPTOR_PATTERNS` to cover a bare trailing `-A`/`-B`
  share-class letter (`"EVERPURE INC-A"`) and the `"- CL A"` spacing variant
  (`"ROYALTY PHARMA PLC- CL A"`), both visible at the top of the refreshed worklist after the Tier
  E recall fix. Quantified first: 599 rows (29.9M trade rows) with the bare-letter form, 23 rows
  (4.1M trade rows) with the spacing variant. Improves both Tier D and Tier E, since both share
  `strip_security_descriptors` — `PSTG` resolved immediately through Tier D alone, no live search
  needed, since its real current name was already in SEC's current-listings file and the `-A`
  suffix was the only blocker. Real run: Tier D resolved 24 more CIKs / 106 more eras with zero
  network calls; a fresh Tier E pass then rose 1,680/4,627 (36.3%) -> 1,844/4,584 (40.2%). Distinct
  CIKs resolved 8,085 -> 8,201; eras with real SIC+sector 11,150 -> 11,466 (31.1%);
  manual-research worklist 13,448 -> 13,131 eras, 292M -> 264M trade rows; top-500 volume
  concentration 83.0% -> 83.4% `[CA][IV][REH][CDiP][KBT]`

- feat: fix Tier E's EDGAR search-recall gap (progressive truncation + validate-among-candidates)
  and a jurisdiction-tag bug in `sec_name_cik_lookup.normalize_name` that also silently fixed Tier
  D for the same names (`CORZ`). A live smoke test before the full run caught a real false-positive
  risk the fix itself introduced — a genuine SEC name collision between the real Confluent, Inc.
  (CIK 1699838, SIC 7372) and an unrelated same-named shell (CIK 1171179, blank SIC) that plain
  normalized-name matching can't tell apart — fixed by requiring a real SIC on record before
  accepting any name match, free since it's already fetched during validation. A second, unrelated
  bug was caught mid-run: rerunning the EDGAR search over only the residual unresolved pool and
  overwriting its output silently dropped the previous run's 969 matches (`reconcile_cik` rebuilds
  fresh from that file every run); fixed by re-including any name Tier E previously resolved in the
  search population so every run recomputes a complete table, not an eroding one. Real run (4,627
  names, mostly cache hits): EDGAR matches 969/4,453 (21.8%) -> 1,680/4,627 (36.3%); distinct CIKs
  resolved 7,546 -> 8,085; eras with real SIC+sector 10,070 -> 11,150 (30.2%); manual-research
  worklist 14,491 -> 13,448 eras, 378M -> 292M trade rows; top-500 volume concentration 78.7% ->
  83.0%. Of the original spot-checked top-10 worklist rows, 7/9 with any name in the pipeline now
  resolve correctly (`ATVI`, `X`, `BK`, `FTCH`, `CORZ`, `PXD`); only `PSTG`/`HOLX` (genuine EDGAR
  search misses) and `GPS` (no name anywhere in the pipeline) remain `[CA][IV][REH][CDiP][KBT]`

- feat: backfill `identity_issuer` from IEX's own entity snapshots and detect ticker
  renames/still-active-under-original-symbol via SEC's current ticker list — closes a real gap a
  worklist spot-check surfaced (`GPS`→`GAP`, `BK`→`BNY`, `PSTG`→`P` were misclassified as
  delisted; `CORZ`'s end date was a stale vendor-window artifact, not a real event). Root cause:
  OpenFIGI's ticker-keyed lookup is current-listing-biased (same blind spot as Tier C, one layer
  upstream) — a renamed-away ticker string returns zero FIGI matches, so `identity_issuer` never
  gets populated. `utils/sector_enrichment_inputs.load_iex_fallback_names`/
  `apply_iex_fallback_issuer` backfill it from `iex_latest_issuer` (already-ingested local data,
  zero network cost) without ever overwriting a real assertion. `utils/ticker_continuity.py` reads
  `tickers`/`exchanges` from the same SEC submissions payload already fetched for SIC (zero
  additional network cost) and derives `continuity_status`
  (`terminal`/`still_active_same_symbol`/`renamed_or_successor`) per era. Real run (17 network
  requests, mostly cache hits): `sec_name_matched` 1,948 -> 2,015; manual-research worklist 14,559
  -> 14,491 eras, 389M -> 378M trade rows; `has_googleable_name` rows 5,155 -> 6,513. Across the
  whole universe, `continuity_status` classified 740 eras `renamed_or_successor` and 7,915
  `still_active_same_symbol` — a signal that was structurally invisible before. Diagnosed but not
  yet fixed: `CFLT`/`CORZ`/`PXD` still fail to resolve due to a separate Tier E search-recall gap
  (EDGAR's literal prefix-match search rejects the raw OpenFIGI/IEX name; a shorter truncated
  query finds the right CIK) `[CA][IV][REH][CDiP][KBT]`

- feat: add EDGAR company-name-search CIK resolution (`sector_cik_reconcile.py` Tier E) for
  issuers no longer in SEC's current listings at all — genuinely deregistered/merged/dissolved
  companies Tier D structurally can't reach. `utils/sec_company_search_client.py` calls EDGAR's
  classic `browse-edgar` company search (confirmed live to return historical/inactive
  registrants) through `CachedPrimaryClient.get_json()`'s new backward-compatible
  `parse_response`/`is_negative` hooks for non-JSON responses; `utils/edgar_company_search_match.py`
  accepts a match only when exactly one candidate's actual registrant name validates against the
  query name (rejected a real single-candidate false lead — `180 Life Sciences Corp` → a
  wrong-company hit — on live data); `utils/build_edgar_company_search_matches.py` batches it over
  every unique unresolved issuer name, rate-limited, and now survives a transient SEC 5xx on one
  name (`fetch_error` status, batch continues) after the first live run hit a real `503` ~10
  minutes in and lost all in-progress results before this fix. Real run: 969/4,453 unique names
  matched (21.8%); manual-research worklist dropped 15,882 -> 14,559 eras (492M -> 389M trade
  rows) `[CA][IV][REH][CDiP][KBT]`

- feat: add a descriptor-stripping fallback to `utils.sec_name_cik_lookup.match_by_name` — strips
  trailing Bloomberg/OpenFIGI security-descriptor suffixes (`-CW23`, `-ADR`, `W/I`, `-CLASS A`, …)
  before a second exact-match attempt against SEC's current company-name list; still strict exact
  matching, no fuzziness added. Recovers 299 more era rows (35.8M trade rows). A token-subset/fuzzy
  matcher was evaluated and rejected after it produced a real wrong-company match on live data.
  Manual-research worklist: 16,181 -> 15,882 eras, 528M -> 492M trade rows `[CA][IV][REH][CDiP][KBT]`

- feat: shrink the sector manual-research worklist by automating what didn't need to be manual —
  `utils/build_openfigi_stable_universe.py` extends OpenFIGI classification to the
  `stable_candidate`/`ipo_or_new_listing_candidate` universe (11,244 eras, 43.3% funds/ETFs), and
  `utils/sec_name_cik_lookup.py` adds a new confidence tier (`sector_cik_reconcile.py` Tier D)
  matching an era's OpenFIGI-asserted issuer name against SEC's already-fetched company-name list
  with zero new network calls, rejecting ambiguous matches rather than guessing. Live re-run (6,562
  distinct CIKs, zero errors): eras with a real SIC+sector rose 6,836 -> 8,417; the manual-research
  worklist dropped 29,597 eras/1.12B trade rows -> 16,181 eras/528M trade rows (45% reduction), with
  11,767 eras now correctly excluded as funds rather than treated as research targets
  `[CA][IV][REH][CDiP][KBT]`

- feat: land SIC/sector classification's live fetch orchestration (`utils/build_era_sector_enriched.py`)
  and the no-CIK manual-research worklist (`utils/build_sector_manual_research_worklist.py`), and run
  both for real — 6,087 distinct CIKs fetched from SEC's submissions endpoint at ~3.3 req/sec with
  zero errors in ~39 minutes, yielding 6,836 eras (18.5% of the 36,866-era universe) with a real SIC
  and sector at a 93.9% fill rate on resolved CIKs; the 29,597-era no-CIK remainder is now a ranked
  manual-research worklist, 15,762 rows of which already carry a googleable OpenFIGI-asserted issuer
  name `[CA][IV][REH][CDiP][KBT]`

- feat: add the offline groundwork for SIC/sector classification — `utils/sic_division_table.py`
  (the standard public 10-division SIC rollup), `utils/sector_cik_reconcile.py` (reconciles the
  three previously-unreconciled CIK sources into one confidence-tiered best-CIK-per-era table,
  strictly scoped so a current-listing ticker match is never applied to a dead-ticker review
  class), and `utils/sec_sic_client.py` (a thin SIC/`sicDescription` fetcher reusing
  `resolution_v2_network.CachedPrimaryClient`'s existing cache/retry/rate-limit machinery with
  the identical cache-key shape `resolution_v2_sec.py` already uses, so any CIK the live SEC-lane
  resolver already fetched is a free cache hit). `canonical_identity_join.py` gained an additive
  `identity_source_url` column to recover CIKs embedded in `legacy_historical_override` facts'
  archive URLs. Verified against real production data: reconciled Tier-C coverage matches the
  independently-confirmed ground truth almost exactly (stable_candidate 2,330/2,872, `ipo_or_new_
  listing_candidate` 4,124/8,372 exactly); ~6,087 distinct CIKs identified for the fetch step.
  No live SEC fetch/join orchestration yet — that, the manual-research worklist, and docs with
  real (not estimated) coverage numbers land in a follow-up PR. `[CA][IV][REH][CDiP][KBT]`
- feat: wire the canonical confidence-tiered identity/event store into `dead_ticker_review_queue.parquet` and `unresolved_priority_queue.parquet` via a shared `utils/canonical_identity_join.py` helper, fixing both reports' ~10-day drift from the OpenFIGI pillar (legacy columns still showed the pre-OpenFIGI 364 manually-verified / 1,686-era regex fund count while the canonical store already held 818/1,580/14,179 tiered facts and a 7,395-era authoritative fund census); the priority queue now excludes 10,277 eras a usable canonical fact already covers, dropping its true unresolved count from a legacy-only 12,431 to 4,929 `[CA][REH][CDiP][KBT]`
- feat: add `utils/build_truly_missing_eras_by_year.py`, a year-by-year (by `first_day`) breakdown of the 10,368 ticker eras with no usable canonical identity fact (244.1M trade rows), with a top-10-by-volume sample per year and an explicit left-censoring caveat for the TOPS capture floor (2016-12-12) `[CA][CDiP][KBT]`
- chore: archive the narrative-first SEC resolution lane (46 files: three iteration runners plus EDGAR/SEC evidence, workplan, and text-scoring stage modules) to `utils/legacy/`, decided by parsing actual import/subprocess references rather than guessing — it plateaued at ~1% yield per `docs/EVENT_CATALOG_RESOLUTION_PLAN.md` but still produced all 818 SEC-grade `verified` facts and remains fully runnable at its new path; one real cross-boundary dependency (`derivative_identity_resolution.py` needed two generic helpers from the archived `sec_terminal_text_evidence.py`) was resolved by moving those helpers into the shared `sec_identity_evidence.py` module instead of keeping the whole lane at the top level `[CA][CSD][CDiP][KBT]`
- feat: add era×identity enriched product joining tiered identity/event facts onto all 36,866 symbol eras with a default-usable view (verified+corroborated+non-contested asserted: 15,254 eras / 790.2M trade rows) and derived era spans `[CA][KBT]`

- feat: apply OpenFIGI era-binding facts into the canonical store as confidence tiers (`corroborated` 1,580, `openfigi_asserted` 14,179 with 1,323 `contested` quarantines) plus 363 Form 25 event candidates; dry-run-first idempotent apply tool, SEC-verified facts untouched `[CA][IV][REH][SFT][KBT]`

- feat: stage OpenFIGI era-binding identity candidates (15,759 eras, 89% of the unresolved baseline, corroboration-tiered) plus 363 Form 25 event candidates as review-only V3 facts; nothing auto-applies `[CA][IV][SFT][KBT]`
- feat: add keyed OpenFIGI full-universe identity enrichment (`includeUnlistedEquities` recall unlock, 67.5% symbol match) with authoritative instrument census — fund_etf is 29.35% of eras, ~4.5× the regex estimate `[CA][IV][KBT]`
- feat: add SEC Form 25 event-catalog probe (9,691 filings, display-name/issuer/security-name ticker binding) with per-class era coverage reporting `[CA][IV][KBT]`

- docs: persist the revised entity-resolution methodology (OpenFIGI keyed identity pillar + evidence-first event catalog) in `docs/EVENT_CATALOG_RESOLUTION_PLAN.md`, with pointers from the dead-ticker workflow doc; OpenFIGI full-universe enrichment approved as Phase 1 `[CDiP][KBT][AS]`

- feat: add a canonical identity-verified/event-unproven queue with deterministic volume ranking, identity fact/date joins, and mismatch gates; current queue is 676 eras / 267.6M trade rows and its top 200 covers 229.2M `[CA][IV][PA][CDiP]`
- fix: include migrated fact IDs in V3 stage identity so changed workplans/evidence cannot silently reuse a completed stale stage `[REH][RM][KBT]`
- fix: harden V3 endpoint-event gates after a rejected 2,000-request dry run: separate terminal and symbol-change vocabulary, reject prospective/generic-effective clauses, require same-clause old/new ticker and date proof, and block unconfirmed symbol changes from falling through as delistings `[IV][REH][SFT][KBT]`
- docs: reconcile the quarantined-era Pareto queue, V3 local audit, rejected 26-event experiment, and 11 canonical-only V2 event records requiring review before apply `[CDiP][KBT][PA]`
- feat: remigrate the V2 resolution fact store onto the quarantined era build via a
  derived old→new `symbol_era_id` remap artifact (tiered exact/first-day/last-day
  matching, ambiguity-abort); legacy overrides, ledger, holds, and workplan attempts are
  translated at read time, rows on vanished eras drop with counts, and overrides on
  vanished eras abort. Cohort 26,184→25,622 eras; 818 verified identities, 127 verified
  events, 237 candidates, 454 holds preserved with zero loss; 448 weekend micro-era
  ledger closures retired; V1 store archived to `data/resolution-v1-archive/` `[CA][IV][REH][KBT]`
- fix: drop uncovered legacy era ids instead of passing them through on remap — a
  vanished old id can collide with an unrelated same-symbol era in the new build and
  misattach ledger closures (432 collisions avoided) `[REH][KBT]`
- feat: add review-only symbol-change (rename) candidate lane pairing era boundaries by
  mutual-heaviest volume recapture; recovers all 8 seed renames (FB→META … COG→CTRA) in
  the top 47 of 334 candidates from 4.6M raw pairs; IEX/SEC enrichments regenerated
  against the quarantined era build `[CA][IV][KBT]`
- fix: replace the dead `CANCEL`/`CORRECTION` sale-condition regex (unmatchable against
  parser-emitted conditions) with documented default odd-lot exclusion, real-condition test
  fixtures, and `--include-odd-lots`; `FILTER_VERSION` bumped to `v2`, existing per-second
  Parquet treated as unreconciled `[REH][IV][KBT]`
- fix: apply Trade Break messages in daily bars via `trade_id` anti-join with a
  `trade_break_row_count` summary metric; corpus measurement found 160 breaks across 6.6B
  trades (0.000002%), so historical bars impact is negligible `[REH][IV][PA]`
- fix: count `--limit-days` in trading days, tolerate corrupt days without aborting
  multi-month runs, and exit non-zero when zero days process or any day fails `[REH][KBT]`
- fix: dedupe per-second trades on `trade_id`+`symbol` only and log collisions as a
  data-quality metric, closing the retransmit/perturbed-timestamp duplicate path `[REH][IV]`
- fix: label out-of-hours timestamps as `unknown` session instead of the catch-all
  `after`/`pre` buckets `[REH][IV]`
- feat: add session-validity quarantine for weekend IEX test captures with manifest-driven
  exclusion in the stability audit and daily bars builders `[REH][IV][PA][CDiP]`
- fix: set the session trade-share floor to 5% after the initial 50% floor flagged 44 real
  2021-10..2022-02 weekdays; quarantined era rebuild removes 562 weekend micro-eras and the
  `20170826` end-date spike `[REH][PA][KBT]`
- feat: add the evidence-delta dead ticker resolution V2 program with canonical identity,
  event, observation, attempt, and research-decision facts; shared persistent cache/resume;
  hard-gated public-primary resolvers; independent gap queues; stable cohort staging; and
  zero-network apply `[CA][IV][REH][RM][SFT][PA][KBT][CDiP]`
- feat: migrate 364 identities, 127 verified events, 237 event candidates, 454 identity-only
  holds, 5,694 workflow closures, and 5,659 lifecycle attempts without rewriting legacy
  override inputs `[CA][REH][KBT]`
- fix: decode HTML/XML entities before tag removal and rank expanded date formats in the
  terminal-action sentence, recovering legacy `160`-corrupted date evidence `[REH][CSD]`
- fix: enforce subject/filer separation for Form 25, regulatory-rule date provenance,
  postponement blocking, stratified filing quotas, and two-source symbol-change confirmation
  `[REH][SFT][KBT]`
- fix: harden the global dual-sink logger with exact handler enforcement, rotating JSONL,
  required fields, bounded values, Rich tracebacks, millisecond local timestamps, and symbols
  `[REH][SFT][RM]`
- fix: bound V2 semantic date sentence scans for large SEC filings, replace applied
  research-decision projections instead of merging stale decision fact IDs, and reconcile
  recorded request totals to the actual source-request counter `[REH][PA][CA]`
- docs: record the live V2 SEC run using the approved User-Agent, including 32 applied facts,
  transport circuit-breaker stop, and unchanged rerun idempotency `[CDiP][KBT][RM]`
- feat: add resumable identity-first SEC resolution for high-impact ticker eras with conservative terminal and symbol-change import gates `[CA][IV][REH][RM][SFT][PA][CDiP]`
- feat: read overlapping historical SEC submissions shards with accession deduplication, cache reuse, and bounded retry backoff `[REH][RM][PA]`
- feat: add workplan automation-exhaustion reporting and filing-backed derivative security gates `[CA][REH][KBT][CDiP]`
- fix: emit structured progress events from the identity-first SEC runner so the Rich console and JSONL sink show active work before completion `[REH][KBT][CDiP]`
- feat: add standalone IEX parser parity benchmark harness and report generator `[CA][PA][CDiP]`
- feat: add HIST index parser and bounded `IEXTools` TOPS backfill workflow `[CA][RM][PA][CDiP]`
- feat: quarantine unknown parser message types with threshold-based runner failure `[REH][PA][CDiP]`
- feat: add IEXTools day-level parse/normalize debug probe for missing-day RCA `[CA][REH][PA]`
- feat: add backfill failure classification, summary generation, and resume/retry artifacts `[REH][CDiP][PA]`
- feat: retry corruption-style backfill day failures after scratch cleanup and fresh HIST link refresh `[REH][RM][PA][CDiP]`
- feat: add TOPS symbol stability audit for ticker-era continuity classification `[CA][KBT][PA][CDiP]`
- feat: add symbol-era outputs that split ticker observations at major gaps for point-in-time analysis keys `[CA][KBT][PA][CDiP]`
- feat: add resumable daily confirmed-trade OHLCV bars keyed by symbol era `[CA][PA][RM][CDiP]`
- feat: add stable long-window ticker-era universe report from confirmed daily bars `[CA][PA][KBT][CDiP]`
- feat: add stable universe daily-bar quality report before backtest panel construction `[REH][PA][KBT][CDiP]`
- feat: add cached OpenFIGI enrichment for symbol-stability review triage `[CA][IV][REH][SFT][PA][CDiP]`
- feat: add local IEX entity snapshot diff and enrichment layer for ticker-era listing evidence `[CA][KBT][PA][CDiP]`
- feat: add no-key SEC ticker/CIK enrichment for symbol eras `[CA][REH][PA][KBT][CDiP]`
- feat: add dead ticker review queue for unresolved historical identity work `[CA][REH][PA][KBT][CDiP]`
- feat: add manual historical identity overrides for verified dead ticker eras `[CA][REH][KBT][CDiP]`
- feat: add prioritized unresolved dead ticker review worklist `[CA][PA][KBT][CDiP]`
- feat: add dead ticker resolution template and EDGAR lead lookup helper `[CA][IV][REH][SFT][CDiP]`
- feat: add verified dead ticker manual override importer `[CA][IV][REH][SFT][CDiP]`
- feat: add EDGAR full-text fallback search for dead ticker resolution leads `[CA][IV][REH][KBT][CDiP]`
- feat: add dead ticker research routing fields for instrument-specific evidence paths `[CA][CSD][KBT][CDiP]`
- feat: add impact-weighted dead ticker resolution workplan with dry-run low-materiality ledger candidates `[CA][REH][PA][KBT][CDiP]`
- feat: add stable confirmed-trade daily panel with entity metadata and quality flags `[CA][PA][KBT][CDiP]`
- feat: add stable daily panel validation report for structural contract checks `[REH][PA][CDiP]`
- feat: add stable raw returns table with clean/dirty return flags `[CA][PA][KBT][CDiP]`
- feat: flag potential corporate-action-like jumps in the stable returns table `[REH][PA][CDiP]`
- feat: add streaming IEXTools price-column repair utility for pre-fix Parquet outputs `[REH][RM][PA][CDiP]`
- docs: record complete HIST TOPS day coverage through 2026-06-22 and note unreadable parquet follow-up `[CDiP][KBT]`
- fix: raise unknown-message quarantine thresholds for TOPS forward-compatibility and enable faulthandler in the runner `[REH][PA]`
- fix: align backfill unknown-message defaults with the hardened runner and add explicit failed-gz cleanup/retention controls `[REH][RM][PA][CDiP]`
- fix: extract UDP payload streams from pcap-ng inputs before IEXTools parsing and fail zero-message parses explicitly `[CA][REH][PA][CDiP]`
- fix: support TOPS 1.5 backfill inputs by extracting classic pcap UDP payloads and passing the HIST protocol version into IEXTools `[CA][REH][PA][CDiP]`
- fix: serialize parallel backfill HIST refreshes and write HIST index downloads atomically `[REH][RM][PA][CDiP]`
- fix: preserve hq-4 computed slot price fields during normalization so float price columns are populated with lossless values `[REH][PA][CDiP]`
- fix: prefer full-size duplicate TOPS HIST records and patch hq-4 TOPS 1.5 TradeBreak decoding `[REH][KBT][PA][CDiP]`
- fix: skip unreadable Parquet days during symbol-stability reporting and list them in outputs `[REH][KBT][CDiP]`
- fix: add explicit TOPS Parquet replacement repair mode with scratch headroom checks and atomically repair nine unreadable published main Parquet days `[REH][RM][CA][CDiP]`
- fix: regenerate seven latent corrupt main Parquet days blocking confirmed-trade daily bars `[REH][PA][KBT]`
- fix: harden EDGAR full-text search against SEC EFTS form-filter and transport failures with a no-forms fallback and lower-noise retry logging `[REH][PA][KBT][CDiP]`
- fix: downgrade exhausted EDGAR request failures to warning-level per-symbol `search_error` rows while preserving error-level tracebacks for script bugs `[REH][KBT][CDiP]`
- fix: default EDGAR full-text requests to omit brittle SEC EFTS form filters while keeping form filtering available via `--use-form-filter` `[REH][PA][KBT][CDiP]`
- fix: reset EDGAR full-text search logs by default and add `--append-log` for intentional cumulative logs `[REH][KBT][CDiP]`
- fix: add EDGAR full-text request variants for SEC 500s on date-bounded `entityName` searches `[REH][PA][KBT][CDiP]`
- fix: suppress normal-console EDGAR retry noise and add `SYMBOL AND query` fallback for SEC query-parser edge cases `[REH][PA][KBT][CDiP]`
- fix: add EDGAR full-text issuer alias fallback for historical ticker no-hit cases such as `XLNX` and `ZNGA` `[REH][KBT][PA][CDiP]`
- fix: preserve runner exception details and classify parser short-buffer failures `[REH][CDiP]`
- docs: record backfill parser RCA and recommend transport-aware parser replacement path `[REH][AS][CDiP]`
- fix: repair four corrupt NAS TOPS days (`20201027`, `20220628`, `20240405`,
  `20240515`) from IEX HIST PCAPs and force-rebuild their stale pre-quarantine daily
  bars; bars coverage is now 2,393/2,393 days with zero failures `[REH][RM][KBT]`
