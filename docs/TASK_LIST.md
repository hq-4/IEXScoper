# Task List

- 2026-12-26 (low-materiality EFTS batch59): 494 eras / 2,013 rows resolved via symdir snapshot name + EFTS ticker filings + first-filing check. Cumulative: facts 26,242; usable 24,887 / 25,622 (97.13%), rows 1,034,327,477 / 1,034,332,915; corroborated 10,736; contested 5/106; priority 93/0; current-evidence bucket 46/3211; truly-missing 735/5,438; output `low-materiality-efts-batch59/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (terminal parent root batch58): 22 eras / 297 rows resolved (STZ.B→16918, BALY.T→1747079, MP-D→66904, PONOW→1855631, OSPRW→1703785, CHAC→1739174, MHNB→1412100). Cumulative: facts 25,748; usable 24,393 / 25,622 (95.20%), rows 1,034,325,464 / 1,034,332,915, corroborated 10,242; contested 5/106; priority 93/0; current-evidence bucket 46/3211; truly-missing 1,222/7,451; output `terminal-parent-root-batch58/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (SPAC predecessor batch57): 11 eras / 1,704 rows resolved (HCACW→1642453, GIG→1719489, AMCIU→1744494, SHOTW→1760903, HYACU→1707306, MDGN→1138776, QPAC→1620179). Cumulative: facts 25,726; usable 24,371 / 25,622 (95.12%), rows 1,034,325,167 / 1,034,332,915 (99.999%), corroborated 10,220; contested 5/106; priority 93/0; current-evidence bucket 46/3211; truly-missing 1,251/7,748; output `terminal-spac-warrant-batch57/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (terminal SPAC warrant batch56): 49 eras / 58,017 rows resolved (47 facts; SPAQ→1720990, HCAC→1703038, FRGE→1827821, IPOD→1818873, ACII→1838614, FEAC→1801661, CLIM→1835713, CPSR→1805087, CBRG→1845149, CAS→1822309, GLBL→1838615, FLAG→1855485, AMCI→1843724, DKNG→1772757, EAGL→1647088, NSH→1816017, PIPP→1822835, TRNY→1844300, FDHA→1868951, ITCB→1276671, MIMO→1823882, ENIA→912505, SHLD→1310067, TPGH→1698991, ONS→1810200). Cumulative: facts 25,715; usable 24,360 / 25,622 (95.07%), rows 1,034,323,463 / 1,034,332,915; corroborated 10,209; contested 5/106; priority 93/0; current-evidence bucket 46/3211; truly-missing 1,262/9,452; output `terminal-spac-warrant-batch56/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (terminal unit root batch55): 36 eras / 143,468 rows resolved (VALE.P→Vale 917851; 35 warrant/unit root bindings). Cumulative: facts 25,668; usable 24,313 / 25,622 (94.89%), rows 1,034,266,071 / 1,034,332,915 (99.99%), corroborated 10,162; contested 5/106; priority 103/0; current-evidence bucket 46/3211; truly-missing 1,309/66,844; output `terminal-unit-root-batch55/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (terminal preferred root batch54): 1,280 eras / 831,157 rows resolved by binding BASE-SERIES preferreds to parent issuer CIKs (with era-aware overrides for reused tickers BBT/STI/MNR/PRE/MH/PL/DYN/NCT/CAI/JCAP/AL/AHL/IRET/GPT/BK/AI/ALP); skipped MP-D 10/37. Cumulative: facts 25,632; usable 24,277 / 25,622 (94.75%), rows 1,034,122,603 / 1,034,332,915 (99.98%), corroborated 10,126; contested 5/106; priority 103/0; current-evidence bucket 46/3211; truly-missing 1,345/210,312; output `terminal-preferred-root-batch54/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence bucket curated batch53): 5 eras / 34 rows resolved (BTX+→BioTime 876343; KCAC+→Kensington VI 2102713; SHO-E→Sunstone 1295810). Bucket 51/3245 -> 46/3211. Cumulative: facts 24,352; usable 22,997 / 25,622 (89.75%), rows 1,033,291,446 / 1,034,332,915 (99.90%), corroborated 8,846; contested 5/106; priority 103/0; truly-missing 2,625/1,041,469; output `current-evidence-bucket-curated53/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence bucket curated batch52): 20 eras / 147 rows resolved (SPYB→SPDR 1064642; AI-B→Arlington 1209028; ZYN→PTL 2016337; FTW→First Trust 1510337; HCAC+→Hennessy III 1703038; MSGE→Sphere 1795250; RVI→Retail Value 1735184; IINN→Inspira/QTREX 1837493; FGXCU→FG Merger III 1997389; ECL$/FTV$/LLY$/MCK$/MMM$). Bucket 71/3392 -> 51/3245 (2,853 rows synthetic test symbols). Cumulative: facts 24,347; usable 22,992 / 25,622 (89.74%), rows 1,033,291,412 / 1,034,332,915 (99.90%), corroborated 8,841; contested 5/106; priority 103/0; truly-missing 2,630/1,041,503; output `current-evidence-bucket-curated52/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence bucket curated batch51): 57 eras / 263 rows resolved (share classes MKC.V/GTN.A/AGM.A/BIO.B/HVT.A/MOG.B/TAP.A/WSO.B/MAA-I/VR-A/MSGS/BIPC/CIG.C; when-issued T$/JNJ$/DHR$/CMI$/DD$; PPLC notes; ETFs BJK/KRMA/SPVU; PUK-). Bucket 128/3655 -> 71/3392. Cumulative: facts 24,327; usable 22,972 / 25,622 (89.66%), rows 1,033,291,265 / 1,034,332,915 (99.90%), corroborated 8,821; contested 5/106; priority 103/0; truly-missing 2,650/1,041,650; output `current-evidence-bucket-curated51/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch50): 3 eras / 22 rows resolved (CLA/CLA*→Capitala Finance 1571329; RTL→Pacer Funds Trust 1616668). Priority 106/22 -> 103/0 (zero remaining priority trade rows; 103 zero-row eras remain). Cumulative: facts 24,270; usable 22,915 / 25,622 (89.43%), rows 1,033,291,002 / 1,034,332,915 (99.90%), corroborated 8,764; contested 5/106; truly-missing 2,707/1,041,913; output `priority-ticker-efts-curated50/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch49): 2 eras / 11 rows resolved (AGF→Deutsche Bank 1159508; GAST#002→Gabelli 1748425). Priority 108/33 -> 106/22 (remaining positive: CLA#003 13, CLA*#001 5, RTL#001 4; 104 zero-row). Cumulative: facts 24,267; usable 22,912 / 25,622 (89.42%), rows 1,033,290,980 / 1,034,332,915 (99.90%), corroborated 8,761; contested 5/106; truly-missing 2,710/1,041,935; output `priority-ticker-efts-curated49/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch48): 22 eras / 74 rows resolved (ARNC→Arconic/Alcoa 4281; MHNB→Maiden 1412100; SMD→SPDR 1064642; TCB+→TCF 814184; WUSA→WisdomTree 1350487; XKCP→SPDR 1064642; RBNEV→Robin 2039060; MSCA→Main Street 1396440; SZC^→Cushing/NXG 1506488; STSB→iShares 1100663). Priority 130/107 -> 108/33. Cumulative: facts 24,265; usable 22,910 / 25,622 (89.42%), rows 1,033,290,969 / 1,034,332,915 (99.90%), corroborated 8,759; contested 5/106; truly-missing 2,712/1,041,946; output `priority-ticker-efts-curated48/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch47): 46 zero-row eras resolved. Priority 176/107 -> 130/107 (rows unchanged). Cumulative: facts 24,243; usable 22,888 / 25,622 (89.33%), rows 1,033,290,895 / 1,034,332,915 (99.90%), corroborated 8,737; contested 5/106; truly-missing 2,734/1,042,020; output `priority-ticker-efts-curated47/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch46): 56 eras / 56 rows resolved. Priority 232/163 -> 176/107. Cumulative: facts 24,197; usable 22,842 / 25,622 (89.15%), rows 1,033,290,895 / 1,034,332,915 (99.90%), corroborated 8,691; contested 5/106; truly-missing 2,780/1,042,020; output `priority-ticker-efts-curated46/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch45): 41 eras / 41 rows resolved. Priority 273/204 -> 232/163. Cumulative: facts 24,141; usable 22,786 / 25,622 (88.93%), rows 1,033,290,839 / 1,034,332,915 (99.90%), corroborated 8,635; contested 5/106; truly-missing 2,836/1,042,076; output `priority-ticker-efts-curated45/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch44): 39 eras / 72 rows resolved. Priority 312/276 -> 273/204. Cumulative: facts 24,100; usable 22,745 / 25,622 (88.77%), rows 1,033,290,798 / 1,034,332,915 (99.90%), corroborated 8,594; contested 5/106; truly-missing 2,877/1,042,117; output `priority-ticker-efts-curated44/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch43): 36 eras / 100 rows resolved. Priority 348/376 -> 312/276. Cumulative: facts 24,061; usable 22,706 / 25,622 (88.62%), rows 1,033,290,726 / 1,034,332,915 (99.90%), corroborated 8,555; contested 5/106; truly-missing 2,916/1,042,189; output `priority-ticker-efts-curated43/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch42): 37 eras / 139 rows resolved. Priority 385/515 -> 348/376. Cumulative: facts 24,025; usable 22,670 / 25,622 (88.48%), rows 1,033,290,626 / 1,034,332,915 (99.90%), corroborated 8,519; contested 5/106; truly-missing 2,952/1,042,289; output `priority-ticker-efts-curated42/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch41): 39 eras / 201 rows resolved. Priority 424/716 -> 385/515. Cumulative: facts 23,988; usable 22,633 / 25,622 (88.33%), rows 1,033,290,487 / 1,034,332,915 (99.90%), corroborated 8,482; contested 5/106; truly-missing 2,989/1,042,428; output `priority-ticker-efts-curated41/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (contested curated batch40): TACOW#001-#007 (32 rows) resolved to Del Taco Restaurants 1585583 (not Berto 2033122, the 2025 SPAC). Contested 12/138 -> 5/106. Usable 22,594 / 25,622 (88.18%); facts 23,949; corroborated 8,443; truly-missing 3,028/1,042,629; output `contested-priority-curated40/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (contested curated batch39): 18 eras / 257 rows re-adjudicated (AIB→Apollo Investment notes 1278752; ARCI→Appliance Recycling 862861; CNDA→IndexIQ Canada ETF 1415995). Contested 30/395 -> 12/138. Usable 22,587 / 25,622 (88.15%); facts 23,942; corroborated 8,436; truly-missing 3,035/1,042,661; output `contested-priority-curated39/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (contested curated batch38): 41 eras / 656 rows re-adjudicated from contested (UBS ETNs, DB DGZ, Invesco RCD, BlackRock BNJ, DoubleLine OPP, Innovator TAPR, Barclays GRN, BMO MicroSectors, Qwest CTW, Osprey OSPR). Contested 71/1,051 -> 30/395. Usable 22,569 / 25,622 (88.08%); facts 23,924; corroborated 8,418; truly-missing 3,053/1,042,918; output `contested-priority-curated38/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch37): 38 eras / 245 rows resolved. Priority 462/961 -> 424/716. Cumulative: facts 23,883; usable 22,528 / 25,622 (87.92%), rows 1,033,289,341 / 1,034,332,915 (99.90%), corroborated 8,377; contested 71/1,051; truly-missing 3,094/1,043,574; output `priority-ticker-efts-curated37/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch36): 37 eras / 283 rows resolved. Priority 499/1,244 -> 462/961. Cumulative: facts 23,845; usable 22,490 / 25,622 (87.78%), rows 1,033,289,096 / 1,034,332,915 (99.90%), corroborated 8,339; contested 71/1,051; truly-missing 3,132/1,043,819; output `priority-ticker-efts-curated36/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch35): 28 eras / 252 rows resolved. Priority 527/1,496 -> 499/1,244. Cumulative: facts 23,808; usable 22,453 / 25,622 (87.63%), rows 1,033,288,813 / 1,034,332,915 (99.90%), corroborated 8,302; contested 71/1,051; truly-missing 3,169/1,044,102; output `priority-ticker-efts-curated35/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch34): 23 eras / 232 rows resolved. Priority 550/1,728 -> 527/1,496. Cumulative: facts 23,780; usable 22,425 / 25,622 (87.52%), rows 1,033,288,561 / 1,034,332,915 (99.90%), corroborated 8,274; contested 71/1,051; truly-missing 3,197/1,044,354; output `priority-ticker-efts-curated34/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch33): 8 eras / 101 rows resolved. Priority 558/1,829 -> 550/1,728. Cumulative: facts 23,757; usable 22,402 / 25,622 (87.43%), rows 1,033,288,329 / 1,034,332,915 (99.90%), corroborated 8,251; contested 71/1,051; truly-missing 3,220/1,044,586; output `priority-ticker-efts-curated33/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch32): 9 eras / 199 rows resolved (HealthSouth, BLDRS Asia 50, Interstate Power & Light preferred, CABCO trust, SATURNS JCP, DowDuPont preferred). Priority 567/2,028 -> 558/1,829. Cumulative: facts 23,749; usable 22,394 / 25,622 (87.40%), rows 1,033,288,228 / 1,034,332,915 (99.90%), corroborated 8,243; contested 71/1,051; truly-missing 3,228/1,044,687; output `priority-ticker-efts-curated32/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch31): 12 eras / 557 rows resolved (SCE preferred trusts 372 rows, plus ETFs and Medley notes). Priority 579/2,585 -> 567/2,028. Cumulative: facts 23,740; usable 22,385 / 25,622 (87.37%), rows 1,033,288,029 / 1,034,332,915 (99.90%), corroborated 8,234; contested 71/1,051; truly-missing 3,237/1,044,886; output `priority-ticker-efts-curated31/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch30): 19 eras / 212 rows resolved. Priority 598/2,797 -> 579/2,585. Cumulative: facts 23,728; usable 22,373 / 25,622 (87.32%), rows 1,033,287,472 / 1,034,332,915 (99.90%), corroborated 8,222; contested 71/1,051; truly-missing 3,249/1,045,443; output `priority-ticker-efts-curated30/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch29): 26 eras / 316 rows resolved. Priority 624/3,113 -> 598/2,797. Cumulative: facts 23,709; usable 22,354 / 25,622 (87.25%), rows 1,033,287,260 / 1,034,332,915 (99.90%), corroborated 8,203; contested 71/1,051; truly-missing 3,268/1,045,655; output `priority-ticker-efts-curated29/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch28): 23 eras / 306 rows resolved. Priority 647/3,419 -> 624/3,113. Cumulative: facts 23,683; usable 22,328 / 25,622 (87.14%), rows 1,033,286,944 / 1,034,332,915 (99.90%), corroborated 8,177; contested 71/1,051; truly-missing 3,294/1,045,971; output `priority-ticker-efts-curated28/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch27): 22 eras / 320 rows resolved. Priority 669/3,739 -> 647/3,419. Cumulative: facts 23,660; usable 22,305 / 25,622 (87.05%), rows 1,033,286,638 / 1,034,332,915 (99.90%), corroborated 8,154; contested 71/1,051; truly-missing 3,317/1,046,277; output `priority-ticker-efts-curated27/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch26): 22 eras / 348 rows resolved. Priority 691/4,087 -> 669/3,739. Cumulative: facts 23,638; usable 22,283 / 25,622 (86.97%), rows 1,033,286,318 / 1,034,332,915 (99.90%), corroborated 8,132; contested 71/1,051; truly-missing 3,339/1,046,597; output `priority-ticker-efts-curated26/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch25): 19 eras / 335 rows resolved. Priority 710/4,422 -> 691/4,087. Cumulative: facts 23,616; usable 22,261 / 25,622 (86.88%), rows 1,033,285,970 / 1,034,332,915 (99.90%), corroborated 8,110; contested 71/1,051; truly-missing 3,361/1,046,945; output `priority-ticker-efts-curated25/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch24): 19 eras / 352 rows resolved. Priority 729/4,774 -> 710/4,422. Cumulative: facts 23,597; usable 22,242 / 25,622 (86.81%), rows 1,033,285,635 / 1,034,332,915 (99.90%), corroborated 8,091; contested 71/1,051; truly-missing 3,380/1,047,280; output `priority-ticker-efts-curated24/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch23): 18 eras / 353 rows resolved. Priority 747/5,127 -> 729/4,774. Cumulative: facts 23,578; usable 22,223 / 25,622 (86.73%), rows 1,033,285,283 / 1,034,332,915 (99.90%), corroborated 8,072; contested 71/1,051; truly-missing 3,399/1,047,632; output `priority-ticker-efts-curated23/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch22): 18 eras / 385 rows resolved. Priority 765/5,512 -> 747/5,127. Cumulative: facts 23,560; usable 22,205 / 25,622 (86.66%), rows 1,033,284,930 / 1,034,332,915 (99.90%), corroborated 8,054; contested 71/1,051; truly-missing 3,417/1,047,985; output `priority-ticker-efts-curated22/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch21): 17 eras / 390 rows resolved. Priority 782/5,902 -> 765/5,512. Cumulative: facts 23,542; usable 22,187 / 25,622 (86.59%), rows 1,033,284,545 / 1,034,332,915 (99.90%), corroborated 8,036; contested 71/1,051; truly-missing 3,435/1,048,370; output `priority-ticker-efts-curated21/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch20): 16 eras / 440 rows resolved. Priority 798/6,342 -> 782/5,902. Cumulative: facts 23,525; usable 22,170 / 25,622 (86.53%), rows 1,033,284,155 / 1,034,332,915 (99.90%), corroborated 8,019; contested 71/1,051; truly-missing 3,452/1,048,760; output `priority-ticker-efts-curated20/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch19): 12 eras / 296 rows resolved. Priority 810/6,638 -> 798/6,342. Cumulative: facts 23,509; usable 22,154 / 25,622 (86.46%), rows 1,033,283,715 / 1,034,332,915 (99.90%), corroborated 8,003; contested 71/1,051; truly-missing 3,468/1,049,200; output `priority-ticker-efts-curated19/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch18): 14 eras / 372 rows resolved. Priority 824/7,010 -> 810/6,638. Cumulative: facts 23,497; usable 22,142 / 25,622 (86.42%), rows 1,033,283,419 / 1,034,332,915 (99.90%), corroborated 7,991; contested 71/1,051; truly-missing 3,480/1,049,496; output `priority-ticker-efts-curated18/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch17): 16 eras / 452 rows resolved. Priority 840/7,462 -> 824/7,010. Cumulative: facts 23,483; usable 22,128 / 25,622 (86.36%), rows 1,033,283,047 / 1,034,332,915 (99.90%), corroborated 7,977; contested 71/1,051; truly-missing 3,494/1,049,868; output `priority-ticker-efts-curated17/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch16): 17 eras / 512 rows resolved; 86.30% usable. Priority 857/7,974 -> 840/7,462. Cumulative: facts 23,467; usable 22,112 / 25,622 (86.30%), rows 1,033,282,595 / 1,034,332,915 (99.90%), corroborated 7,961; contested 71/1,051; truly-missing 3,510/1,050,320; output `priority-ticker-efts-curated16/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch15): 14 eras / 444 rows resolved (CHAQ=, KAACW, ADRT+, AEHAW, RMG=, MSON, ONP, SSNT, WPXP, SUBS, ZX, DOD#003, EWMC#001, TPGE=#004). Priority 871/8,418 -> 857/7,974. Cumulative: facts 23,450; usable 22,095 / 25,622 (86.23%), rows 1,033,282,083 / 1,034,332,915 (99.90%), corroborated 7,944; contested 71/1,051; truly-missing 3,527/1,050,832; output `priority-ticker-efts-curated15/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch14): 10 eras / 362 rows resolved (PYS, DHCP+A, ABHY, DBAP, EWMC, KSEA, PLXP, MNTL, DOD, GCE). Priority 881/8,780 -> 871/8,418. Cumulative: facts 23,436; usable 22,081 / 25,622 (86.18%), rows 1,033,281,639 / 1,034,332,915 (99.90%), corroborated 7,930; contested 71/1,051; truly-missing 3,541/1,051,276; output `priority-ticker-efts-curated14/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch13): 12 eras / 423 rows resolved (FPAY, JBR, FNTEW x2, ISM, OASM, XNY, WENAW, PXMG, HRMNW, TPGE=, PXLG). Priority 893/9,203 -> 881/8,780. Cumulative: facts 23,426; usable 22,071 / 25,622 (86.14%), rows 1,033,281,277 / 1,034,332,915 (99.90%), corroborated 7,920; contested 71/1,051; truly-missing 3,551/1,051,638; output `priority-ticker-efts-curated13/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch12): 14 eras / 517 rows resolved (SAVN, XKE, FSCE, JIB, TIK, CAW, TCCB, TCCA*, GLACR, JRJR, TWOK, PXLV, PYDS, USATP). Priority 907/9,720 -> 893/9,203. Cumulative: facts 23,414; usable 22,059 / 25,622 (86.09%), rows 1,033,280,854 / 1,034,332,915 (99.90%), corroborated 7,908; contested 71/1,051; truly-missing 3,563/1,052,061; output `priority-ticker-efts-curated12/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch11): 14 eras / 542 rows resolved; crossed 86% usable. Priority 921/10,262 -> 907/9,720. Cumulative: facts 23,400; usable 22,045 / 25,622 (86.04%), rows 1,033,280,337 / 1,034,332,915 (99.90%), corroborated 7,894; contested 71/1,051; truly-missing 3,577/1,052,578; output `priority-ticker-efts-curated11/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch10): 12 eras / 554 rows resolved (CBND, SMD, RFTA, SBNA, HSPX, IGIH, PXLV, TTFS, AFST, CCCL, CFCO, VRML). Priority 933/10,816 -> 921/10,262. Cumulative: facts 23,386; usable 22,031 / 25,622 (85.98%), rows 1,033,279,795 / 1,034,332,915 (99.90%), corroborated 7,880; contested 71/1,051; truly-missing 3,591/1,053,120; output `priority-ticker-efts-curated10/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch9): 11 eras / 461 rows resolved (GAQ+, MACQW, STI+B, LMRKP, PIH, WUSA, BKHU, MDSY, RESI, FFHL, VCO). Priority 944/11,277 -> 933/10,816. Cumulative: facts 23,374; usable 22,019 / 25,622 (85.94%), rows 1,033,279,241 / 1,034,332,915 (99.90%), corroborated 7,868; contested 71/1,051; truly-missing 3,603/1,053,674; output `priority-ticker-efts-curated9/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch8): 12 eras / 591 rows resolved (VERT=, MPACU, NETE, PVTD, TCCA, NEWTZ, BIQI, ARU, DYY, DVP, SSN, INFR). Priority 956/11,868 -> 944/11,277. Cumulative: facts 23,363; usable 22,008 / 25,622 (85.89%), rows 1,033,278,780 / 1,034,332,915 (99.90%), corroborated 7,857; contested 71/1,051; truly-missing 3,614/1,054,135; output `priority-ticker-efts-curated8/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch7): 10 eras / 471 rows resolved (CPAAU, C+A, ONSIW x2, RXIIW, PECKW, FTDRV, EHAB, SBRAP, MTBCP). Priority 966/12,339 -> 956/11,868. Cumulative: facts 23,351; usable 21,996 / 25,622 (85.85%), rows 1,033,278,189 / 1,034,332,915 (99.90%), corroborated 7,845; contested 71/1,051; truly-missing 3,626/1,054,726; output `priority-ticker-efts-curated7/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch6): 10 eras / 762 rows resolved (CCSIV, JSYNW, JSYN, DXB*, OHGI, YZC, C+A, ELON, PZRX, UZA). Priority 976/13,101 -> 966/12,339. Cumulative: facts 23,341; usable 21,986 / 25,622 (85.81%), rows 1,033,277,718 / 1,034,332,915 (99.90%), corroborated 7,835; contested 71/1,051; truly-missing 3,636/1,055,197; output `priority-ticker-efts-curated6/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch5): 9 eras / 811 rows resolved (ALN, CTZ, DTQ, ISG*, VZA*, VTRB, CISSV, SGDVV, INZ*). Priority 985/13,912 -> 976/13,101. Cumulative: facts 23,331; usable 21,976 / 25,622 (85.77%), rows 1,033,276,956 / 1,034,332,915 (99.90%), corroborated 7,825; contested 71/1,051; truly-missing 3,646/1,055,959; output `priority-ticker-efts-curated5/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated batch4): 4 eras / 362 rows resolved (QPACW 1620179, CPAAU 1672985, SRUN 1690769, EZY 1497251). Priority 989/14,274 -> 985/13,912. Cumulative: facts 23,322; usable 21,967 / 25,622 (85.73%), rows 1,033,276,145 / 1,034,332,915 (99.90%), corroborated 7,816; contested 71/1,051; truly-missing 3,655/1,056,770; output `priority-ticker-efts-curated4/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority preferred roots batch4): 64 eras / 552 rows resolved across 18 roots. Priority 1,053/14,826 -> 989/14,274. Cumulative: facts 23,318; usable 21,963 / 25,622 (85.72%), rows 1,033,275,783 / 1,034,332,915 (99.90%), corroborated 7,812; contested 71/1,051; truly-missing 3,659/1,057,132; output `priority-preferred-roots-batch4/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority preferred roots batch3): 122 eras / 1,189 rows resolved across 26 roots. Priority 1,175/16,015 -> 1,053/14,826. Cumulative: facts 23,254; usable 21,899 / 25,622 (85.47%), rows 1,033,275,231 / 1,034,332,915 (99.90%), corroborated 7,748; contested 71/1,051; truly-missing 3,723/1,057,684; output `priority-preferred-roots-batch3/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority preferred roots batch2): 280 eras / 2,775 rows resolved across 22 roots (STAR, LHO, PEI, AFSI, TCO, CYS, RPAI, CLNY, TCF, DS, RAS, RSO, WPG, RXN, TMK, DDR, BGE, BRG, AF, UBP, GST, GXP). Priority 1,455/18,790 -> 1,175/16,015. Cumulative: facts 23,132; usable 21,777 / 25,622 (84.99%), rows 1,033,274,042 / 1,034,332,915 (99.90%), corroborated 7,626; contested 71/1,051; truly-missing 3,845/1,058,873; output `priority-preferred-roots-batch2/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority preferred roots batch1): 124 eras / 1,768 rows resolved across CLNS, PSB, RBS, FRC, DFS, HT, ZB, ANH. Priority 1,579/20,558 -> 1,455/18,790. Cumulative: facts 22,852; usable 21,497 / 25,622 (83.90%), rows 1,033,271,267 / 1,034,332,915 (99.90%), corroborated 7,346; contested 71/1,051; truly-missing 4,125/1,061,648; output `priority-preferred-roots-batch1/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current Hooper/BCOM/XRX#): 6 eras / 229 rows resolved (HH 741815, BCOM 1402606, old Xerox 108772 XRX#). Current-evidence 134/3,884 -> 128/3,655. Cumulative: facts 22,728; usable 21,373 / 25,622 (83.42%), rows 1,033,269,499 / 1,034,332,915 (99.90%), corroborated 7,222; priority 1,579/20,558; contested 71/1,051; truly-missing 4,249/1,063,416; output `current-evidence-hooper-bcom-xrx/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current preferred/share-class/warrant more): 46 eras / 276 rows resolved (LXP-C, CIG.C, AKO.A, DYN+, HT-D, BIOA+, RC-D, AGM-B, ZB-H, GAINN). Current-evidence 180/4,160 -> 134/3,884. Cumulative: facts 22,722; usable 21,367 / 25,622 (83.39%), rows 1,033,269,270 / 1,034,332,915 (99.90%), corroborated 7,216; priority 1,579/20,558; contested 71/1,051; truly-missing 4,255/1,063,645; output `current-evidence-preferred-shareclass-more/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current preferred bulk): 231 eras / 1,930 rows resolved (161 payload P-series maps + 70 curated PCG/C/CMS/EP/NM/ALL/AMT). Current-evidence 411/6,090 -> 180/4,160. Cumulative: facts 22,676; usable 21,321 / 25,622 (83.21%), rows 1,033,268,994 / 1,034,332,915 (99.90%), corroborated 7,170; priority 1,579/20,558; contested 71/1,051; truly-missing 4,301/1,063,921; output `current-evidence-preferred-bulk/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current preferred/HCAC validation): 9 eras / 623 rows resolved (GS-C=GS-PC, PSA-S=PSA-PS, DSX-B=DSX-PB, SB-C=SB-PC, C-C/C-L*=Citigroup, HCAC==Hennessy Capital III). Current-evidence 420/6,713 -> 411/6,090. Cumulative: facts 22,445; usable 21,090 / 25,622 (82.31%), rows 1,033,267,064 / 1,034,332,915 (99.90%), corroborated 6,939; priority 1,579/20,558; contested 71/1,051; truly-missing 4,532/1,065,851; output `current-evidence-preferred-hcac-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority/current curated debt-rights): 9 priority eras + CTW (10 eras / 1,474 rows) resolved (RIF rights, Qwest CTU/CTX/CTW notes, VSNTV Versant, SMTA Spirit MTA, RJD Raymond James notes, GEH*/GEB* GE Capital notes). Current 421/6,779 -> 420/6,713; priority 1,588/21,966 -> 1,579/20,558. Cumulative: facts 22,436; usable 21,081 / 25,622 (82.28%), rows 1,033,266,441 / 1,034,332,915 (99.90%), corroborated 6,930; contested 71/1,051; truly-missing 4,541/1,066,474; outputs `priority-curated-debt-rights-validation/`, `current-evidence-qwest-ctw/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated small-name/security): 11 eras / 2,186 rows resolved (LEI=Lucas/Camber, VSR=Versar, INZ=ING debt, ELU=Entergy Louisiana, CJNK=SPDR trust, SRSC=Sears Canada, CNTF=China Techfaith, FMCIW=Forum Merger, HRMNW=Harmony, VREXV=Varex, YDIV=First Trust VI). Priority 1,599/24,152 -> 1,588/21,966. Cumulative: facts 22,426; usable 21,071 / 25,622 (82.24%), rows 1,033,264,967 / 1,034,332,915 (99.90%), corroborated 6,920; contested 71/1,051; current-evidence 421/6,779; truly-missing 4,551/1,067,948; output `priority-curated-smallname-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence preferred/warrant curated): 7 eras / 893 rows resolved (SHO-E=Sunstone, HT-D=Hersha, BAC-C=BofA Series CC, AMT-B=American Tower, DYN+=Dynegy, KCAC+#003=Kensington IV). Current-evidence 428/7,672 -> 421/6,779. Cumulative: facts 22,415; usable 21,060 / 25,622 (82.19%), rows 1,033,262,781 / 1,034,332,915 (99.90%), corroborated 6,909; priority 1,599/24,152; contested 71/1,051; truly-missing 4,562/1,070,134; output `current-evidence-preferred-warrant-curated/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority preferred curated): 10 eras / 2,424 rows resolved (ATCO-G/E=Atlas Corp 1794846, FRC-C/D=First Republic Bank, GXP-B, HCN-J*=Welltower, AGN-A=AGNC, CFC-B=Countrywide Capital V, ALR-B=Alere). Priority 1,609/26,576 -> 1,599/24,152. Cumulative: facts 22,408; usable 21,053 / 25,622 (82.17%), rows 1,033,261,888 / 1,034,332,915 (99.90%), corroborated 6,902; contested 71/1,051; current-evidence 428/7,672; truly-missing 4,569/1,071,027; output `priority-pref-curated-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (preferred-series style mapping): 20 preferred eras + KBWR (21 eras / 4,005 rows) resolved via dash->-P series mapping and fund 497K. Current-evidence residual 449/11,677 -> 428/7,672. Cumulative: facts 22,377 -> 22,398; usable 21,043 / 25,622 (82.13%), rows 1,033,259,464 / 1,034,332,915 (99.90%), corroborated 6,892; priority 1,609/26,576; contested 71/1,051; truly-missing 4,579/1,073,451; output `current-evidence-preferred-series/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority curated ticker validation): 13 eras / 5,414 rows resolved (DRAG, GLBKV, IMN, NHF-A, MHG, FIPWV, STV, ILLM, CHX#, DW, WBDWV, EXCU, IEQ); priority 1,622/31,990 -> 1,609/26,576. Cumulative: facts 22,377; usable 21,022 / 25,622 (82.05%), rows 1,033,255,459 / 1,034,332,915 (99.90%), corroborated 6,871; contested 71/1,051; current-evidence 449/11,677; truly-missing 4,600/1,077,456; output `priority-ticker-curated-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence submissions ticker validation): 187 eras / 3,688 rows resolved via strict payload ticker + name agreement (PRH, CHSCO/P, AGNCP, HOVNP, BEPC#, VTS#, CXT#, CURB#, SEG#, DFNS=->LGL). Current-evidence residual 636/15,365 -> 449/11,677. Cumulative: facts 22,177 -> 22,364; usable 21,009 / 25,622 (82.00%), rows 1,033,250,045 / 1,034,332,915 (99.90%), corroborated 6,858; contested 71/1,051; priority 1,622/31,990; truly-missing 4,613/1,082,870; output `current-evidence-residual-submissions-ticker/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (contested submissions ticker adjudication): 133 contested eras / 23,291 rows resolved (UHALB, PSIX, funds, ACAT=Arctic Cat); 71 eras / 1,051 rows left (ETN/fund ticker collisions). Cumulative: facts 22,044 -> 22,177; usable 20,689 -> 20,822 / 25,622 (81.27%), rows 1,033,246,357 / 1,034,332,915 (99.89%), corroborated 6,671; contested 204/24,342 -> 71/1,051; priority 1,622/31,990; current-evidence 636/15,365; truly-missing 4,800/1,086,558; output `contested-openfigi-validation-submissions/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence crowded-tier ticker validation): 12 residual eras / 29,255 rows resolved (GIG, DFNS+, FUSE+/=, KCAC II/I, HYLN+, ACIC+/=, CARR#, OTIS#). Cumulative: facts 22,032 -> 22,044; usable 20,677 -> 20,689 / 25,622 (80.75%), rows 1,033,223,066 / 1,034,332,915 (99.89%), corroborated 6,538; priority 1,622/31,990; contested 204/24,342; current-evidence 648/44,620 -> 636/15,365; truly-missing 4,933/1,109,849; output `current-evidence-residual-ticker-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (curated filing/exhibit ticker validation 2): 13 priority eras / 15,136 rows resolved (SOLSV, CBR, EMG, CAP+/=, RCF=, AAPGV, BIVVV, APY, SZC, PLM, TGD, SNDKV); ATCO-G/E left manual. Cumulative: facts 22,019 -> 22,032; usable 20,664 -> 20,677 / 25,622 (80.70%), rows 1,033,193,811 / 1,034,332,915 (99.89%), corroborated 6,526; priority 1,635/47,126 -> 1,622/31,990; contested 204/24,342; current-evidence 648/44,620; truly-missing 4,945/1,139,104; output `priority-ticker-mention-validation-2/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (audited exhibit ticker mentions): 10 no-snapshot priority eras / 13,531 rows resolved from issuer press-release exhibits explicitly stating ticker (HVBT, HGG, WCST, OIBR, ENIA, RICE+/=, BSN+/=, TGNA). Cumulative: facts 22,009 -> 22,019; usable 20,654 -> 20,664 / 25,622 (80.65%), rows 1,033,178,675 / 1,034,332,915 (99.89%), corroborated 6,513; priority 1,645/60,657 -> 1,635/47,126; contested 204/24,342; current-evidence 648/44,620; truly-missing 4,958/1,154,240; output `priority-ticker-mention-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (date-bounded EFTS ticker pass): 133 no-snapshot eras / 73,742 rows -> 26 eras / 30,444 rows validated after rejecting 9 false positives and adding NBA=. Cumulative: facts 21,983 -> 22,009; usable 20,628 -> 20,654 / 25,622 (80.61%), rows 1,033,165,144 / 1,034,332,915 (99.89%), corroborated 6,477 -> 6,503; priority 1,671/91,101 -> 1,645/60,657; contested 204/24,342; current-evidence 648/44,620; truly-missing 4,994/1,198,215 -> 4,968/1,167,771; outputs `priority-ticker-efts-validation-3/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (EDGAR company-name issuer lookups): priority manual 25/12,736 -> 18/12,157 resolved; current-evidence residual no-sec 31/10,654 -> 7/7,646 resolved. Cumulative: facts 21,958 -> 21,983; usable 20,603 -> 20,628 / 25,622 (80.51%), rows 1,033,134,700 / 1,034,332,915 (99.88%), corroborated 6,452 -> 6,477; priority 1,689/103,258 -> 1,671/91,101; contested 204/24,342; current-evidence 655/52,266 -> 648/44,620; truly-missing 5,019/1,218,018 -> 4,994/1,198,215; outputs `priority-manual-issuer-validation/`, `current-evidence-residual-manual-issuer/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority batch 4 + EFTS ticker v2): snapshot batch 4 validated 99 eras / 2,080 rows from top 1,000 / 123,960; EFTS ticker v2 over 151 no-snapshot eras / 94,308 rows resolved 18 eras / 20,566 rows after rejecting SMTA/GEH*/NBA. Cumulative: identity_fact_total 21,841 -> 21,958; usable 20,486 -> 20,603 / 25,622 (80.41%), rows 1,033,114,897 / 1,034,332,915 (99.88%), corroborated 6,335 -> 6,452; priority 1,806 -> 1,689 / 103,258; contested 204 / 24,342; current-evidence 655 / 52,266; truly-missing 5,019 / 1,218,018; outputs `reports/dead-ticker-review/priority-snapshot-validation-4/` and `priority-ticker-efts-validation-2/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority EFTS issuer-name pass, 91 eras / 51,620 rows): validated 66 eras / 38,884 rows via EFTS issuer-name queries (29 targeted preferred/ADR/fund eras + 37 EFTS product-name bindings, minus rejected false positives; 25 eras / 12,736 remain manual including DKT/KTP/POL+/DTLA). Cumulative: identity_fact_total 21,775 -> 21,841; usable 20,420 -> 20,486 / 25,622 (79.95%), rows 1,033,092,251 / 1,034,332,915 (99.88%), corroborated 6,269 -> 6,335; priority 1,872 -> 1,806 / 125,904; contested 204 / 24,342; current-evidence 655 / 52,266; truly-missing 5,202 / 1,279,548 -> 5,136 / 1,240,664; outputs `reports/dead-ticker-review/priority-efts-validation-3-combined/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority no-snapshot EFTS ticker pass, 298 eras / 341,447 rows): validated 147 eras / 247,139 rows via primary-filing EFTS ticker queries (`8-K`/`424B3`/`10-K`/`20-F`/`6-K`, form file_type filter, ±90d temporal window, direct ticker or >=2x dominant CIK, first filing <= era end); manual 151 eras / 94,308 rows remain. Rejected CBR/CHX/GEB*/CTX*/VERT false positives and removed 497/NPORT fund form ticker pass. Cumulative: identity_fact_total 21,628 -> 21,775; usable 20,273 -> 20,420 / 25,622 (79.7%), rows 1,033,053,367 / 1,034,332,915 (99.88%), corroborated 6,122 -> 6,269; priority 2,019 -> 1,872 / 164,788; contested 204 / 24,342; current-evidence 655 / 52,266; truly-missing 5,349 / 1,526,687 -> 5,202 / 1,279,548; outputs `reports/dead-ticker-review/priority-ticker-efts-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority snapshot batch 3, top next 1,000 rows / 541,956; adjacent-window + base-ticker fallback): validated 611 eras / 148,889 rows (375 in-era; 236 adjacent-window). Manual 298 no-snapshot / 341,447 + 89 no-SEC / 50,803 + 2 multiple / 817. Cumulative: identity_fact_total 21,017 -> 21,628; usable 19,662 -> 20,273 / 25,622 (79.12%), rows 1,032,806,228 / 1,034,332,915 (99.85%), corroborated 5,511 -> 6,122; priority 2,630 -> 2,019 / 411,927; contested 204 / 24,342; current-evidence 655 / 52,266; truly-missing 5,960 / 1,675,576 -> 5,349 / 1,526,687; outputs `reports/dead-ticker-review/priority-snapshot-validation-3/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority batch 2 EFTS follow-up, 89 manual eras / 143,985 rows): validated 64 eras / 99,605 rows via EFTS fund/trust issuer queries; remaining 24 no-SEC-issuer / 43,759 + 1 multiple / 621 (`ZB-G`). Excluded false positives AESC/CLY/WDTI/GDV-G/FINU/ZB-G. Cumulative: identity_fact_total 20,953 -> 21,017; usable 19,598 -> 19,662 / 25,622 (76.74%), rows 1,032,657,339 / 1,034,332,915 (99.84%), corroborated 5,447 -> 5,511; priority 2,694 -> 2,630 / 560,816; contested 204 / 24,342; current-evidence 655 / 52,266; truly-missing 6,024 / 1,775,181 -> 5,960 / 1,675,576; outputs `reports/dead-ticker-review/priority-efts-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority queue snapshot batch 2, top next 1,000 rows / 855,913): validated 626 eras / 293,955 rows; manual 285 no-snapshot / 417,973 + 87 no-SEC-issuer / 142,955 + 2 multiple / 1,030. Cumulative: identity_fact_total 20,327 -> 20,953; usable 18,972 -> 19,598 / 25,622 (76.49%), rows 1,032,557,734 / 1,034,332,915 (99.83%), corroborated 4,821 -> 5,447; priority 3,320 -> 2,694 / 660,421; contested 204 / 24,342; current-evidence 655 / 52,266; truly-missing 6,650 / 2,069,136 -> 6,024 / 1,775,181; outputs `reports/dead-ticker-review/priority-snapshot-validation-2/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (priority queue top-1,000 snapshot pass, local, no waves/subagents): validated 801 priority eras / 1,944,567 rows via in-era snapshots (top 1,000 rows / 2,426,748 rows). Manual remainder 154 no-snapshot / 357,092 + 45 no-SEC-issuer / 125,089 (funds/ETFs/ETNs/ADRs). Cumulative: identity_fact_total 19,526 -> 20,327; usable 18,171 -> 18,972 / 25,622 (74.05%), rows 1,032,263,779 / 1,034,332,915 (99.80%), corroborated 4,020 -> 4,821; priority 4,121 -> 3,320 / 954,376; contested 204 / 24,342; current-evidence bucket 655 / 52,266; truly-missing 7,451 / 4,013,703 -> 6,650 / 2,069,136; outputs `reports/dead-ticker-review/priority-snapshot-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (contested ETN/fund follow-up, local, no waves/subagents): resolved 51 of 255 remaining contested eras / 4,814,562 of 4,838,904 rows (49 EFTS / 4,804,569 + 2 snapshot / 9,993). EFTS legal-issuer bindings: VXX/VXZ/GRN → Barclays Bank PLC 312070; FNGU#001 + MicroSectors OILD/NRGU/NRGD/OILU#002/BNKU/BNKD → Bank of Montreal 927971; Teucrium WEAT/SOYB/CANE/TAGS → Teucrium Commodity Trust 1471824; ETRACS/ETN line → UBS AG 1114446; DZZ/DGZ → Deutsche Bank AG 1159508; GLDI → Credit Suisse AG 1053092; ProShares OILU#001/OILD#002/YCL/ULE → ProShares Trust II 1415311; RCD → Invesco ETF Trust 1209466; GBUG → Sprott Funds Trust 1728683; DOO → WisdomTree Trust 1350487; MTAL#001 → MAC Copper Ltd 1950246; BBDO → Banco Bradesco SA /ADR/ 1035683; CNDA → NYLIM ETF Trust 1415995. Remaining contested 204 / 24,342 (all no snapshot). Cumulative: identity_fact_total 19,475 -> 19,526; usable 18,120 -> 18,171 / 25,622 (70.92%), rows 1,030,319,212 / 1,034,332,915 (99.61%), corroborated 3,969 -> 4,020; current-evidence bucket 655 / 52,266; priority 4,121 / 2,898,943; truly-missing 7,502 / 8,828,265 -> 7,451 / 4,013,703; outputs `reports/dead-ticker-review/contested-openfigi-validation-efts/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (approved plan step 2 — contested OpenFIGI, local, no waves/subagents): validated 268 contested eras / 4,538,265 rows via in-era snapshot issuer lookup and imported corroborated facts. Corrected OpenFIGI ticker-reuse mismatches (BITA#001 Bitauto 1499781; ETH#001 Ethan Allen 896156; BTX#001 Lineage 876343; BTX#002 Ernexa 748592; NCI#001 Navigant 1019737; RAIN#001 Rain Oncology 1724979; ALUR#001 Allurion 1964979; JAN#001 JanOne/AI Financial 862861; JAN#002 Janus Living 2100805; SEAH#001 Sports Entertainment 1820852; GV#002 Visionary 1892274); legal issuers for funds/ETNs (FNGU#002 BMO 927971; SIVR abrdn Silver Trust 1450922; BTC Grayscale Bitcoin Mini Trust 2015034; ETH#002 Grayscale Ethereum Staking Mini ETF 2020455; CPER US Commodity Index Funds Trust 1479247; CPN Calpine 916457; CONE CyrusOne 1553023; ITG Virtu ITG 920424). Remaining contested 255 / 4,838,904 (48 no SEC issuer 4,628,008 mostly ETNs/Teucrium/ProShares; 204 no snapshot 24,342; 3 multiple 186,554). Cumulative: identity_fact_total 19,207 -> 19,475; usable 17,852 -> 18,120 / 25,622 (70.72%), rows 1,025,504,650 / 1,034,332,915 (99.15%), corroborated 3,701 -> 3,969; contested 523 -> 255; current-evidence bucket 655 / 52,266; priority 4,121 / 2,898,943; truly-missing 7,770 / 13,366,530 -> 7,502 / 8,828,265; outputs `reports/dead-ticker-review/contested-openfigi-validation/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (residual validation pass 2): added abbreviation normalization (BK/TR/CAP/CP/STRUCTURES/REOURCES), compact-name fallback for dotted initialisms (CRESUD), trust-debt snapshot filter fix (only ETF/FUND/PORTFOLIO treated as fund), and triage-candidate reinstatement for series trusts sharing ≥2 specific snapshot tokens. Validated and imported 23 eras / 7,142 rows: DTK/DTK* → Deutsche Bank Contingent Capital Trust III (1425965); CRESW → Cresud (1034962); GGN-B → GAMCO Global Gold (1313510); KTN → CorTS Trust for Aon (1283337); IPB → Merrill Lynch Depositor IndexPlus Trust 2003-1 (1267332); GJS → STRATS Trust for Goldman Sachs (1356284); KTH → CorTS Trust for Peco Energy (1283464); PYT → PPLUS Trust GSC-2 (1294808); GJO/GJP/GJR/GJT → STRATS series trusts (1340909/1343491/1353226/1140396). 624 / 41,612 manual no snapshot; 31 / 10,654 manual no SEC issuer. Cumulative: identity_fact_total 19,184 -> 19,207; usable 17,829 -> 17,852 / 25,622 (69.67%), rows 1,020,966,385 / 1,034,332,915 (98.71%), corroborated 3,678 -> 3,701; remaining current-evidence bucket 678 -> 655 / 52,266; priority queue unchanged 4,121 / 2,898,943; truly-missing 7,793 / 13,373,672 -> 7,770 / 13,366,530; outputs `reports/dead-ticker-review/current-evidence-validation-residual/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (continued current-evidence residual, local, no waves/subagents): validated 23 high-volume residual eras / 372,069 rows from in-era snapshots where the triage candidate was the later/current issuer. Resolved ticker reuse (STRC#001 Sarcos/Palladyne 1826681, ECR#001 Eclipse/Montage 1600470, JONE#001 Jones Energy 1573166, NANO#001 Nanometrics/Onto 704532, OP#001 OceanPal/SVRN 1869467, AAC#001 AAC Holdings 1606180, AAC#002 Ares Acquisition 1829432, BACQ#001 Bleichroeder/Inflection IV/Merlin 2028707, SVACU#001 Starboard/Cyxtera 1794905, CTY#002 Qwest 68622, PELI#001 Pelican Acquisition 2037431, GIG#003 GigCapital4/BigBear 1836981, MLAC#001/MLACU#001 Malacca Straits 1807594, HYAC=#001 Haymaker 4 1970509, plus GJH/JBK/FGMCU/PORT=/IAM/GIG#002/BREZU). Result: 23 eras / 372,069 rows imported (`validated_residual_snapshot_lookup`, `sec_submissions_symdir_residual_lookup`); 624 / 41,612 manual no snapshot; 54 / 17,796 manual no SEC issuer. Cumulative: identity_fact_total 19,161 -> 19,184; usable 17,806 -> 17,829 / 25,622 (69.58%), rows 1,020,959,243 / 1,034,332,915 (98.71%), corroborated 3,655 -> 3,678; remaining current-evidence bucket 701 -> 678 / 59,408; priority queue unchanged 4,121 / 2,898,943; truly-missing 7,816 / 13,745,741 -> 7,793 / 13,373,672; outputs in `reports/dead-ticker-review/current-evidence-validation-residual/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (continued current-evidence bucket — no SEC name match, local, no waves/subagents): validated `no_sec_name_match` (68 eras / 525,076 rows) via in-era snapshot issuer lookup → SEC fund ticker map → EFTS fund-name/ticker search with sponsor filtering. Ticker reuse resolved to the era issuer (CA#001 CA Inc 356028, IMRA#001 Enliven 1672619, SNPX#001 TAO Synergies 1571934, SMAP#001 MultiSensor AI 1863990, PORT#001 Angel Studios 1865200, BCOM#007 B Communications 1402606); ETF trusts resolved (PHB/SPVU/KBWR/GBLD 1378872, PIN 1419139, IHYF/HIYS 1418144, KRMA 1432353, BJK 1137360, SIXG 1540305, MBCC 1644419, STRV/STXI 1592900, WPAY 1976517, JPMO/DISO 1924868, GDFN 1944285, MSOO/COIO 1976322, ESIX 1516212, ESK 1771146, HYRM 1503123). Result: 51 eras / 524,492 rows validated and imported (22 snapshot 396,647; 20 EFTS 124,088; 9 fund map 3,757); 17 / 584 manual. Cumulative: identity_fact_total 19,110 -> 19,161; usable 17,755 -> 17,806 / 25,622 (69.49%), rows 1,020,587,174 / 1,034,332,915 (98.67%), corroborated 3,604 -> 3,655; remaining current-evidence bucket 752 -> 701 / 431,477; priority queue unchanged 4,121 / 2,898,943; truly-missing 7,867 / 14,270,233 -> 7,816 / 13,745,741; outputs in `reports/dead-ticker-review/current-evidence-validation-no-sec-name-match/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (continued current-evidence bucket — IEX name missing, local, no waves/subagents): validated `iex_name_missing` (444 eras / 496,430 rows) from in-era NasdaqTrader snapshot security names + SEC submissions; resolved preferred/note issuers via SEC name index (CTBB/CTDD Qwest Corp 68622, JPM-D JPMorgan 19617, USB-H/USB-A U.S. Bancorp 36104, QVCC/QVCD QVC Group 1254699, QVCGP Old QVC Group 1355096, SCE-G SCE Trust II 1122392, APO-A#001 Apollo Asset Management 1411494, APO-A#002 Apollo Global Management 1858681, RILYK BRC 1464790, AHH-A AH Realty 1569187, MITT-B TPG Mortgage 1514281). Result: 161 eras / 484,645 rows validated and imported (`validated_iex_name_missing`, `sec_submissions_symdir_iex_name_missing`); 259 / 6,735 manual no snapshot; 24 / 5,050 manual no SEC issuer. Cumulative: identity_fact_total 18,949 -> 19,110; usable 17,594 -> 17,755 / 25,622 (69.30%), rows 1,020,062,682 / 1,034,332,915 (98.62%), corroborated 3,443 -> 3,604; remaining current-evidence bucket 913 -> 752 / 955,969; priority queue unchanged 4,121 / 2,898,943; truly-missing 8,028 / 14,754,878 -> 7,867 / 14,270,233; outputs in `reports/dead-ticker-review/current-evidence-validation-iex-name-missing/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (continued current-evidence bucket — symbol variants, local, no waves/subagents): validated `symbol_variant_needs_mapping` (811 eras / 915,071 rows) using exact in-era NasdaqTrader snapshots + SEC submissions; resolved alternate issuers from snapshot security names via SEC name index (MS-A Morgan Stanley, GS-K Goldman Sachs, NS-A/NS-C NuStar, ET-D Energy Transfer, BAC-C Bank of America, AAC= Ares Acquisition Corp, MTAL+ Metals Acquisition Corp, etc.); base-ticker fallback limited to `^`/`#`/`+` with near-era base snapshot + exact current SEC ticker match (prevents ACIC+ Atlas Crest vs American Coastal reuse). Result: 636 eras / 886,556 rows validated and imported (`validated_symbol_variant`, `sec_submissions_symdir_symbol_variant`); 47 / 5,546 rejected postdate; 6 / 7,309 rejected snapshot mismatch; 122 / 15,660 manual. Cumulative: identity_fact_total 18,313 -> 18,949; usable 16,958 -> 17,594 / 25,622 (68.67%), rows 1,019,578,037 / 1,034,332,915 (98.57%), corroborated 2,807 -> 3,443; remaining current-evidence bucket 1,549 -> 913 / 1,440,614; priority queue unchanged 4,121 / 2,898,943; truly-missing 8,664 / 15,641,434 -> 8,028 / 14,754,878; outputs in `reports/dead-ticker-review/current-evidence-validation-symbol-variant/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (continued current-evidence bucket — local, no waves/subagents): (a) validated historical-CIK groups (`historical_cik_match_unique` 48 / 7,669,628; `historical_cik_match_multiple` 18 / 4,752,414) against cached SEC submissions for 53 CIKs: 61 eras / 12,409,507 rows validated (46 rename, 15 ticker change), 3 GIG eras / 9,197 rows rejected as postdating-entity reuse, KCAC=#002 (3,338) manual, FGXCU#001 (0) rejected name-interval; added SPAC-sequel truncation guard and token-level compact matching; imported via `sec_submissions_current_evidence`. (b) validated the 282 SEC-matched no-IEX-name eras (469,365 rows) against in-era NasdaqTrader snapshots + SEC submissions: 72 eras / 280,039 rows validated, 13 / 80,360 rejected postdate reuse, 26 / 105,338 rejected snapshot-issuer mismatch (STRC#001 Sarcos vs Strategy; DTK#001 Deutsche Bank trust), 171 / 3,628 manual; imported via `sec_submissions_symdir_snapshot`. Cumulative: identity_fact_total 18,180 -> 18,313; usable 16,825 -> 16,958 / 25,622 (66.19%), rows 1,018,691,481 / 1,034,332,915 (98.49%), corroborated 2,674 -> 2,807; remaining current-evidence bucket 1,682 -> 1,549 / 2,327,170; priority queue unchanged 4,121 / 2,898,943; truly-missing 8,797 / 28,330,980 -> 8,664 / 15,641,434; outputs in `reports/dead-ticker-review/current-evidence-validation-{cik,symconf}/`; 699 tests pass; ruff clean. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (current-evidence triage + validation — local, no waves/subagents): Built the dry-run triage for the `1,757` eras / `30,495,037` rows excluded from the priority queue by current listing evidence (`reports/dead-ticker-review/current-evidence-triage/`): candidate-ready 282 eras / 469,365 rows; needs event/status check 86 / 15,667,053; needs SEC filing validation 48 / 7,669,628; needs disambiguation 18 / 4,752,414; needs symbol/lane mapping 811 / 915,071; no deterministic SEC match 68 / 525,076; IEX name missing 444 / 496,430. Validated the 86-era event/status group against cached SEC submissions for 53 candidate CIKs (current/former registrant name intervals, current tickers, earliest SEC filing date): 75 eras / 15,478,321 rows validated; 10 eras / 188,442 rows rejected because the candidate entity's first SEC filing postdates the era (ECR, JONE, NANO, BACQ, SVACU#001, PELI, MLAC#001, MLACU#001, FGMCU#001, BREZU#001); SQLLW#001 (290 rows) rejected on name-interval mismatch. New `utils/import_current_evidence_ticker_identity_facts.py` dry-run then `--apply` imported 75 facts (`identity_fact_total` 18,105→18,180). Rebuilt queues: usable 16,750→16,825/25,622 eras (65.67%), 990.52M→1,006.00M/1,034.33M rows (97.26%), corroborated 2,599→2,674; remaining current-evidence bucket 1,757→1,682 eras / 15.02M rows; priority queue unchanged 4,121 / 2.90M rows; truly-missing 8,872 / 43.81M → 8,797 / 28.33M rows; full pytest 699 passed; ruff clean. Outputs under `reports/dead-ticker-review/current-evidence-{triage,validation}/`. `[CA][REH][KBT][CDiP]`

- 2026-12-26 (top-750 completion — local, no waves/subagents): Closed the `312` curated top-750 eras. `utils/refresh_name_curation_directory_evidence.py` rescanned the 119 Wayback NasdaqTrader captures; `utils/nasdaq_symdir.py` now maps IEX `+` → NYSE `$` (`BAC+A`→`BAC$A`), filling 20 rows / 585,860 rows. `utils/import_name_curation_identity_facts.py` gained `--cik-resolution-path` and `--include-web-lead`: import-2 50 eras / 1,954,033 rows; import-3 24 eras / 407,941 rows (23 web-lead with URL + 1 refreshed directory). New `utils/import_sec_filing_ticker_identity_facts.py` read in-era 10-K cover/Item 5 or 8-K exhibit evidence for the last 10 eras / 101,049 rows (PACE, CLA, NSH, TVIA, FNBC, LBIO, CERU, TASR, URRE, BFT+); fixed three symbol-reuse CIK errors (PACE 1644509→1819404, CLA 1571329→1816581, NSH 1223786→1816017); BFT+ recorded via documented IEX `+`→NYSE `.U` unit mapping (BFT.U) plus Form 25 removal accession. Re-ran lane parent import (13 eras / 117,064 rows). Rebuilt queues: top-750 750/750 usable (84.71M rows; was 438/750); tiers 342 verified / 372 corroborated / 36 openfigi_asserted; overall usable 16,750/25,622 eras, 990.52M/1,034.33M rows (95.76%); corroborated 2,287→2,599; priority queue 4,429/9.10M→4,121/2.90M; truly-missing report 9,184/50.45M→8,872/43.81M; 695 tests pass; ruff clean. Outputs under `reports/dead-ticker-review/top750-completion/{name-curation-refresh,name-curation-import-2,name-curation-import-3,final-ten-sec-filings}`. `[CA][REH][KBT][CDiP]`

- 2026-12-25 (local identity cleanup — no waves, no subagents): (1) OpenFIGI contested adjudication. Root cause: `openfigi_era_binding._form25_names_by_era` read Form 25 `catalog_name` (security description, e.g. "Class A Common Stock, $0.001 par value", state tags like "TEXAS", or "(TICKER) (CIK …)" display names) as the issuer name, and `_corroboration_label` compared with the weaker `normalize_issuer_name` (no `/VA/` tags, `&`/`AND`, truncation prefix). New `utils/issuer_name_agreement.py` filters unusable references, prefers `catalog_issuer`, compares through `normalize_name`/`strip_security_descriptors` plus a guarded word-prefix rule (blocks SPAC sequels like "Corp IV" vs "III"); new `utils/adjudicate_openfigi_contested.py` (dry-run default, `--apply`) re-tiered the 1,315 contested best-tier facts: 656 → `corroborated` (75.42M trade rows), 136 → uncorroborated `openfigi_asserted` (40.87M rows; only reference was an unusable Form 25 description), 523 stayed contested (9.38M rows). (2) Instrument classifier: usable canonical OpenFIGI `instrument` (verified/corroborated, or non-contested `openfigi_asserted`) now overrides the symbol regex; curated lane seeds (`utils/build_lane_instrument_seeds.py` → `data/instrument_lane/lane_instrument_seeds.csv`, 116 rows, 59 active type seeds) cover lane eras with no canonical fact; precedent: canonical > lane seed > IEX hint > symbol patterns > issuer hint > common. Review cohort fund_or_trust 588 → 7,250, operating 17,839 → 10,920; queue head no longer TVIX/SPLG/UGAZ/DGAZ/GIM/PMX. (3) Parent-issuer lane import: new `utils/import_lane_parent_identity_facts.py` (dry-run default, `--apply`) imported 51 previously unresolved lane eras / 782,064 trade rows as `corroborated` facts from cached SEC submissions metadata (terminal/event filing near `last_day`, parent CIK + issuer; source = data.sec.gov submissions URL; skipped 8 already-resolved, 18 existing usable OpenFIGI, 14 submission-cache-missing, 15 no CIK, 7 ambiguous, 3 no filing). Results after queue rebuilds + V3 local/apply (cohort manifest refreshed to digest 20d17093…; stage `4b57bfd60961277511f6`): usable-default identities 15,595 → 16,438 eras / 1,034.3M → 983.9M of 1,034.3M trade rows (83.8% → 95.1%); best tiers verified 1,159 / corroborated 2,287 / openfigi_asserted 13,515 (523 contested) / none 8,661; priority queue 4,567 → 4,429 eras, 10.63M → 9.10M trade rows; truly-missing report refreshed 10,268 / 190.5M → 9,184 / 50.45M. New tests: issuer_name_agreement, adjudicate_openfigi_contested, build_lane_instrument_seeds, import_lane_parent_identity_facts, classifier canonical/lane clauses; full pytest + ruff clean. Left for user: TCB#001 drop-vs-map; tail strategy re-evaluation on the new distribution. `[CA][REH][KBT][CDiP]`

- 2026-12-25 (batches 04/06/07/09/10 — wave end): Imported the five remaining wave batches: 04/06/07/09 at 25/25 verified; 10 at 24/25 (TCB `needs_manual_review`: era end 2017-05-05 is a data artifact — SEC ticker archive maps TCB to TCF Financial Corporation, which kept trading; left blank). The batch-10 child hit its 90-call cap before writing; parent wrote template+summary from its returned rows (fixed one ragged CSV row). Overrides 581 → 705. Rebuilt queues → V3 local+apply stage `8ffd8769b17d86c5fdaa` → rebuilt queues again: verified identity 1,035 → 1,159, verified events 348 → 472; priority queue 4,691 → 4,567 eras, 18.14M → 10.63M trade rows (operating 2,383 → 2,259); resolved-excluded 10,169 → 10,170. Migration test pins 705/468. Left unresolved from the wave: TCB#001 (manual review) and UGAZ (held instrument-lane ETN). `[CA][REH][KBT][CDiP]`

- 2026-12-25 (batches 02/03 + fixes): Imported wave batches 02/03 — batch-02: 24 verified + UGAZ held (`held_instrument_lane`, ETN), overwriting the invalid stub; batch-03: 25 verified (the child finished research but hit its 90-iteration cap before writing files; parent wrote the template/summary from its returned per-row evidence). Overrides 533 → 582. First V3 run aborted `verified override on vanished era: SOL#002`: the July `era_id_remap.csv` predates the Dec re-segmentation (992 current queue ids are absent from the map), so `_translate_rows` now lets overrides whose era id is already in the current review cohort pass unchanged (the vanished-era raise still applies; added `test_migration_keeps_override_on_era_segmented_after_remap`). Also surfaced a pre-existing misattachment: the old SOL#001 override (Emeren, event 2025-12-12) sat on the short 2016-2017 SOL#001 era (event 3,035 days past last_day) after the same split — removed the stale override row, and because `CanonicalFactStore.merge` is append-only (`setdefault`) the two stored SOL#001 facts survived, so they were removed directly from `identity_facts.jsonl`/`event_facts.jsonl`. Learned: the review/priority queues join `canonical_*` from the fact store (not the overrides CSV), so they must be rebuilt both before and after the V3 apply. Rebuilt; V3 local+apply stage `9571b5ee6635b032454c`: verified identity 987 → 1,035, verified events 300 → 348; priority queue 4,739 → 4,691 eras, 25.54M → 18.14M trade rows (SOL#001 625 rows back in at rank 1,148; SOL#002 verified, out of queue). Migration test pins 581/344. Remaining batches 04/06/07/09/10 (125 rows, ~7.5M trade rows) dispatched in parallel. `[CA][REH][KBT][CDiP]`

- 2026-12-25: Banked the 69 verified overrides already on disk from the 2026-12-23 wave (batches 01/05/08; 23+21+25 verified rows imported via `import_dead_ticker_manual_overrides.py`; batch-02 template was an invalid stub with empty proposed fields — rejected). Overrides CSV 464 → 533; rebuilt review/priority queues (unresolved 4,808 → 4,739 eras, 33.64M → 25.54M trade rows; operating route 2,500 → 2,431). First V3 apply aborted `review population changed` although membership was identical (25,622 ids): the recovered 2026 IEX snapshots changed `instrument_type` on 207 eras (184 `iex_current_symbol_only` operating→fund via 2026 ETF ticker reuse, 12 operating→fund and 11 fund→operating via changed-during-window). Refreshed `cohort_manifest.json`/`review_cohort.jsonl` (digest 643ed780…), V3 local+apply (stage `63bbe3c8822f1e95f81e`, verified identity 918 → 987, verified events 231 → 300). Then gated the instrument classifier: `iex_product_hint`/`iex_latest_issuer` fund rules only apply to in-era snapshot confidences (`iex_snapshot_overlap`, `iex_snapshot_changed_during_window`, `iex_snapshot_removed_before_latest`; new `IEX_ERA_HINT_CONFIDENCES`, optional `iex_entity_confidence` arg on `classify_instrument`) so ticker reuse by 2026 ETFs (SIX → GLOBAL X MAGNIFICENT SIX ETF, ANSS → LEVERAGE SHARE 1X SH ANT ETF) no longer marks old operating eras as fund. Rebuild moved 1,283 current-symbol-only rows back to operating (fund_or_trust 1,871 → 588; operating 16,557 → 17,839; unresolved queue unchanged 4,739). Cohort digest refreshed to b5a985ad…; V3 apply stage `fc48a30d145ed739fe27` (verified identity 987, events 300). Migration test pins 533/296; added gate tests in `tests/test_instrument_classifier.py`. Next: 7 pending wave batches (02 redo + 03, 04, 06, 07, 09, 10 = 175 eras / 15.1M trade rows); `resolution-wave1/` is a duplicate of the Dec 23 inputs — do not run. `[CA][REH][KBT][CDiP]`

- 2026-12-24: Saved the OpenCode Go allowance audit, token-efficiency recommendations and proposed shared-harness policy in `docs/AGENT_TOKEN_EFFICIENCY.md`. Recommendations distinguish behavioral guidance from enforceable output/budget/quota controls; no runtime settings, research artifacts or canonical identities changed in this documentation step. Follow-up: pilot filtered worker inputs, repair deprecated goal judge, review auxiliary/search routing and obtain approval before global harness changes. `[PA][KBT][CDiP]`

- 2026-12-23: Added IEX snapshot availability to the truly-missing-eras gap analysis. Recovered 25 daily entity snapshots (`2026-11-06`→`2026-12-11`) from the options-analysis reference cache and fetched `2026-12-23`; reran `build_iex_entity_enrichment.py` (114 valid / 3 invalid snapshots, 14,622 entity symbols, 1,451,489 rows; previously 88 valid / 13,426 symbols / 1,105,836 rows), rebuilt the review/priority queues (priority 4,829→4,808 rows) and reran the truly-missing-eras gap report. `truly_missing_eras_by_year_report.md` now includes an IEX Snapshot Availability section: 2,208/10,268 truly missing eras have IEX entity evidence (21.5%; 2,145 before recovery, +63, all current-symbol-only listing evidence), 8,060 remain unmatched. Snapshot gaps remain `2026-06-29`→`2026-11-05` and `2026-12-14`→`2026-12-22`, plus 3 corrupt June snapshots (`2026-06-10`–`2026-06-12`). Added a weekday 20:10 ET cron `iex-entities-json-daily` (`4e5d66faed0a`) to keep capturing the endpoint for future gaps.

- 2026-12-23: Delegated follow-up completed. (1) Productized the NasdaqTrader snapshot curation pipeline: new stdlib modules `utils/nasdaq_symdir.py` and `utils/nasdaq_symdir_cik.py` (snapshot parsing, symbol variants, era matching, name cleaning, instrument flagging, SEC CIK index/submissions disambiguation) plus `tests/test_nasdaq_symdir.py` and `tests/test_nasdaq_symdir_cik.py`; instrument-lane processing added `utils/instrument_lane_resolution.py` + `utils/build_instrument_lane_resolution.py` + `tests/test_instrument_lane_resolution.py`. Ruff clean; full pytest passes. (2) Imported 50 more event-backed verified overrides: next 25 operating rows from the current queue (`top250-curation/next25b_*`, sources documented in `next25b_summary.md`) and top 25 operating rows from ranks 251-500 (`ranks251-500-curation/top25_event_*`); both templates 25/25 verified, no duplicates/overlaps, applied via importer. Overrides CSV 414 → 464 rows. Rebuilt review queue (25,622; 464 manual verified) and priority queue (4,879 → 4,829 rows; 42.92M → 34.11M trade rows); V3 local + apply stage `1b01ae78fc65c885c7c6`: verified identity 868 → 918, verified events 181 → 231; migration test pins 464/227. (3) Instrument-lane resolution processed all 116 routed rows: parent CIK identified for 94/116 (66 from selected CIK, 28 exact name lookup; 7 ambiguous, 15 missing); evidence status: 53 terminal-filing candidates, 24 event-filing candidates, 14 submission-cache-missing, 3 no relevant filing; outputs `reports/dead-ticker-review/instrument-lane-curation/instrument_lane_resolution_candidates.csv` and `instrument_lane_resolution_report.md`. (4) Spot-checked all 24 ranks 501-750 web-lead names against SEC/OCC/issuer sources: 24/24 confirmed, 0 corrected, 0 uncertain (`web_lead_spotcheck.csv`/`.md`). (5) Tail coverage decision note written at `reports/dead-ticker-review/tail-coverage-strategy.md`: stop manual batches at rank 750 (top-750 = 96.6% of queue volume), continue event-proofing curated rows, and use a licensed security master if broader tail coverage is required. `[CA][REH][KBT][CDiP]`

- 2026-12-23: Follow-up steps completed. (1) `snapshot_cohort` now sorts cohort rows by `symbol_era_id` before fingerprinting, so review-queue priority re-sorts after override imports no longer trip the stable-cohort guard; added order-independence and population-change tests, refreshed `cohort_manifest.json`/`review_cohort.jsonl` to the sorted hash (`bf347d50…`). (2) Event-proofed the next 25 unresolved operating eras by `trade_rows` (LGF.B, NEX, GSX, DNR, CS, MDR, CBS, RE, WLTW, CREE, SGMS, EURN, FCAU, FTR, WPG, ERI, SPN, RDS.B, AKRX, CPG, LK, I, STAR, LLNW, LL) against SEC filings/exchange notices/issuer releases; imported 25/25 verified overrides (overrides 389 → 414 rows; template and dry-run/apply summaries in `top250-curation/next25_*`), rebuilt review/priority queues, and ran V3 local/apply (stage `a3c5ce51e5ba9d24f9af`; verified identity 868 = 843 + 25; verified events 181; priority queue 4,904 → 4,879 rows, 56.95M → 42.92M trade rows). (3) Finished batch 251-500 CIK gaps: 23 operating gaps resolved via SEC company search/submissions, TBC/SCE-J/FRC-N/FRC-M and remaining fund/ETN rows routed to the instrument lane; all operating-route rows now have selected CIKs (242/250 selected after manual First Republic registrant choice; 8 remaining are instrument-lane). (4) Wrote `reports/dead-ticker-review/instrument-lane-curation/` for 116 instrument/fund rows across batches 1-3 with parent hints and evidence URLs. (5) Added ranks 501-750 name-curation batch under `reports/dead-ticker-review/ranks501-750-curation/`: 250/250 names, 184 selected CIKs, 72 instrument-lane; cumulative top-750 covers 96.6% of original queue volume. (6) Refreshed `~/projects/PROJECTS.md` to the 2026-12-23 post-reboot inventory (3 tmux sessions, observed listeners, no orphaned long-running workers). Updated migration count pins and added 2 cohort tests. `[CA][REH][KBT][CDiP]`

- 2026-12-23: Top-250 completion, V3 propagation, and ranks 251-500 batch. (1) Event-proof pass: verified 25 top-volume eras against SEC filings/exchange notices/issuer releases (e.g. GPS symbol_change 2024-08-22 GAP; VIAC 2022-02-17 PARA; CTL 2020-09-18 LUMN; PEAK 2024-03-04 DOC; ANTM 2022-06-28 ELV; SYMC 2019-11-05 NLOK; JCP bankruptcy delisting 2020-05-18; LGF.A separation/symbol_change 2025-05-07 STRZ), imported via `import_dead_ticker_manual_overrides.py` (dry-run then apply: 25/25 verified; overrides 364 -> 389 rows). (2) Cleared all 40 ambiguous same-name CIKs using SEC submissions era filing activity (`resolved_by_era_filings=40`), plus manual corrections for WISH (1822250), BFR (913059), MSG (1636519), FRED (724571), TTS (1552800), EROS (1532981), QVCA (1355096). All 243 operating-route rows now have selected CIKs; 7 fund/ETN rows routed to `instrument_or_fund_lane`; remaining 6 no-CIK rows are instrument-lane only. (3) Rebuilt review queue (25,622 rows; 389 manual verified) and priority queue (4,904 rows, 56.95M trade rows, down from 4,929 / 87.70M); ran V3 `--local-only` then `--apply --local-only` (stage `4525d7d984a51750dec1`; canonical identity facts 17,420; verified identity 843 = 818 + 25; event verified 156). Note: V3 `snapshot_cohort` is row-order sensitive; review queue was restored to `data/resolution/review_cohort.jsonl` order after rebuild because membership was unchanged (follow-up: order-independent cohort hash). (4) Ranks 251-500 batch built under `reports/dead-ticker-review/ranks251-500-curation/`: 250/250 names (205 directory single name, 13 renamed, 12 near-era, 20 web-lead SPAC/legacy gaps), 217 selected candidate CIKs (177 unique confirmed, 36 resolved by era filings, 2 exact dated, 2 exact no-overlap), 2 ambiguous, 31 no-CIK-candidate; cumulative top-500 covers 93.6% of original priority-queue volume. Outputs and full stats in both curation report files. `[CA][REH][KBT][CDiP]`

- 2026-12-23: Top-250 ticker-name curation follow-up — SEC CIK disambiguation and override-candidate template. Fetched `data.sec.gov/submissions` JSON for 415 candidate CIKs and checked exact normalized issuer-name matches (current + former names) against the era snapshot window: 239/250 rows have an exact SEC registrant-name match; 199 rows have a selected candidate CIK (150 unique confirmed, 16 resolved single exact+dated, 2 resolved single exact name-only, 31 provisional by unique current ticker). 40 rows remain ambiguous because several SEC registrants share the same normalized name (e.g. JCP, CBS, YHOO, PIR); 11 have no exact match (TVIX, SPLG, EROS, UGAZ, DGAZ, VXXB, RTL, TTS, QVCA, MSG and FRED, i.e. fund/ETN-shaped rows plus a few name-cleaning gaps). Built `top250_resolution_template_candidates.csv` (250 rows, `research_status=needs_event_proof`) and ran the existing importer dry run: 0 verified rows, no override mutation. No rows imported because directory snapshots prove dated symbol→name, not delisting/rename event type/date. Outputs: `reports/dead-ticker-review/top250-curation/top250_name_evidence_enriched.csv`, `top250_resolution_template_candidates.csv`, `manual_override_import_dry_run_summary.json`, updated report. Next: verify term-event filings for top-volume candidates, then fill event fields and import. `[CA][REH][KBT][CDiP]`

- 2026-12-23: Top-250 unresolved ticker-era name-curation pass started (top 250 by `trade_rows`, 74.8M rows = 85.3% of the 87.7M-row priority queue; 244 operating-company + 6 share-class routes). Pulled 118 Wayback captures (2016–2026) of NasdaqTrader `nasdaqlisted.txt`/`otherlisted.txt` symbol directories and matched era symbols against snapshot-date directory names: 246/250 eras had in-era or nearest-era directory evidence, 4 short-lived SPAC eras (CCIV, STPK, IPOB, IPOC) resolved from SEC/issuer web sources. All 250 rows now have a candidate issuer name; 226 are single-name `ok` flags, 14 show in-era name variants, 7 are fund/ETN/SPDR-shaped instrument review rows, and 6 lack an in-era snapshot. Exact normalized-name CIK cross-check against SEC `cik-lookup-data.txt`: 221 rows matched ≥1 CIK (177 unique, 44 ambiguous), 29 no match. Outputs: `reports/dead-ticker-review/top250-curation/top250_name_evidence.csv` (per-row names, raw variants, snapshot dates/counts, Wayback URLs, CIK candidates, flags), `top250_name_evidence.stats.json`, and `top250_name_curation_report.md`. Not yet imported into manual overrides (event type/date proof still required); next step is spot-checking the 226 `ok` rows and disambiguating the 44 multi-CIK names with SEC submissions metadata. `[CA][REH][KBT][CDiP]`

- 2026-12-23: Idle-state audit (no code or data changes). `main` is clean at `d97379a` (2026-08-16) and in sync with `origin/main`; no IEXScoper, parser, or resolver processes are running, and the old `IEX` tmux workspace is gone (tmux reset to sessions `0`/`1` after the 2026-12-22 reboot). The full suite collects 600 tests across 84 test files and passes in ~7.6 s (`uv run --no-sync -m pytest -q`). Canonical store intact: `identity_facts.jsonl` 16,577 rows (818 `verified` / 1,580 `corroborated` / 14,179 `openfigi_asserted`), `event_facts.jsonl` 745, `observation_facts.jsonl` and `research_decisions.jsonl` 25,622 each, `resolver_attempts.jsonl` 5,659, `historical_ticker_identities_projection.csv` 143 rows, and `evidence_registry.sqlite` (910 MB) passes `PRAGMA quick_check`. All `.env` keys are populated (values not logged); repo is 6.1 GB with 819 GB free on `/`. History note: the "Next operational step" identity-first high-impact run below was executed 2026-07-19 in rounds 1–3 — round 3 covered 1,991 input rows with 1 verified terminal-ready import (`HALL#001`), 454 identity-only holds, 1,536 no-identity-found, and 1,990 `automation_exhausted`, all from local cache with zero SEC network requests. `[KBT][REH][CDiP]`

- 2026-08-16: SIC/sector classification, Phase 35 (verified BDC-election auto-accept —
  revisits a deliberate Phase 19 decision with new evidence). User: "/goal do this:
  sourcing names for the no-identity-issuer population, or building the blank-SIC/BDC
  verification path properly." After Phase 34 exhausted the narrow-normalize_name vein
  (found only 2 names for a new suffix-based tie-break, too small a yield to justify a
  new inference mechanism; found `blank_sic_lead_high_confidence`'s existing 13 leads
  were all real, well-known Business Development Companies — a coherent pattern worth
  investigating further), the user redirected explicitly toward the BDC path.
  Phase 19's own docstring already extensively evaluated and explicitly *rejected*
  auto-accepting blank-SIC leads: even the strengthened "entityType=operating +
  substantive filing in era" bar (`_is_high_confidence_lead`) was found insufficient,
  because the real `FIRST REPUBLIC BANK` case — genuinely correct — fails that same
  bar too (it files its real 10-Ks with its banking regulator, not SEC; SEC only ever
  sees ownership-disclosure forms for it). "No reliable way to tell 'genuinely the
  right company, files elsewhere' from 'coincidental secondary filer' exists in this
  repo's data" — until now. Investigated whether Business Development Companies (BDCs,
  a specific regulated structure under the Investment Company Act of 1940 — which
  explains why they legitimately carry no conventional industry SIC code, unlike an
  operating company) have an independent, structural, unforgeable identity signal:
  Form N-54A, the formal, self-filed, one-time legal election to be regulated as a
  BDC. Unlike every signal `_find_blank_sic_lead` already considers (which are all
  either timing-based or, worse, forms *any unrelated third party can file about a
  CIK* — SC 13G, Form 3/4/5), N-54A can only ever be filed by the registrant itself
  about itself. Live-confirmed all 13 of the then-current `blank_sic_lead_high_confidence`
  population have exactly one N-54A filing each (`AFC Gamma`, `Apollo Investment Corp`,
  `BlackRock Capital Investment Corp`, `Owl Rock Capital Corp`, among others), zero
  with older filing-history shards this repo's convention doesn't read anyway (so no
  risk of a real N-54A rolling off an unfetched archive for this specific population).
  This is genuinely new evidence beyond what motivated Phase 19's caution: a
  structural, non-timing-based signal that specifically rules out the "coincidental
  secondary filer" risk that made the earlier, weaker bar untrustworthy.
  **Implementation**: `sec_sic_client.py` gained `BDC_ELECTION_FORMS = {"N-54A"}` and a
  new `bdc_election_filed` field on `fetch_filing_activity`'s result (a free re-read of
  the already-fetched submissions payload, same pattern as every other field there).
  `edgar_company_search_match.py` gained `_find_verified_bdc_match` — requires
  everything `_find_blank_sic_lead`'s existing high-confidence bar already requires
  (name match, `entityType="operating"`, a substantive filing landing in `era_span`)
  *plus* an N-54A filing ever on record — and a new `BASIS_VERIFIED_BDC_ELECTION`
  match basis. When found, this now returns an accepted `STATUS_MATCHED` result
  (`sic`/`sic_description` left honestly blank, not fabricated) instead of an
  informational lead — the *only* candidate class promoted this way; every other
  blank-SIC lead (BDC-shaped or not) that doesn't also clear the N-54A bar stays
  exactly as informational as before Phase 19 originally decided. Downstream handling
  needed zero changes: `build_era_sector_enriched.py`'s `sic_coverage_status` already
  has a dedicated `cik_no_sic` state (CIK resolved, SIC genuinely absent) distinct from
  both `sic_and_sector` and `no_cik`, precisely for this shape.
  6 new test cases (a positive case proving the promotion, and an explicit regression
  case proving a high-confidence lead *without* N-54A still stays informational-only,
  unchanged from before); 600 tests pass (was 596); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`): **14** BDCs verified and promoted to
  matches (13 from the original sample plus `MVC CAPITAL INC`, CIK 1099941, found
  fresh in the wider run and live-spot-checked correct: real BDC, blank SIC,
  `entityType=operating`, N-54A filed 1999-12-07). `blank_sic_lead_high_confidence_count`
  correctly dropped from 13 to 0 (every prior high-confidence lead that also had N-54A
  graduated out of the "lead" category entirely). Reconciled: resolved-CIK era rows
  14,616 -> **14,635** (+19); distinct CIKs resolved 8,792 -> **8,799** (+7);
  `cik_no_sic` coverage status now covers **590** era rows total; manual-research
  worklist 10,710 -> **10,691 eras**, 121.4M -> **120.8M** trade rows. All 14 BDC
  symbols confirmed correctly removed from the manual-research worklist.
  `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 34 (fuse a possessive-contraction
  apostrophe in `normalize_name`). Continuing the autonomous "/goal ... then merge,
  then continue the cycle" directive after PR #37, Phase 33. Investigated the
  `no_candidates` bucket (52 names with zero EDGAR candidates at every truncation
  level) for a new, unexplored shape — most are ETFs (a genuinely different problem,
  not name-matching), but several real operating companies stood out:
  `PCTEL INC`'s real registrant is `"PC TEL INC"` (a genuine base-name word-split, not
  punctuation — deliberately not pursued, since blindly inserting/removing spaces
  between letter groups is a fundamentally riskier transformation than any punctuation/
  suffix normalization fixed so far, with real potential to over-match unrelated
  companies); `CONN'S INC`, `FLANIGAN'S ENTERPRISES INC`, and `ART'S-WAY MANUFACTURING
  CO` all trace to the same real, narrow, safe gap: SEC's own registered names
  (`"CONNS INC"`, `"FLANIGANS ENTERPRISES INC"`, `"ARTS WAY MANUFACTURING CO INC"`,
  confirmed live via `CIK=<ticker>` lookup) drop a possessive apostrophe entirely,
  while `normalize_name`'s punctuation-stripping converts it into a token-splitting
  space instead, leaving a stray one-letter `"S"` token (`"CONN"` + `"S"`) that never
  matches SEC's fused `"CONNS"`.
  Added `POSSESSIVE_APOSTROPHE`, deleting an apostrophe only when immediately followed
  by a bare `"S"` (the possessive-contraction shape) — narrow by construction, an
  apostrophe anywhere else in a name (e.g. `"O'Brien"`) still becomes a space exactly
  as before. Collision-risk check: zero new ambiguous-name collisions across the full
  SEC current-listings index (22 either way). Cache-only quantification: 4 names newly
  resolve (`ART'S-WAY MANUFACTURING CO`, `CONN'S INC`, `FLANIGAN'S ENTERPRISES INC`,
  `RUTH'S HOSPITALITY GROUP INC`), zero network calls, zero cache misses; all
  spot-checked against cached SIC data, correct (farm machinery, electronics retail,
  and two restaurant chains). 6 new test cases (including a negative case proving the
  fix stays narrow); 596 tests pass (was 590); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`): Tier E matched 3,186/4,314 ->
  **3,190/4,314** (+4). All 4 quantified names confirmed resolved with the predicted
  CIK — two via Tier E directly, two via Tier D's own exact-match index benefiting
  from the same shared `normalize_name` fix. Reconciled: resolved-CIK era rows 14,598
  -> **14,616** (+18); distinct CIKs resolved 8,788 -> **8,792** (+4); manual-research
  worklist 10,728 -> **10,710 eras**, 122.2M -> **121.4M** trade rows.
  Also traced (no code change, both genuine negative results): `MYLAN NV`'s two real
  sequential Mylan entities remain a structurally hard tie, correctly left ambiguous;
  `PCTEL INC` needs a base-name-word-split fix deliberately out of scope for its
  over-match risk. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 33 (accept a backslash jurisdiction tag
  alongside the forward-slash form). Continuing the autonomous "/goal ... then merge,
  then continue the cycle" directive after PR #36, Phase 32. Re-scanned the fresh
  worklist top rows now that Phases 30-32's ticker fallback and broader matching exist.
  `MYLAN NV` (rank 9) traced to a genuinely hard, structurally ambiguous tie — two real
  Mylan entities (the pre-2015 `Mylan Inc.`, CIK 69499, and the 2015 Netherlands
  restructuring `Mylan N.V.`/`Mylan II B.V.`, CIK 1623613) both show plausible filing
  activity spanning the 2016-2020 era, so `_disambiguate_by_filing_activity` correctly
  refuses to guess — a legitimate negative result, not a bug, closed out. Checking
  several other renamed-successor names (`EVERNORTH HEALTH INC`, `VANTOR PARENT INC`,
  `BORGWARNER JERSEY LTD`, `REWORLD HOLDING CORP`, `AUCTANE INC`, `GOTO GROUP INC`)
  found their tickers have no SEC ticker-registry entry at all (same class of dead end
  as `HTA`/`AGN`, confirmed via live `curl`) — these need a source this pipeline
  doesn't have, not a narrow fixable gap.
  `AGILITI INC` (`AGTI`) did resolve a CIK via the ticker fallback (1749704) but didn't
  validate: the real registrant's name is `"AGILITI, INC. \DE"` — SEC's own submissions
  data uses a *backslash* instead of a forward slash for the jurisdiction tag,
  confirmed directly against `data.sec.gov` (not a rendering artifact of any one
  endpoint). `JURISDICTION_SUFFIX` only accepted the forward-slash form. Widened to
  accept either slash direction. Zero occurrences of this shape anywhere in the
  current-listings index (these names are only reachable via the Phase 30 ticker
  fallback, since they've delisted/renamed), so the collision check found nothing new
  either way (22 ambiguous groups, unchanged).
  Cache-only Tier E quantification: 6 rows across 4 distinct real companies newly
  resolve — `AGILITI INC`; `DIAMOND EAGLE ACQUI -CW26`/`-CL A`/`CO` (3 rows, one real
  company: Diamond Eagle Acquisition Corp., which completed its real, well-known 2020
  SPAC merger to become DraftKings Holdings); `LANDEC CORP` (renamed Lifecore
  Biomedical in 2022); `PROTAGENIC THERAPEUTIC -CW25`. Zero network calls, zero cache
  misses; all spot-checked against cached SIC data, correct. 4 new test cases; 590
  tests pass (was 587); ruff/bandit clean (fixed another un-escaped-backslash
  `SyntaxWarning` in the module docstring along the way, same fix as Phase 31).
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`): Tier E matched 3,180/4,314 ->
  **3,186/4,314** (+6). All 6 quantified rows confirmed resolved with the predicted
  CIK. Reconciled: resolved-CIK era rows 14,592 -> **14,598** (+6); distinct CIKs
  resolved 8,786 -> **8,788** (+2); manual-research worklist 10,734 -> **10,728 eras**,
  122.6M -> **122.2M** trade rows. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 32 (fuse dotted abbreviations in
  `normalize_name` — with a real safety correction as a side effect). Continuing the
  autonomous "/goal ... then merge, then continue the cycle" directive after PR #35,
  Phase 31. Investigated `US SILICA HOLDINGS INC` (worklist rank 20, carrying a
  `blank_sic_lead` to a defunct legacy shell): its real, correctly-SIC'd (1400, Mining
  & Quarrying) EDGAR candidate is `"U.S. SILICA HOLDINGS, INC."` — but
  `normalize_name`'s `NON_ALNUM` step converts every internal period into a
  token-splitting space, turning `"U.S."` into two stray single-letter tokens `"U"`/
  `"S"` instead of fusing to `"US"` (matching OpenFIGI's own unpunctuated form). Scanned
  the current-listings index for the same shape: **182 names** carry a dotted
  abbreviation (`"S.A."`, `"N.V."`, `"L.P."`, `"S.A.B."`, among others) — and since
  `"SA"`/`"NV"`/`"LP"` are all recognized `LEGAL_SUFFIXES` entries, this bug was ALSO
  silently blocking suffix-popping for every one of them (`"L.P."` splitting to `"L"`+
  `"P"` never matches the whole-token `"LP"` check).
  Added `DOTTED_ABBREVIATION` (collapses 2+ consecutive single-letter-plus-period
  groups, e.g. `"S.A."` -> `"SA"`), applied before general punctuation-stripping.
  **Collision-risk check surfaced something more consequential than the usual "zero new
  collisions" or "previously unreachable anyway" outcomes of prior phases**: 6 new
  ambiguous-name groups (`BROOKFIELD INFRASTRUCTURE`, `BROOKFIELD RENEWABLE`,
  `CHENIERE ENERGY`, `NAVIOS MARITIME`, `ORION`, `STAR`) — each a real "Corp + sibling
  LP" pair that only collided because the fix correctly stripped `"L.P."`/`"S.A."`
  suffixes that were previously blocking that stripping. Traced whether any of the 22
  currently-resolved symbols across these 6 pairs would regress: **found a genuine
  pre-existing correctness bug, not caused by this fix, that this fix retroactively
  exposed and corrected**. Tier D's separate `_prefix_match_name` global-uniqueness
  mechanism had been silently resolving `NM` (Navios Maritime Holdings), `NAP`
  (Midstream Partners), `NMCI` (Containers), and `NNA` (Acquisition Corp) — four
  genuinely distinct real registrants, live-confirmed against `data.sec.gov` (CIKs
  1333172, 1617049, 1707210, 1437260 respectively) — all to the *same* CIK (1333172,
  Holdings), because only Holdings' name (no periods) stripped its `"Inc"` suffix
  cleanly enough to satisfy the prefix relation as the sole "unique" candidate. Once
  this fix correctly stripped the siblings' own `"L.P."`/`"Corp"` suffixes too, Tier D's
  uniqueness check correctly found *multiple* candidates and refused to guess — losing
  4 previously resolved-but-wrong rows (plus one more, `CQH`, a similarly-wrong
  Cheniere match) at the Tier D layer. Re-ran the full 2-script sequence a second time
  (the standard "regenerate consistent state" pattern already documented in
  `unresolved_issuer_names`'s own docstring) so these names — now correctly unresolved
  by Tier D — flowed into Tier E's more careful per-candidate search+validate pass:
  Tier E correctly resolved `NM` and `NNA` to their own genuinely distinct, correct
  CIKs (1333172 and 1437260), and correctly left `NAP`/`NMCI`/`CQH` unresolved rather
  than guessing. Net effect of the 6 newly-ambiguous groups: 2 previously-wrong matches
  became correct, 3 previously-wrong matches became honestly unresolved, 0 previously-
  *correct* matches were lost.
  Cache-only Tier E quantification (separately, for the main dotted-abbreviation
  yield): 30 names newly resolve (`US SILICA HOLDINGS INC`, `BUCKEYE PARTNERS LP`,
  `WILLIAMS PARTNERS LP`, `ARDAGH GROUP SA`, `CNOVA NV`, `INTERXION HOLDING NV`, among
  others), zero network calls, zero cache misses; 7 spot-checked against cached SIC
  data, all correct. 8 new test cases; 587 tests pass (was 581); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` run *twice* — the second pass
  specifically to let Tier E pick up the Navios/Cheniere names Tier D newly released —
  then `build_era_sector_enriched.py` + `build_sector_manual_research_worklist.py`):
  Tier E matched 3,153/4,314 -> **3,180/4,314**. 10 of the 30 quantified names
  spot-verified resolved with the predicted CIK in the final output. Reconciled:
  resolved-CIK era rows 14,565 -> **14,592** (+27, net of both the 30 new dotted-
  abbreviation matches and the 5 Navios/Cheniere corrections); distinct CIKs resolved
  8,766 -> **8,786** (+20); manual-research worklist 10,761 -> **10,734 eras**, 123.9M
  -> **122.6M** trade rows. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 31 (whitespace-tolerant bare
  share-class-letter descriptor). Continuing the autonomous "/goal ... then merge, then
  continue the cycle" directive after PR #34, Phase 30. Directly traced Phase 30's one
  residual open case: `TUSIMPLE HOLDINGS INC - A` still failed to validate even after
  the ticker fallback correctly resolved its real CIK (1823593). Root cause:
  `DESCRIPTOR_PATTERNS`' bare trailing share-class-letter pattern (`-[A-Z]$`, added
  earlier for `"EVERPURE INC-A"`-shaped names) requires the hyphen directly against the
  letter with no whitespace tolerance — unlike the `-CL A`/`-CLASS A` patterns, which
  already got this exact spacing fix back in Phase 12/24. Left un-stripped, the
  trailing `" - A"` survived into `normalize_name`, where it blocked the legal-suffix
  pop loop from ever reaching `"INC"`/`"HOLDINGS"` underneath it — comparing a
  4-token stripped issuer name against a 1-token fully-popped candidate name
  (`"TUSIMPLE"`), which fails even the broad `_is_prefix_relation` check's
  `MIN_PREFIX_TOKENS` floor.
  Widened the pattern to tolerate whitespace on both sides of the hyphen. Scanned the
  full unresolved population for the same shape: 23 names carry a `" - X"` trailing
  letter. Cache-only quantification (zero network calls, zero cache misses): 17 newly
  resolve (`TUSIMPLE HOLDINGS INC - A`, `SWITCH INC - A`, `ATRECA INC - A`, `COWEN INC
  - A`, `TRIBUNE MEDIA CO - A`, `TERRAFORM POWER INC - A`, `VERSO CORP - A`, `ZENVIA
  INC - A`, among others), spot-checked against cached SIC data, all correct. No
  full-index collision-risk replay needed here (unlike shared `normalize_name`
  changes): `DESCRIPTOR_PATTERNS` only ever strips OpenFIGI's query-side name, never
  SEC's own registered names, so it structurally cannot create a new ambiguity within
  the SEC index itself. 3 new test cases; 581 tests pass (was 578); ruff/bandit clean
  (fixed a `SyntaxWarning` from an un-escaped `\s` in the module docstring along the
  way — described the pattern in words instead, matching every prior phase's
  convention of avoiding literal regex syntax in docstring prose).
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~13 second Tier E pass — almost entirely
  cache hits, only the 23 affected names' query variants changed): Tier E matched
  3,130/4,314 -> **3,153/4,314** (+23). All 17 quantified names confirmed resolved with
  the predicted CIK, zero still unresolved. Reconciled: resolved-CIK era rows 14,536 ->
  **14,565** (+29); distinct CIKs resolved 8,750 -> **8,766** (+16); manual-research
  worklist 10,790 -> **10,761 eras**, 127.4M -> **123.9M** trade rows. Confirmed
  `TUSIMPLE HOLDINGS INC - A`'s ticker (`TSP`) no longer appears in the manual-research
  worklist — Phase 30's residual case fully closed. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 30 (Tier E ticker-lookup fallback — new
  capability, not a constant tweak). Continuing the autonomous "/goal ... then merge,
  then continue the cycle" directive after PR #33, Phase 29. With Phase 27's `INTL`
  bucket and dead-end call-outs exhausted, re-traced the worklist's top rows fresh:
  `HOLOGIC INC` (priority rank 2) and `SEAWORLD ENTERTAINMENT INC` (rank 9) both find
  irrelevant subsidiary candidates via every name-search truncation, never the real
  parent CIK. Live `curl` tracing found why: `HOLX`'s real CIK (859737) has an intact
  submissions history and current 10-K filings but is *invisible to `browse-edgar`'s
  name search entirely* (going-private deregistration removes it from that index, not
  from `data.sec.gov`); `SEAS`'s real CIK (1564902) renamed to "United Parks & Resorts
  Inc." in 2024 and a name search for the old name obviously can't find the new one.
  Both are found instantly via a different EDGAR quirk: `action=getcompany&CIK=<ticker>`
  accepts a ticker symbol in place of a numeric CIK, resolved via SEC's own persistent
  ticker-to-CIK registry, independent of `browse-edgar`'s name-search index. Live sample
  of the top 23 unresolved tickers: 15 resolved a CIK this way, several previously
  documented as structural dead ends for name-based matching (`INTERCEPT
  PHARMACEUTICALS IN`, `GLOBAL BLOOD THERAPEUTICS IN`, `LIFE STORAGE INC`, `GREAT LAKES
  DREDGE & DOCK CO`). Checked the known ticker-reuse risk this project has always
  avoided (Tier D's own docstring flags `IAC`/`USEG` as historically cited examples):
  both turned out to be genuine same-company renames (`IAC` -> "People Inc", `USEG` ->
  "Big Sky Industrial Inc."), not reuse by an unrelated company — and regardless, the
  design makes reuse safe by construction: the ticker only ever finds *one candidate to
  validate*, going through the identical acceptance gate as every other candidate
  source, so a genuinely reused ticker is rejected on name mismatch the same way an
  unrelated name-search hit already would be.
  **Implementation** (`utils/sec_company_search_client.py`, `utils/edgar_company_search_match.py`,
  `utils/build_edgar_company_search_matches.py`): added `lookup_cik_by_ticker` (same
  endpoint, `CIK=` param instead of `company=`, same cache, confirmed one `<cik>` tag
  regardless of `count`); `match_issuer_name` gained an optional `ticker` parameter and
  `_try_ticker_fallback`, tried once name search doesn't land on a match.
  `unresolved_issuer_tickers` maps each name to its one associated `symbol` — a name
  shared by 2+ distinct symbols (~2% of the population) is excluded rather than
  guessing which one, same "ambiguous means skip" posture as everywhere else.
  **Two real design gaps found and fixed before shipping, both via full real-pipeline
  runs, not just unit tests:**
  1. The ticker fallback only fired on a clean fall-through (zero candidates at every
     query level) — but a genuine `ambiguous_candidates` result (an over-cap
     single-word query, or an unresolved multi-candidate tie) returns *early* from
     inside the name-search loop, never reaching the fallback at all. This is exactly
     the highest-value shape (`FIRST REPUBLIC BANK/CA`, `EXPRESS INC`, `LIFE STORAGE
     INC`, `SWITCH INC - A`, `US SILICA HOLDINGS INC` all hit it). Fixed by extracting
     the existing loop into `_match_by_name` and making `match_issuer_name` a thin
     orchestrator that tries the ticker fallback whenever `_match_by_name` doesn't
     return `STATUS_MATCHED` — regardless of *which* non-matched status it returned.
     First real run: 6 ticker-lookup matches. Second real run (after this fix, same
     cached data — no new network calls): 27.
  2. Several of the live-sampled cases (`INTERCEPT PHARMACEUTICALS IN`, `GLOBAL BLOOD
     THERAPEUTICS IN`, `DECIPHERA PHARMACEUTICALS IN`, `RENT-A-CENTER INC`) still didn't
     validate even once the ticker resolved the right CIK — traced to `_names_match`'s
     existing narrow acceptance rule (Phase 22's deliberate limitation): OpenFIGI's
     28-character truncation lands mid-word on the trailing legal-suffix token itself
     (`"INC"` -> `"IN"`), leaving a whole extra token `_is_safe_final_token_truncation`
     doesn't recover — exactly the "extra trailing tokens" branch Phase 22 explicitly
     declined to use for the broad name-search path, because its only safety net there
     was uniqueness across the *entire* SEC index among loosely-matching candidates.
     The ticker fallback has a different, equally real safety net: the ticker registry
     already narrowed the field to exactly one candidate before any name check runs, so
     recovering this case here doesn't reopen Phase 22's false-positive risk (re-verified
     directly: `TPG PACE BENEFICIAL II COR-A` and `PRIME NUMBER ACQUISITION I C`, the two
     real Phase 22 false positives, both resolve to their *correct* entity via ticker
     lookup, since the ticker pins down which specific company, unlike a broad prefix
     search). Added `_names_match_broad`/`_matching_candidate_name_broad`/
     `_validate_ticker_candidate` — the ticker-fallback's own counterpart to
     `_names_match`/`_matching_candidate_name`/`_validate_candidates`, reusing Tier D's
     `_is_prefix_relation` instead of the narrower truncation check. Third real run
     (again, same cached data — no new network calls, just re-evaluating acceptance
     against what was already fetched): **253** ticker-lookup matches.
  Extensively spot-checked the full 253-row result before trusting it: the large
  majority (~200) are SPAC ("Acquisition Corp") shells where the only difference is
  OpenFIGI's truncated `"COR"`/`"CORP"` suffix, SIC consistently `6770` Blank Checks;
  live-verified 4 non-SPAC CIKs directly against `data.sec.gov` (`Crestwood Equity
  Partners LP`, `Giga-tronics` -> renamed "Gresham Worldwide, Inc." — found via
  `former_names`, confirmed real 2022 corporate history; `EXPRESS, Inc.` -> "EXP OldCo
  Winddown, Inc." post-bankruptcy; `RENT-A-CENTER INC` -> current "UPBOUND GROUP, INC.",
  ticker `UPBD`, found via `former_names` `"RENT A CENTER INC DE"`) — all correct, zero
  suspicious entries found across the full list.
  7 new/changed test cases (including a regression test for gap #1 and a paired
  recover/reject test for gap #2's broader matching); 578 tests pass (was 565);
  ruff/bandit clean. `edgar_company_search_match.py` is now 797 lines — well over the
  CSD 300-line review threshold (previously addressed once already, Phase 23's docstring
  extraction) and worth a similar cleanup pass in a future phase, though still far under
  the 1600-line hard cap.
  Real run (3 iterations as the fixes above landed; final numbers only):
  Tier E matched 2,904/4,314 -> **3,130/4,314** (net +226 vs. the pre-fix baseline).
  Reconciled: resolved-CIK era rows 14,219 -> **14,536** (+317); distinct CIKs resolved
  8,648 -> **8,750** (+102); manual-research worklist 11,107 -> **10,790 eras**, 142.6M
  -> **127.4M** trade rows (the largest single-phase drop in this entire cycle — several
  of the newly-resolved names carry very large trade-row counts: `LIFE STORAGE INC`,
  `GREAT LAKES DREDGE & DOCK CO`, `EXPRESS INC`, `CRESTWOOD EQUITY PARTNERS LP`,
  `RENT-A-CENTER INC`). `TUSIMPLE HOLDINGS INC - A` remains a residual open case (found
  a CIK via ticker live in the sample, but the persisted run still shows
  `no_validated_match` with `identity_disproven=false` — not yet root-caused, a future
  lead). `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 29 (add `"PUBLIC"` to `LEGAL_SUFFIXES` for
  `PLC`/"Public Ltd Co"). Continuing the autonomous "/goal ... then merge, then continue
  the cycle" directive after PR #32, Phase 28. With Phase 27/28's abbreviation-shaped
  leftovers resolved or confirmed dead ends (`DECOMA INTL INC` traced and closed as a
  genuine negative result — its only valid EDGAR candidate, CIK 853867, filed exclusively
  2002-2005, completely disjoint from the 2022-2025 era; `_provably_disjoint` correctly
  blocking a wrong match, not a bug), went back to the fresh worklist top rows.
  `HORIZON THERAPEUTICS PLC` (`HZNP`, priority rank 4) traced to a `LEGAL_SUFFIXES` gap:
  OpenFIGI's `"PLC"` abbreviation pops as a trailing legal suffix, but SEC's own
  registered name for the same entity spells it out as `"Horizon Therapeutics Public Ltd
  Co"` — `"LTD"`/`"CO"` already pop, but `"PUBLIC"` isn't a recognized suffix, so the pop
  loop stops one token short of where the abbreviated side lands (2 tokens vs 3).
  Checked first: every current-listings name ending in bare `"PUBLIC"` does so as part of
  this exact `"PUBLIC LTD CO"` pattern (5 real names — `PROTHENA CORP PUBLIC LTD CO`,
  `CRH PUBLIC LTD CO`, `VODAFONE GROUP PUBLIC LTD CO`, among others), never a genuine
  distinguishing final word on its own. Added `"PUBLIC"` to `LEGAL_SUFFIXES`.
  Collision-risk check (same full-index replay as every prior shared-`normalize_name`
  change): **zero new** ambiguous-name collisions (16 either way). Cache-only Tier E
  quantification: 2 names newly resolve (`HORIZON THERAPEUTICS PLC`, `KALERA PLC`), zero
  network calls, zero cache misses; both spot-checked against cached SIC data (2834
  Pharmaceutical Preparations; 0100 Agricultural Production-Crops, correct for Kalera's
  hydroponic-lettuce agtech business). 4 new test cases; 565 tests pass (was 561);
  ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`): both quantified names confirmed resolved
  with the predicted CIK via `resolved_cik`/`cik_source`, both gone from the
  manual-research worklist. Reconciled: resolved-CIK era rows 14,207 -> **14,219** (+12);
  distinct CIKs resolved 8,645 -> **8,648**; manual-research worklist 11,119 ->
  **11,107 eras**, 144.5M -> **142.6M** trade rows. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 28 (widen `JURISDICTION_SUFFIX` to
  tolerate a trailing slash after the tag). Continuing the autonomous "/goal ... then
  merge, then continue the cycle" directive after PR #31, Phase 27. Tracing Phase 27's
  `TRC COS INC` gap found a real, separate root cause: its single valid EDGAR candidate
  is registered as `"TRC COMPANIES INC /DE/"` — a *second* trailing slash after the state
  code, not just `"TRC COMPANIES INC /DE"`. `JURISDICTION_SUFFIX` anchors its match to
  the true end of the string, so this shape survived un-stripped, leaving a stray `"DE"`
  token that no OpenFIGI-side name would ever also carry — effectively unreachable, not
  just occasionally wrong. Scanned the current-listings index for the same shape: **253
  names** carry a trailing `/XX/` (both-sides-slash), e.g. `TERADATA CORP /DE/`,
  `AMERICAN TOWER CORP /MA/`, `CANADIAN IMPERIAL BANK OF COMMERCE /CAN/`.
  Widened `JURISDICTION_SUFFIX` from `/\s*[A-Z]+$` to `/\s*[A-Z]+\s*/?$` (optional
  trailing slash). Collision-risk check (same full-index replay as every prior shared-
  `normalize_name` change): **3 new** ambiguous-name groups this time (`CITIZENS`,
  `FIRST BANCORP`, `INDEPENDENT BANK`) — inspected each: genuinely different real
  companies sharing an identical base legal name once their state tag strips correctly
  (three distinct real "First Bancorp" bank holding companies in PR/NC/ME, for instance).
  None of these were reachable matches under the old pattern either (their un-stripped
  tag made the old normalized form carry a stray state-code token no real issuer name
  would replicate), so nothing that previously worked regresses — they're now explicitly
  ambiguous/dropped instead of silently unmatchable, the same safe posture
  `build_name_cik_index` already applies everywhere else. Documented transparently in the
  code comment rather than claiming a false "zero collisions."
  Cache-only quantification against the still-unresolved population (zero network calls,
  zero cache misses): 24 names newly resolve (`AETNA INC`, `CYPRESS SEMICONDUCTOR CORP`,
  `LINEAR TECHNOLOGY CORP`, `PLANTRONICS INC`, `STILLWATER MINING CO`, `TRC COS INC`,
  `WEINGARTEN REALTY INVESTORS`, among others). SIC codes spot-checked against cached
  data — all correct for real, well-known (mostly since-acquired/renamed) companies. 4
  new test cases; 561 tests pass (was 557); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`): Tier E matched 2,856/4,321 ->
  **2,878/4,321** (+22, more than the 24-name Tier E quantification predicted at the
  Tier-E-only level once Tier D's own shared-`normalize_name` benefit is folded in — some
  names resolve one tier earlier than expected, e.g. `CSPI`/`ICCC` landed via
  `sec_name_matched` rather than `edgar_company_search_matched`). All 24 quantified names
  confirmed resolved with the predicted CIK via `resolved_cik`/`cik_source`, zero still
  unresolved. Reconciled: resolved-CIK era rows 14,160 -> **14,207** (+47); distinct CIKs
  resolved 8,625 -> **8,645**; manual-research worklist 11,166 -> **11,119 eras**, 146.9M
  -> **144.5M** trade rows. Confirmed none of the 24 tickers (`AET`, `CY`, `LLTC`,
  `POLY`, `SWC`, `TRR`, `WRI`, etc.) appear in the manual-research worklist anymore.
  `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 27 (Tier E query-level abbreviation
  expansion: `COS`/`HLDGS`/`INTL`). Continuing the autonomous "/goal ... then merge, then
  continue the cycle" directive after PR #30, Phase 26. Investigated `MICHAELS COS
  INC/THE` (priority-rank-adjacent `MIK`, unresolved even after Phase 26): its EDGAR
  registrant is `"Michaels Companies, Inc."`, but `"MICHAELS COS"` returns **zero**
  candidates from EDGAR's `browse-edgar` search — confirmed live (`curl`) that
  `"michaels+comp"` finds it while `"michaels+cos"` doesn't. Root cause: EDGAR's company
  search is a literal string-prefix match against the real registered name, and `"COS"`
  isn't a character-prefix of `"COMPANIES"` (mismatch at the 3rd letter) the way `"CORP"`/
  `"INC"`/`"CO"` already are prefixes of their expansions — so the *search itself* finds
  nothing, at every truncation level, regardless of how the candidate would later
  validate. Same root cause for `"HLDGS"` (vs `"HOLDINGS"`) and `"INTL"` (vs
  `"INTERNATIONAL"`).
  Scanned the full unresolved population for these three abbreviations as standalone
  tokens: `INTL` (13), `COS` (6), `HLDGS` (3) — 22 names. Also found `MGMT`/`SVCS`/`LABS`
  (1 occurrence each) but didn't pursue them further this phase (lower volume, and
  `SIGMA LABS INC - CW22`'s real registrant traces to a *rename*, `NextTrip, Inc.`, a
  `formerNames`-lookup case unrelated to abbreviation expansion — separate investigation).
  Added `QUERY_ABBREVIATION_EXPANSIONS` to `edgar_company_search_match.py` and
  `_expand_query_abbreviations`, wired into `_search_query_variants` so every variant
  containing a known abbreviation is immediately followed by its spelled-out equivalent.
  **Caught a real design gap before shipping**: expanding the *search* query alone isn't
  enough — `"COS"` isn't a string-prefix truncation of `"COMPANIES"` either
  (`_is_safe_final_token_truncation` requires the shorter side to literally prefix the
  longer, and `"COS"` fails `"COMPANIES".startswith("COS")` at the 3rd letter), so
  `_names_match` would have *rejected* the very candidate the expanded search found. A
  regression test written against the real Michaels case caught this immediately. Fixed
  by applying the identical `_expand_query_abbreviations` substitution inside
  `_names_match` too, before the final-token-truncation fallback — query-only in intent,
  but validation needs the same substitution to accept what the expanded search finds.
  Live-verified (real EDGAR queries, not cache-only — these are new query strings with no
  prior cache entry, same "genuinely can't quantify for free" situation as Phase
  15/24): 17 of the 22 sampled names find exactly one unambiguous EDGAR candidate once
  expanded (`BIODELIVERY SCIENCES INTL`, `BONSO ELECTRONICS INTL`, `CSG SYSTEMS INTL`,
  `DECOMA INTL`, `NORTHERN TECHNOLOGIES INTL`, `NEO-CONCEPT INTL GROUP`,
  `INTERNATIONAL SPEEDWAY`, `HAVERTY FURNITURE COS`, `HUNT COS ACQUISITION`,
  `KINDERCARE LEARNING COS`, `MICHAELS COS`, `STATE NATIONAL COS`, `TRC COS`, `JUNIPER
  INDUSTRIAL HLDGS`, `NATIONAL GENERAL HLDGS`, `TRISTATE CAPITAL HLDGS`, `INTL TOWER HILL
  MINES`). 3 new/changed unit tests plus 1 end-to-end regression test (the one that
  caught the validation gap); 557 tests pass (was 553); ruff/bandit clean.
  Real run: Tier E matched 2,843/4,322 -> **2,856/4,321** (+13, not all 17 sampled —
  4 turned out to be genuinely different, narrower gaps once the real run's live data was
  in hand: `HUNT COS ACQUISITION CORP-A` is a SPAC where OpenFIGI's 28-char truncation cut
  a trailing roman-numeral sequel token (`"Corp. I"`) down to nothing, correctly blocked
  by the existing `ROMAN_NUMERAL_CHARS` guard rather than risk a wrong-sequel match;
  `TRC COS INC`'s real single valid candidate carries a `"TRC COMPANIES INC /DE/"`
  jurisdiction tag with a trailing slash *after* the code, a shape `JURISDICTION_SUFFIX`
  doesn't strip (it anchors to end-of-string, and this name doesn't end there) — a real,
  separate, narrow gap, next investigation; `NEO-CONCEPT INTL GROUP HLD-A` combines the
  28-char truncation with a *compound* trailing-suffix mismatch (`"GROUP HOLDINGS LTD"`
  vs `"GROUP HLD"`) too deep/narrow to chase for one name; `DECOMA INTL INC` needs
  further tracing, not yet diagnosed). 13 confirmed-correct real matches spot-checked via
  `resolved_cik`/`cik_source` in `eras_sector_enriched.parquet`.
  Reconciled: resolved-CIK era rows 14,130 -> **14,160** (+30); distinct CIKs resolved
  8,612 -> **8,625**; manual-research worklist 11,196 -> **11,166 eras**, 149.2M ->
  **146.9M** trade rows. Confirmed `MIK`/`HVT.A`/`JIH`/etc. no longer appear in the
  manual-research worklist. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 26 (`normalize_name` "AND"/"&" joiner-word
  asymmetry). Continuing the autonomous "/goal ... then merge, then continue the cycle"
  directive after PR #29, Phase 25. Investigated the current worklist's top-priority
  unresolved names directly against cached data: `HOLX` (`HOLOGIC INC`) traced to a real,
  separate EDGAR quirk (the company's `browse-edgar` company-search index entry appears to
  have been dropped after its 2026 going-private acquisition, even though its submissions
  JSON and filing history are intact — a genuinely different, not-yet-solvable gap, left
  alone). `WOOF` (`PETCO HEALTH AND WELLNESS CO`) traced to something narrower and fixable:
  EDGAR's real registrant is `"Petco Health & Wellness Company, Inc."` — a single,
  unambiguous, correctly-SIC'd (5990) candidate the `"PETCO HEALTH"` query variant finds
  every time, but `_names_match` rejected it because `normalize_name` already drops a
  literal `"&"` to nothing (via `NON_ALNUM`) while leaving the spelled-out word `"AND"` as
  a real token — the two names normalize to a different token count and never match.
  Root cause lives in shared `normalize_name` (Tier D's bulk index *and* Tier E's
  candidate validation both use it), so scanned the entire unresolved population (both
  tiers combined) for the same shape: 16 names contain `"AND"`, 33 contain `"&"`. Added
  `JOINER_WORDS = frozenset({"AND"})`, filtered out of the token stream anywhere (not
  just trailing, since the word sits mid-name in `"PETCO HEALTH AND WELLNESS CO"`) right
  after punctuation-stripping, before the trailing legal-suffix pop loop. Collision-risk
  check (same full-index replay as every prior shared-`normalize_name` change): **zero
  new ambiguous-name collisions** (13 either way). Cache-only quantification against the
  16 `"AND"`-containing Tier E names (real era spans, not a placeholder): 4 newly resolve
  to a single validated candidate (`ECOLOGY AND ENVIRON`, `PETCO HEALTH AND WELLNESS CO`,
  `VILLAGE BANK AND TRUST FINAN`, `YANGTZE RIVER PORT AND LOGIS`); the 33 `"&"`-containing
  names produced zero new matches (all blocked by unrelated ambiguity, mostly ETFs). All 4
  spot-checked against SEC's live submissions payload — correct registrant, correct SIC.
  4 new parametrized test cases; 553 tests pass (was 549); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`): the fix is shared infrastructure, so the
  yield exceeded the narrow Tier E-only quantification — Tier D's own exact/prefix-match
  path against the current-listings index picked up additional `"AND"`-shaped names too
  (`ALLSPRING UTILITIES AND HIGH...`, `NUVEEN PREFERRED AND INCOME...`, among others).
  Overall resolved-CIK era rows: 14,107 -> **14,130** (+23); distinct CIKs resolved 8,607
  -> **8,612**; manual-research worklist 11,213 -> **11,196 eras**, 150.7M -> **149.2M**
  trade rows. Confirmed `WOOF` no longer appears in the manual-research worklist.
  `HOLX`/`HZNP`/`SEAS`/`AGN` (SIC-blank-lead or genuinely EDGAR-search-invisible cases)
  remain open for a future phase — not this fix's shape. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 25 (widen `JURISDICTION_SUFFIX` beyond
  2-letter codes). Continuing the autonomous "/goal ... then merge, then continue the
  cycle" directive after PR #28, Phase 24. `BITFARMS LTD/CANADA` (priority rank 34) was
  still unresolved after Phase 24; tracing it found `JURISDICTION_SUFFIX` only matches a
  trailing `/XX` of *exactly* 2 letters (`/DE`, `/TX`) — `/CANADA` (7 letters) never
  matched. Scanned the full unresolved population for the same shape: 22 names carry a
  trailing `/WORD`, and every single one is either SEC's `"/THE"` sorting artifact
  (`"EASTERN CO/THE"` = "The Eastern Company", filed under "E" not "T"), a `"/NEW"`
  successor tag, or a full state/country name (`/CANADA`, `/AUSTRALIA`, `/MISS`, `/OKLA`,
  `/OHIO`) — never part of a registrant's actual distinguishing name, the same category
  the existing 2-letter pattern already handles.
  Widened `JURISDICTION_SUFFIX` from `/\s*[A-Z]{2}$` to `/\s*[A-Z]+$` — a minimal,
  one-line generalization, same "tolerate a known-safe variant" precedent as Phase 12's
  `-CL A`/`JURISDICTION_SUFFIX` spacing fixes and Phase 24's ADR-pattern widening. Since
  this touches `normalize_name` itself (shared by Tier D's bulk index and Tier E's
  per-candidate validation, not just a local Tier E helper), checked for new
  false-collision risk the way Phase 12's `GROUP`-suffix investigation did: replayed the
  *entire* SEC current-listings index under both the narrow and widened pattern — **zero
  new ambiguous-name collisions** (13 either way). Quantified Tier E yield cache-only
  (zero network calls): 28 names newly resolve. 4 new test cases; 549 tests pass (was
  545); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~7 minutes wall-clock total, mostly cache
  hits): matched 2,823/4,339 -> **2,848/4,334** (+25). Spot-checked 11 of the newly
  matched names by hand — all correct, sensible SIC codes for known real businesses
  (`BITFARMS LTD/CANADA` -> SIC 6199 Finance Services, a crypto-mining company;
  `KEYW HOLDING CORP/THE` -> SIC 7373 Computer Integrated Systems Design, a real defense/
  cyber-intelligence firm; `MOBILICOM LTD/AUSTRALIA` -> SIC 3721 Aircraft, drone
  communications; `VALENS CO INC/THE` -> SIC 2833 Medicinal Chemicals, cannabis
  extraction; `VERY GOOD FOOD CO INC/THE` -> SIC 2000 Food and Kindred Products).
  Confirmed `BITF` no longer appears in the manual-research worklist at all. Reconciled:
  `distinct_ciks_resolved` 8,589 -> **8,607**; manual-research worklist 11,278 ->
  **11,213 eras**, 152.5M -> **150.7M trade rows**. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 24 (ADR descriptor-pattern gaps). User:
  "/goal just merged, do the next suggestion, then merge, then continue the cycle" (an
  ongoing autonomous directive after PR #27, Phase 23). Re-ran the Phase 20/21-style
  small-tie audit against the post-Phase-22 state first (no new resolvable ties — the
  `LIFE STORAGE`-shaped bucket just grew by two members, `HEALTHCARE TRUST OF AME-CL A`
  and `FARMERS & MERCHANTS BANCO/OH`, both confirmed via `formerNames` to be genuine
  REIT-parent/operating-partnership or bank-charter-type same-shape ties Phase 21 already
  ruled unsafe to auto-resolve, not a new lead). Checked the current top-trade-volume
  `no_validated_match` names instead and found a real, generalizable descriptor-pattern
  gap: `SONY CORP-SPONSORED ADR`, `SIBANYE GOLD LTD-SPONS ADR`, and
  `BRASKEM SA-CLASS A- ADR` don't match any existing `DESCRIPTOR_PATTERNS` entry — the
  existing `-SPON ADR$`/`-ADR$` patterns require an exact abbreviation ("SPON", not
  "SPONS" or the fully spelled-out "SPONSORED") and no space before "ADR". Same
  abbreviation/spacing-variant category as Phase 8/9/12's fixes.
  Added three pattern entries to `sec_name_cik_lookup.DESCRIPTOR_PATTERNS` (shared by
  Tier D and Tier E): `-SPONS\s?ADR$` (the differently-abbreviated sibling), a
  spelled-out `SPONSORED\s+ADR$` variant, and a widened `[-\s]+ADR$` tolerating a space
  before "ADR" (superseding the old tight `-ADR$`) — ordered before the `CLASS`
  patterns so a compound `"-CLASS A- ADR"` suffix strips its ADR half first, letting the
  `CLASS` pattern then match what's left (confirmed via `BRASKEM SA-CLASS A- ADR` ->
  `"BRASKEM SA"`). Quantified cache-only first (zero network calls): 11 names resolve
  immediately; a further 13 names were blocked purely by cache misses at the specific
  query-truncation level needed (including the two motivating examples, `SONY`/`SIBANYE`
  — real ambiguity about their true yield until a live run, same "genuinely couldn't be
  quantified for free" situation Phase 15's cap-raise hit). 3 new parametrized test
  cases; 545 tests pass (was 542); ruff/bandit clean. Kept the `sec_name_cik_lookup.py`
  docstring addition brief (a few lines, not a full narrative section) — deliberately
  matching the discipline Phase 23 just established in the sibling module, not
  reintroducing the same bloat there.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~2.5 minutes wall-clock total, mostly
  cache hits): matched 2,804/4,339 -> **2,823/4,339** (+19, more than the 11-name
  cache-only floor — confirming the uncached queries had real additional yield, as
  expected). `SONY CORP-SPONSORED ADR` -> Sony Group Corp, CIK 313838, SIC 3651
  (Household Audio & Video Equipment); `SIBANYE GOLD LTD-SPONS ADR` -> Sibanye Gold Ltd,
  CIK 1561694, SIC 1040 (Gold and Silver Ores) — both correct. `BRASKEM SA-CLASS A- ADR`
  correctly stayed unresolved (verified live: none of its raw EDGAR candidates carry a
  real SIC, a genuine data gap, not a pattern-matching failure). Spot-checked all 76
  ADR-shaped names in the full matched population (not just this phase's 19 new ones) —
  every SIC sensible for the real company (mostly Chinese/foreign ADR issuers: `51JOB
  INC-ADR` -> SIC 7361, `VEDANTA LTD-ADR` -> SIC 1000 Metal Mining, `TATA MOTORS
  LTD-SPON ADR` -> SIC 3711, among dozens more) — no false positives found. Reconciled:
  `distinct_ciks_resolved` 8,572 -> **8,589**; manual-research worklist 11,300 ->
  **11,278 eras**, 154.6M -> **152.5M trade rows**. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 23 (housekeeping — extract
  `edgar_company_search_match.py`'s design history out of the module docstring). User:
  "what else is next, i just merged" (after PR #26, Phase 22). A fresh worklist pass
  showed no new obvious top-priority lead (the remaining top rows are the well-known
  "no automatic name at all" residual confirmed unfixable since Phase 6, or names like
  `GLOBAL BLOOD THERAPEUTICS IN` that are the same "extra trailing token" truncation
  shape Phase 22 deliberately left unresolved) — picked up the file-size concern instead,
  flagged twice now (Phase 20, Phase 22) without action, per CLAUDE.md's own standing
  instruction to highlight and address a file trending large.
  `edgar_company_search_match.py` had grown to 767 lines, almost entirely (about 265
  lines) its own module docstring narrating every phase (5 through 22) in full
  quantification detail — content already duplicated, more compactly, in
  `docs/ARCHITECTURE.md`, with the complete session-by-session record already living in
  `docs/TASK_LIST.md`. Extracted the full docstring verbatim into a new
  `docs/EDGAR_COMPANY_SEARCH_MATCH_DESIGN.md` (zero information loss — every quantified
  number, named example, and real-run result preserved exactly as written) and replaced
  the module docstring with a concise technical summary: what the search/validation/
  tie-break/rejection/lead mechanisms each do and why they're safe, in ~55 lines, with a
  pointer to the new doc for full history. Per-function docstrings were left alone —
  already reasonably concise, genuinely explain non-obvious "why" per CLAUDE.md's own
  documentation guidance, not bloat.
  Docstring-only change, zero logic touched: 542 tests still pass, ruff still clean, no
  real run needed (nothing about matching behavior changed). File now 559 lines (down
  from 767, a 27% reduction) — still over the 300-line CSD review threshold, but the
  remaining bulk is real code plus genuinely necessary per-function documentation, not
  narrative bulk; full modularization (splitting into multiple files) would be a larger,
  separately-justified refactor touching imports across the pipeline and multiple test
  files, not undertaken here. `[CA][CDiP]`

- 2026-08-16: SIC/sector classification, Phase 22 (Tier E OpenFIGI-truncation-tolerant
  name matching — the largest single-phase yield of this session). User: "what else is
  next, i just merged" (after PR #25, Phase 21). Continued the fresh-worklist-pass method.
  Found `INTERCEPT PHARMACEUTICALS IN` (rank ~50s): EDGAR's own search finds exactly one
  real candidate (CIK 1270073, SIC 2834, current name `"Intercept Pharmaceuticals,
  Inc."`), but `_names_match` requires exact normalized equality, and OpenFIGI's
  28-character field ceiling had cut `"...INC"` down to `"...IN"` — the query's leftover
  `"IN"` token doesn't match anything, so a real single-candidate search result was
  reported `no_validated_match`. The same gap Phase 9 already fixed for Tier D
  (`sec_name_cik_lookup._is_prefix_relation`), never carried over to Tier E.
  Built the obvious fix first — reuse `_is_prefix_relation` directly — and quantified
  cache-only: **562 names** gain a validated match. Before shipping, random-sampled the
  result set by hand (standing practice) and found a real, confirmed false positive:
  `TPG PACE BENEFICIAL FIN-CL A` resolved to `"TPG Pace Holdings Corp."` — a
  *different*, unrelated sibling SPAC from the same sponsor family. Root cause:
  `"TPG Pace Holdings Corp."` normalizes down to just `"TPG PACE"` (both `"Holdings"`
  and `"Corp."` are legal suffixes), short enough to spuriously prefix *any* longer
  `"TPG Pace ..."` name via `_is_prefix_relation`'s "extra trailing tokens, exact match
  at that position" branch — the same branch that legitimately lets `"HERTZ GLOBAL"`
  match `"HLDGS"` in Tier D, safe there only because Tier D additionally requires
  uniqueness across the *entire* SEC index before accepting. Tier E has no equivalent
  global check (it validates one already-EDGAR-searched candidate at a time), so that
  branch is unsafe here. A second sampling pass, after excluding that branch, found a
  second confirmed false positive of the identical shape: `"Prime Number Holding Ltd"`
  (-> `"PRIME NUMBER"`) spuriously prefixing the unrelated `"Prime Number
  Acquisition..."`. Both are real instances of the 2020-2022 SPAC boom's common
  pattern — one sponsor launching many similarly-named vehicles from a short shared
  prefix.
  Built `_is_safe_final_token_truncation`: a narrower, Tier-E-specific subset of
  `_is_prefix_relation` keeping only the "same token count, exact match on every token
  but the last" case — a genuine mid-word cutoff of the final word only
  (`"...FIN"` for `"...FINANCE"`), never an entirely extra trailing word. This
  deliberately does **not** recover the original `INTERCEPT PHARMACEUTICALS IN`
  motivating case (`"IN"` is a whole extra token, structurally identical to the
  confirmed false positives, not a same-position partial truncation) — no way to tell
  "IN is truncation noise" apart from "BENEFICIAL FIN is a real distinguishing name"
  from token shape alone, so it correctly stays unresolved rather than risk
  reintroducing the unsafe branch to recover one case. Re-quantified under the safe
  rule: **345 names** (871 under the rejected broader rule — confirming the unsafe
  branch alone accounted for more than half the naive yield). 80 fresh random samples
  of the safe-only result set found zero remaining false positives, a sharp contrast to
  2 found in ~100 samples of the broader rule.
  5 new tests (the safe mid-word-truncation case, both confirmed-false-positive
  regression guards, the length-floor guard, and an explicit test documenting that the
  original motivating case deliberately stays unresolved); 542 tests pass (was 537);
  ruff/bandit clean. Flagged again, not acted on: `edgar_company_search_match.py` is now
  767 lines (was 669 after Phase 20), continuing to grow past the 300-line CSD review
  threshold — still almost entirely accumulated phase-history docstring.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~7 minutes wall-clock total, essentially
  all cache hits): matched 2,459/4,339 -> **2,804/4,339** (+345, exactly matching
  quantification); `single_validated_candidate` 2,388 -> 2,725; `filing_activity_tiebreak`
  53 -> 59 and `filing_window_containment_tiebreak` 18 -> 20 (+8 combined — the improved
  name-matching also surfaces new candidates into existing tie-breaks). A fresh random
  sample of 25 from the full matched population spot-checked by eye — all correct real
  companies with sensible SIC codes (`WEBMD HEALTH CORP`, `ANIXTER INTERNATIONAL INC`,
  `ALMOST FAMILY INC`, `JUNIPER PHARMACEUTICALS INC`, `HOLLYSYS AUTOMATION
  TECHNOLOGIES`, `MEDICINES COMPANY`, `CHINA UNICOM HONG KONG-ADR`, dozens of SPAC
  names). Reconciled: `distinct_ciks_resolved` 8,463 -> **8,572**; manual-research
  worklist 11,748 -> **11,300 eras**, 161.1M -> **154.6M trade rows**. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 21 attempt (SIC-specificity tie-break for
  the `LIFE STORAGE`-shaped population) — investigated, **not built**: negative result,
  same shape as Phase 13/17. Picked up the explicit "next candidate, not started" Phase 20
  itself flagged: the 10-name population where multiple filing-activity-plausible
  candidates *all* fully contain the era (window containment can't distinguish them
  either), speculated in Phase 20's own docstring to need "SIC specificity" (e.g. the real
  REIT parent's `6798` vs. an operating-partnership sibling's generic `6500`, as seen with
  `LIFE STORAGE INC`).
  Traced all 10 names individually before building anything. `CARE CAPITAL PROPERTIES INC`
  immediately broke the premise: both tied candidates (the REIT `Inc.` and its operating
  `LP`) share the identical SIC `6798` — no specificity gap to exploit at all. Then found a
  direct, real counter-example proving the hypothesis actively wrong, not just
  inapplicable: `DUPONT FABROS TECHNOLOGY, INC.` — the actual publicly-traded NYSE REIT
  (ticker `DFT`, acquired by Digital Realty Trust in 2017) — carries the *generic* SIC
  `6500` (Real Estate), while its private, never-independently-listed operating partnership
  `DuPont Fabros Technology LP` carries the *more specific* REIT code `6798`. A rule
  preferring the higher-specificity SIC would have picked the wrong entity here — the exact
  opposite of the `LIFE STORAGE` case that motivated the idea, where the REIT parent was
  the specific one. No consistent SIC-classification pattern distinguishes a REIT parent
  from its operating-partnership sibling across real EDGAR data; the two cases checked
  disagree with each other, not just fail to generalize.
  The remaining 8 names are individually harder still, each its own shape: `CRESTWOOD
  EQUITY PARTNERS LP` (two different real LP entities, no Inc./LP split to lean on at all);
  `GREAT LAKES DREDGE & DOCK CO` (two candidates both matching via *current* name, not
  former — "prefer current over former name" wouldn't help either); `TIME WARNER INC`
  (genuinely complex post-AT&T/WarnerMedia/Discovery corporate history spanning multiple
  real successor entities); `MOXIAN INC`, `UNITED COMMUNITY BANCORP`, `US ECOLOGY INC`,
  `MAJESCO` each their own tangle. No single safe, generalizable signal covers this
  population — every heuristic tried either doesn't apply to most of the 10 or actively
  disagrees with another member of the same set. Correctly stays `ambiguous_candidates`,
  matching this module's standing "better genuinely unresolved than confidently wrong"
  posture; building a rule that happened to work for `LIFE STORAGE` alone, without
  checking it against the rest of its own quantified population, would have been exactly
  the kind of untested-signal risk this project's discipline exists to catch (see Phase
  19's own near-miss on this same point). No code changed — corrects Phase 20's own
  docstring speculation about a viable next step; `edgar_company_search_match.py`'s
  Phase 20 entry stands as written (the speculation, not a promise), this entry is the
  record that it was checked and doesn't hold. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-16: SIC/sector classification, Phase 20 (filing-window-containment tie-break).
  User: "what else is next, i just merged" (after PR #23, Phase 19). Continued the same
  "fresh pass over the worklist's top rows" method.
  Found two small (2-candidate), non-generic ties still sitting in `ambiguous_candidates`:
  `LAREDO PETROLEUM INC` (priority rank 22) and `LIFE STORAGE INC` (rank 44). Traced both by
  hand. `LAREDO PETROLEUM`: EDGAR surfaces CIK 1519352 (current name still literally `"Laredo
  Petroleum, Inc."`, but last filing 2019-01-31) and CIK 1528129 (`formerNames` carries
  `"Laredo Petroleum, Inc."` and `"Laredo Petroleum Holdings, Inc."`, now `"Vital Energy,
  Inc."`, filing continuously 2016-2025) — a genuine mid-era holdco-reorg succession, both
  read `ACTIVITY_PLAUSIBLE` (each has some filing landing in the era) so the existing
  "exactly one plausible, others disjoint" tie-break can't separate them. `LIFE STORAGE`:
  EDGAR surfaces CIK 1060224 (`LIFE STORAGE LP`, the operating partnership, SIC 6500) and CIK
  944314 (`LIFE STORAGE, INC.`, the actual REIT parent, SIC 6798) — both file continuously
  through and past the whole era (a normal REIT/UPREIT co-filing pattern), also both
  plausible, but for a structurally different reason (two legitimately co-existing real
  entities, not a succession).
  Quantified before building: replayed all 34 currently-`ambiguous_candidates` names with a
  small (<=20) raw candidate count against the existing cache (zero network calls). 18 have
  exactly one candidate whose own filing window (earliest to latest) fully spans the era
  while the tied candidate's doesn't — the `LAREDO PETROLEUM` shape, a real, generalizable
  signal. 10 have all plausible candidates' windows equally containing (or failing to
  contain) the era — the `LIFE STORAGE` shape, no containment difference, would need a
  different signal (e.g. SIC specificity, `6798`-REIT vs. a sibling's generic `6500`) not
  built here. 4 already correctly blocked by an `ACTIVITY_UNKNOWN` candidate.
  Built `_fully_contains_era` and extended `_disambiguate_by_filing_activity`: among
  candidates that are all `ACTIVITY_PLAUSIBLE` (a strictly higher bar than the original
  rule's single-plausible case), accept the one whose own filing window fully contains
  `era_span` when exactly one does — never loosens what the single-candidate path or the
  original tie-break already trust (both accept on a weaker "any filing lands inside" bar),
  only resolves a narrower case those couldn't reach. Labeled with a new, distinct
  `match_basis` (`filing_window_containment_tiebreak`) rather than folded into the existing
  `filing_activity_tiebreak`, since containment evidence doesn't *prove* the other candidate
  was never active, only that its own history doesn't span the whole era — real but
  meaningfully different confidence. `LIFE STORAGE`'s shape deliberately still resolves to
  nothing (both candidates fully contain the era too) — correctly left ambiguous, not a
  regression, not this phase's target. 2 new tests (the resolving `LAREDO PETROLEUM` shape,
  the still-ambiguous `LIFE STORAGE` shape as a critical regression guard against
  over-picking); 537 tests pass (was 535); ruff/bandit clean. Flagged, not acted on:
  `edgar_company_search_match.py` is now 669 lines, over the 300-line CSD review threshold
  (though the hard 1600-line cap is far off) — the bulk is this file's own deliberately-kept
  phase-by-phase narrative docstring (Phase 5 through 20), not code complexity; a future
  phase could extract that history into `docs/` if it keeps growing, not done here.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~11 minutes wall-clock total, essentially all
  cache hits): matched 2,441/4,339 -> **2,459/4,339** (+18, exactly matching quantification);
  `ambiguous_candidates` 1,095 -> **1,077**. All 18 spot-checked by eye against known real
  companies via their resolved SIC — correct (`DCP MIDSTREAM LP` -> SIC 4922 Natural Gas
  Transmission; `TRAVELCENTERS OF AMERICA INC` -> SIC 5500 Retail-Auto/Gasoline; `COLONY
  CAPITAL INC` -> SIC 6282 Investment Advice, its real post-DigitalBridge-rename
  classification; four different bank names each resolving to the correct banking SIC —
  `CINCINNATI BANCORP`, `HAMILTON BANCORP INC/MD`, `MSB FINANCIAL CORP/MD`, `ORITANI
  FINANCIAL CORP`, `TCF FINANCIAL CORP`, `XENITH BANKSHARES INC`; three pharma names -> SIC
  2834/2836; `WILLIAM LYON HOMES-CL A` -> SIC 1531 Operative Builders; `VIACOM INC-CLASS B`
  -> SIC 4841 Cable & Other Pay TV). Reconciled: `distinct_ciks_resolved` 8,448 -> **8,463**;
  manual-research worklist 11,783 -> **11,748 eras**, 166.4M -> **161.1M trade rows**. Next
  candidate, not started: the 10-name `LIFE STORAGE`-shaped population (SIC-specificity
  disambiguation, a genuinely different signal, not attempted this phase).
  `[CA][IV][REH][CDiP][KBT]`

- 2026-08-15: SIC/sector classification, Phase 19 (`blank_sic_lead` research-lead flag —
  built as auto-acceptance, redesigned to informational after due diligence). User: "what
  else is next, i just merged" (after PR #22, Phase 18). Continued the same "fresh pass
  over the worklist's top rows" method Phase 18 used.
  Found `FIRST REPUBLIC BANK/CA` (priority rank 3, 1.86M trade rows): EDGAR's `"FIRST
  REPUBLIC"` search surfaces CIK 1132979, current name the *exact* string `"FIRST
  REPUBLIC BANK"`, but `_validate_candidates` rejects it outright for having a blank SIC
  — the name falls through to a hopelessly generic 1-word `"FIRST"` query (100+
  candidates, ambiguous). That CIK's own filing history has 42 filings spanning
  2004-2024, squarely covering FRC's 2016-2023 era — looked like overwhelming evidence to
  *auto-accept* the candidate, the same way `_provably_disjoint` (Phase 16) auto-*rejects*
  one. Built exactly that: `_blank_sic_admissible` admitting a blank-SIC candidate when
  its filing history is `ACTIVITY_PLAUSIBLE` for the era, a new `BASIS_BLANK_SIC_FILING_ACTIVITY`
  match_basis, quantified cache-only against the 1,844 still-unresolved names: 34 hits.
  **Before shipping**, spot-checked the resulting matches by hand (this project's
  standing practice) and found a real, serious flaw: fetching the *full* filing-type
  breakdown (not just dates) for all 34 candidates showed roughly half had
  `entityType="other"` and **zero substantive filings ever** — their entire history was
  ownership-disclosure forms (SC 13G, Form 3/4/5, 13F-NT) that any unrelated third party
  can file *about* a CIK regardless of whether it was ever the real operating entity
  (`BLACK KNIGHT INC`, `FARMER BROS CO`, `SHELL MIDSTREAM PARTNERS LP`, `STEEL PARTNERS
  HOLDINGS LP`, `WELLESLEY BANK` among them — all real companies, but these specific
  candidate CIKs are very likely the wrong entity). Worse: tightening the rule to require
  a genuine substantive filing (10-K/10-Q/8-K/etc.) landing in the era — the obvious fix —
  would have excluded `FIRST REPUBLIC BANK` itself too, since its entire 42-filing
  history is also ownership-disclosure-only (plausibly explained by Section 12(i): some
  banks file their real 10-Ks with their banking regulator instead of SEC, so SEC's own
  EDGAR never sees them). No reliable way to distinguish "genuinely the right company,
  files elsewhere" from "coincidental secondary filer" exists anywhere in this repo's
  data — auto-acceptance was abandoned.
  Redesigned as **informational-only**, mirroring Phase 18's already-proven-safe pattern:
  `_find_blank_sic_lead` surfaces the same candidate as `blank_sic_lead_cik`/
  `blank_sic_lead_name`/`blank_sic_lead_high_confidence` result fields, never changing
  `match_status`/`matched_cik`. `blank_sic_lead_high_confidence` (from the new
  `_is_high_confidence_lead`) requires both `entityType="operating"` *and* a substantive
  filing (`sec_sic_client.SUBSTANTIVE_FORMS` — a new constant distinguishing real
  operating/registration disclosure from ownership-disclosure forms) landing in the era —
  so a researcher sees every lead but knows which ones are worth checking first, rather
  than silently hiding the uncertain half or silently trusting them as fact.
  Threaded through the same three-layer pipeline as Phase 18 (`build_edgar_company_search_matches.py`'s
  schema/summary; a new `sector_enrichment_inputs.apply_blank_sic_lead` side-channel;
  the manual-research worklist as new columns, a summary count split by confidence, and a
  `[lead: CIK name ✓/?]` marker in the top-rows table). 12 new tests (auto-accept path
  fully replaced with informational-path tests: lead surfaced without matching, disjoint/
  unknown activity never leads, no era_span never leads, the Confluent shell regression
  guard, high-vs-low-confidence flagging, `SUBSTANTIVE_FORMS`/`entity_type` extraction in
  `sec_sic_client`); 535 tests pass (was 531 going into this phase); ruff/bandit clean.
  Real run (three passes total): first pass confirmed match outcomes byte-identical to
  pre-Phase-19 (`matched_count` 2,441 unchanged) but only found 9 leads — far short of the
  34 quantified. Diagnosed live: a real bug in the loop's cap-carryforward — a lead found
  at a narrower query level (`"FIRST REPUBLIC"`, 12 candidates) was silently discarded
  when a later, broader query (`"FIRST"`, 100+ candidates) hit the `MAX_CANDIDATES_TO_VALIDATE`
  cap and returned immediately without carrying `blank_sic_lead` forward — losing the
  real `FIRST REPUBLIC BANK` lead itself, the phase's own motivating case. Fixed (one
  missing `blank_sic_lead=blank_sic_lead` kwarg), added a regression test reproducing the
  exact scenario, reran: **34 leads found (12 high-confidence)**, `FRC` correctly carries
  `blank_sic_lead_cik=1132979`. Reconciled: `distinct_ciks_resolved` unchanged at 8,448;
  manual-research worklist unchanged at 11,783 eras / 166.4M trade rows (fully expected —
  informational-only, no CIK resolution changed); worklist-level lead count 53 across
  eras (34 unique names, some spanning 2+ eras), 17 high-confidence. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-15: SIC/sector classification, Phase 18 (`identity_disproven` worklist flag). User:
  "what else is next, i just merged" (after Phase 17's negative-result docs PR). Phase 17's own
  conclusion was that no further quantified backlog item remained — the next lead would need a
  fresh pass over the worklist's current top rows, the same method every prior phase used. Did
  exactly that: checked the freshly-regenerated worklist's top rows and found `UTX` (priority
  rank 29, 919,517 trade rows, era 2016-12-12..2020-04-03) carrying `identity_issuer =
  "ULTRATREX INC-A"` — a real but obviously-unrelated shell. `UTX` is the historic ticker for
  United Technologies Corp, a NYSE mega-cap that merged into Raytheon Technologies on 2020-04-03
  — the exact `last_day` this era ends on.
  Traced the root cause to the identity-assertion layer itself, one step upstream of anything
  this project's Tier A-E work touches: `utils/openfigi_identity_core.py` queries OpenFIGI's
  `/v3/mapping` by bare ticker string with no date awareness (`build_openfigi_job`), and
  `build_era_rows` takes the *first* returned FIGI unconditionally. Confirmed directly against
  the raw cached response (`data/openfigi/identity_cache.jsonl`): OpenFIGI's own index returns
  exactly *one* FIGI for `"UTX"` today — `BBG01X4WM088`, `"ULTRATREX INC-A"` — not United
  Technologies, because OpenFIGI's ticker index reflects current/latest ticker ownership and
  `UTX` has since been reused. The same current-listing-bias root cause this project has hit at
  every other layer (Tier C, `ticker_continuity`, the reverted Phase 13 ticker tie-break), now
  found one layer further upstream, at the identity assertion itself rather than at CIK
  resolution. Checked whether Phase 6's IEX-snapshot fallback (`apply_iex_fallback_issuer`)
  could recover the real name instead: no — IEX's own local snapshot data has zero coverage for
  `UTX` (`iex_entity_confidence: iex_snapshot_unmatched`), and the fallback only backfills a
  *null* `identity_issuer` anyway, never overrides a wrong-but-present one. No available data
  source in this repo can recover the correct name for this specific case — this is genuinely a
  "no automatic answer, needs a human" case, exactly what the worklist exists for.
  What *is* fixable: Phase 16's own filing-activity evidence already proves `"ULTRATREX INC-A"`
  can't be the operating entity for `UTX`'s era (Ultratrex's real SEC filings are 2025-2026,
  entirely outside the 2016-2020 window) — that proof existed internally as a silent rejection
  reason but was never surfaced to the worklist, where a human researcher would see the name and
  waste time googling the wrong company. Quantified the population before building: 74 names
  still carry this exact proof after Phase 16 (82 originally flagged, 8 recovered via the
  tie-break), touching 100 worklist eras and 3.66M trade rows — several in the top 200 priority
  rows (`UTX` #29, `FIT`/Fitness Fanatics Ltd #52, `AET`/Aetna Inc #96, `JAG`/Job Aire Group Inc
  #107).
  Built `identity_disproven`: `edgar_company_search_match.match_issuer_name` now tracks whether
  `_provably_disjoint` (Phase 16) rejected any single-candidate match at any truncation level,
  surfaced as a new boolean field in the result dict regardless of final status — purely
  additive metadata, no matching-logic change. Threaded through
  `build_edgar_company_search_matches.py`'s `RESULT_SCHEMA` and summary,
  `sector_enrichment_inputs.py`'s new `apply_identity_disproven` (backfills by `identity_issuer`
  onto every era, `False` when a name was never searched — never assumed fine), wired into
  `build_era_sector_enriched.py`'s orchestrator as a side-channel that never touches
  `resolved_cik`/`cik_source` (informational only, can't change what gets a CIK), and surfaced in
  the manual-research worklist (`build_sector_manual_research_worklist.py`) as a new column, a
  summary count, and a struck-through `~~name~~ (disproven)` marker in the top-rows markdown
  table. 8 new tests across the touched modules (the field's presence/defaults, tie-break
  interaction, graceful degradation reading an older matches file built before this phase, and a
  full orchestrator end-to-end proof using the real `UTX` shape); 522 tests pass (was 514);
  ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~90s wall-clock total, entirely cache hits since
  nothing about matching itself changed): confirmed byte-identical match outcomes to before this
  phase (`distinct_ciks_resolved` 8,448, worklist 11,783 eras / 166.4M trade rows, both
  unchanged) except the new field — `identity_disproven_count: 82` in the EDGAR-search summary,
  **100 worklist eras** flagged. Verified `UTX`'s worklist row now carries
  `identity_disproven: True` and renders as `~~ULTRATREX INC-A~~ (disproven)` in the report.
  Next candidates, not started: whether a similar "current-listing-bias, no available fallback"
  pattern affects other still-unresolved names beyond this specific 74-name filing-activity-proof
  population (not investigated — this phase only surfaced evidence already computed, it didn't go
  looking for new instances); `GROUP`-suffix over-normalization remains closed (Phase 17,
  negative result). `[CA][IV][REH][CDiP][KBT]`

- 2026-08-15: SIC/sector classification, Phase 17 attempt (`GROUP`-suffix over-normalization) —
  investigated, quantified, and **not shipped**: negative result, same shape as Phase 13's
  ticker-based tie-break attempt. Picked up as the last open thread from this session's earlier
  "what else is next" choice (the alternative to Phase 16's audit).
  Root hypothesis (Phase 12): `sec_name_cik_lookup.normalize_name`'s legal-suffix-strip loop
  treats `"GROUP"` as droppable, so unrelated companies whose names differ only by that word
  (`"Continental Resources, Inc."` vs `"Continental Resources Group, Inc."`) collapse to the same
  normalized string and cause false collisions.
  Quantified both tiers that share `normalize_name`, entirely from local data/cache (zero network
  calls):
  - **Tier D** (SEC current-listing name index, `sec_name_cik_lookup.build_name_cik_index` +
    `match_by_name`): rebuilt the index and replayed every era with `GROUP` removed from
    `LEGAL_SUFFIXES`. Result: **54 currently-correct matches would be LOST**, only **9 gained** —
    a clear net negative, not a wash. The losses aren't bugs being fixed; they're genuine
    same-company matches that depend on `GROUP`-stripping to bridge a real naming-convention gap
    — SEC's own `sec_name` field is sometimes shorter than the market name (`"BRP Inc."` for the
    real "BRP Group, Inc.", CIK 1748797; `"FG Holdings Ltd"` for "FG Group Holdings Inc") — or to
    correctly prefix-match a family of SEC-registered financial products issued under a parent
    holding company's own CIK (13 of the 54 are Goldman Sachs Group-issued structured
    notes/ETFs correctly resolving to CIK 886982; without `GROUP` stripped, `"GOLDMAN SACHS
    GROUP"` (3 tokens) no longer satisfies the prefix-match's exact-trailing-token rule against
    `"GOLDMAN SACHS ACCESS ..."`, so the match is lost). Separately checked how often `GROUP`
    itself is even the cause of a raw SEC-universe name collision (the theorized mechanism): only
    **4 of 13** total ambiguous-normalized-name collisions in the whole SEC current-listing table
    involve `GROUP` at all (`QVC`, `UBS`, `BRC`, `TARGET`) — and all 4 are already safely excluded
    from the Tier D index today by the existing "2+ CIKs collapse -> drop, never guess" design, so
    they were never a false-match risk to begin with, only a lost-match one.
  - **Tier E** (`edgar_company_search_match._names_match`, live EDGAR search + validate): replayed
    all 1,095 currently-`ambiguous_candidates` names against the existing SQLite request cache
    (network calls forcibly blocked via a monkeypatched `requests.get` that raises, to prove
    nothing live was needed) with `GROUP` removed from `LEGAL_SUFFIXES`. Result: **1 of 1,095**
    newly resolved (`MOXIAN INC` -> CIK 1516805, via the existing filing-activity tie-break).
    Essentially zero yield — the specific case this thread was originally about, `CLR`/Continental
    Resources, was already solved by Phase 14's filing-activity tie-break (an independent-evidence
    disambiguator that doesn't touch `normalize_name` at all), so the collision-avoidance benefit
    this fix would have provided for Tier E was already captured by a safer mechanism before this
    phase even started.
  Conclusion: shipping this would cost real, verified-correct matches (mostly in Tier D) for
  essentially no yield in either tier. Not built — no code changed, only throwaway quantification
  scripts (not committed), same "quantify before touching shared logic" discipline the module's
  own history already demands of any change to `normalize_name`. `GROUP` stays in
  `LEGAL_SUFFIXES`, unchanged. With this and Phase 16 both closed, every specific lead this session
  identified is now either shipped or ruled out with evidence — no further concrete, quantified
  candidate remains queued; the next step is a fresh pass over the current worklist's top rows
  (the same method every prior "what else is next" phase used to find its lead in the first
  place), not a known backlog item. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-14: SIC/sector classification, Phase 16 (81-name existing-match filing-activity
  audit). User: "what else is next," offered a scoped choice between two threads Phase 14/15
  left open — the deferred audit of already-`matched` names for filing-activity-disjoint false
  positives, or fixing `normalize_name`'s `GROUP`-suffix over-normalization (Phase 12/13, still
  untouched) — and picked the audit as lower-risk (bounded, cache-only to quantify) and
  higher-value (hunting real errors already shipped in the resolved output).
  Root cause: `_disambiguate_by_filing_activity` (Phase 14) only ever ran when 2+ candidates
  validated by name — a *single* validated candidate was accepted on name+SIC alone, its filing
  history never checked against `era_span` at all, even when flatly disjoint. Quantified first,
  cache-only via a throwaway script (`EvidenceRegistry.get(...)` read directly, zero network
  calls, mirroring `_filing_activity_verdict` exactly): of the 2,515 then-`matched` names, 82
  provably disjoint (e.g. `AETNA INC` -> CIK 1013761, filings 1996-2015 for an era starting
  2016-12-12 — the real operating Aetna for those eras is CIK 1122304; several modern-SPAC name
  collisions like `ALBATROSS ACQUISITION CORP`, matched to a CIK whose entire filing history
  postdates the era by years), 42 more `ACTIVITY_UNKNOWN` (bracketing history, no filing landing
  inside a narrow era window — correctly left alone, same "quiet filer" reasoning as the
  tie-break guard). Spot-checked a sample by hand before building — all genuinely wrong, not
  edge cases (multi-year gaps between the matched CIK's filing history and the era, not narrow
  misses).
  Built `_provably_disjoint`, gating the single-candidate accept the same way
  `_disambiguate_by_filing_activity` already gates a multi-candidate one: `continue` to a shorter
  query instead of returning a confidently-wrong match — a name whose only reachable candidate is
  disjoint gets a chance to resolve against a different candidate at a broader query rather than
  simply losing its match outright. Fails open exactly like the tie-break guard: no `era_span` or
  a failed filing-activity fetch never rejects. This intentionally reverses a Phase 14 regression
  test that had locked in the opposite behavior — that test existed to keep the single-candidate
  path unchanged *until this exact audit ran*, not as a permanent guarantee, per its own Phase 14
  narrative explicitly deferring this audit. 5 new tests (rejection, no-era-span backward-compat,
  quiet-filer-stays-matched, falls-through-to-a-broader-query-and-resolves-correctly, fetch-error
  fails open); the old regression test rewritten to assert the new (correct) behavior. One
  downstream integration test's submissions fixture needed a real filing date added (previously
  missing `filings` entirely, an unrealistic shape no real SEC payload has) to stay clear of the
  new guard, since it wasn't testing filing-activity behavior. 514 tests pass (was 510);
  ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` x2 — second pass cleared 8 transient SEC
  fetch errors from the first, nothing cached on `fetch_error` so they retried cleanly — then
  `build_era_sector_enriched.py` + `build_sector_manual_research_worklist.py`; ~17 minutes
  wall-clock total, genuinely rate-limited since the shorter-query retries for 82 names were
  mostly uncached): all 82 cleared out of `single_validated_candidate` — **8 resolved to a
  different, correct CIK** via the tie-break (`EXTENDED STAY AMERICA INC` 1002579 -> 1581164, the
  post-2013-bankruptcy-reorg entity; `MERIDIAN BANCORP INC` -> 1600125; `NIELSEN HOLDINGS LTD` ->
  1492633; `OSIRIS THERAPEUTICS INC` 912815 -> 1360886; `PEAK RESOURCES LP-A` -> 1393548;
  `PINNACLE ENTERTAINMENT INC` -> 1656239; `SURGICAL CARE AFFILIATES INC` -> 1411574; `VIEWRAY
  INC` -> 1597313), **45 honestly `no_validated_match`**, **29 honestly `ambiguous_candidates`**,
  zero left wrongly matched. Tier E matched 2,515/4,339 -> **2,441/4,339** (-74, expected —
  correctness over coverage, not a regression). Reconciled: distinct CIKs resolved 8,517 ->
  **8,448**; manual-research worklist 11,683 -> **11,783 eras**, 162.8M -> **166.4M trade rows**
  (all three moved in the expected direction — fewer resolved, more back on the research
  worklist, since 74 fewer names are now confidently matched). Next candidates, not started:
  `GROUP`-suffix over-normalization (Phase 12/13, still untouched — the other open thread from
  this "what else is next" choice); whether the 71 still-`ambiguous`/`no_validated_match` names
  from this audit's 82 are recoverable some other way (not investigated — this phase's scope was
  the rejection guard itself, not chasing down replacements for every name it correctly
  unmatched). `[CA][IV][REH][CDiP][KBT]`

- 2026-08-14: SIC/sector classification, Phase 15 (raise Tier E's candidate-validation
  cap). User: "what else is next," offered a scoped choice after checking the freshly
  Phase-14-shrunk worklist's top rows and finding most of them (`GPS`, `CFLT`, `HOLX`,
  `FRC`, `HZNP`, `CDEV`, ...) were hitting the `>MAX_CANDIDATES_TO_VALIDATE` search-count
  guard (9-100 candidates), explicitly flagged as out of scope in Phase 14's own docs.
  Unlike every prior phase this session, this one genuinely couldn't be quantified for
  free first: names with 9-20 candidates had *never* been validated at all under the old
  cap of 8 (the count guard returns before fetching any of them), so nothing sat in the
  cache to replay — verified this directly (972 cache misses across every candidate in
  that population on a first quantification attempt). Presented the real trade-off
  honestly (a genuine ~30-40 minute live SEC run needed just to learn the yield, no way to
  know in advance); user: do the speculative live run.
  `MAX_CANDIDATES_TO_VALIDATE` raised 8 -> 20 in `edgar_company_search_match.py` — one
  constant, no other logic changed; the risk the original 8-cap guarded against was never
  "validating more candidates is dangerous" (validation is exact-match, a wrong candidate
  simply fails to validate), it was "validating an implausibly generic query's candidates
  wastes requests," and Phase 14's filing-activity guard already proved candidates can be
  validated safely at scale. 2 tests hardcoding a literal candidate count of 9 for the
  over-cap case were parameterized off the real constant instead of a magic number so
  they stay correct regardless of its value. 510 tests still pass; ruff/bandit clean.
  Real run (~19 minutes wall-clock, genuinely rate-limited since this candidate
  population was entirely uncached): matched 2,495/4,339 -> **2,515/4,339** (+20: 18
  ordinary single-candidate validations, 2 more via the filing-activity tie-break);
  `ambiguous_candidates` 1,296 -> **1,066**; `no_validated_match` 494 -> **704** (+210) —
  a valuable reclassification, not a regression: names previously sitting in "ambiguous,
  never actually checked" turned out, once validated, to contain zero real matching
  candidates at all, correctly reclassified rather than left in a falsely-alarming
  bucket. Reconciled: distinct CIKs resolved 8,500 -> **8,517**; manual-research worklist
  11,707 -> **11,683 eras**, 169.7M -> **162.8M trade rows**. Notably resolved the two
  running examples this module's docstring has cited since Phase 5/7/11 as "correctly
  staying unresolved": `CFLT` (`CONFLUENT INC-CLASS A` -> the real Confluent, Inc., CIK
  1699838, the blank-SIC shell correctly rejected same as always) and `MYLAN NV` (-> CIK
  69499) — both purely because their candidate counts (9 and 12) had simply never fit
  under the cap before, not because of any new logic. Spot-checked additional new matches
  (`IAA INC` -> IAA, Inc. CIK 1745041, SIC 5500 Retail-Auto Dealers — real, spun off from
  KAR Auction Services 2019; `NCI INC-A` -> NCI, Inc. CIK 1334478, SIC 7373 — real
  government IT services company) — correct. Updated the module's own docstring, since
  three prior phases' narrated examples (the exact `MYLAN`/`CONFLUENT` candidate counts)
  were tied to the old cap value and would otherwise read as still-true. Next candidates,
  not started: the deferred 81-name existing-match audit from Phase 14; whether to raise
  the cap further (504 of the remaining 1,066 ambiguous names sit at the 100-candidate API
  page cap — genuinely too generic, unlikely to be worth it at any cap). `[CA][IV][REH][CDiP][KBT]`

- 2026-08-14: SIC/sector classification, Phase 14 (Tier E filing-activity tie-break).
  User: "look at all of these failed methods and think of better ways to resolve this
  then execute." An Explore agent surveyed the existing SEC resolution tooling for a
  reusable "was this CIK active on date X" signal and found `filings.recent` (and
  `filings.files` for older shard history) sitting in the exact same submissions payload
  `fetch_sic` already fetches for every candidate — completely unread until now. For the
  real Continental Resources, Inc. (CIK 732834, ticker `CLR`, SIC 1311): filings span
  2009-12-28 through 2026-07-31 continuously, plus a shard back to 1998, covering the
  entire IEX TOPS data era (2016-12-12 onward). Its Phase-13 collision partner, an
  unrelated junior-mining shell "Continental Resources Group, Inc." (CIK 1430975, SIC
  1000 — a *real*, non-blank SIC, so the existing blank-SIC guard doesn't apply): last
  filing a `15-12G` voluntary deregistration on 2013-03-05, permanently dark since —
  structurally impossible to be the trading entity for any era after ~2013.
  A Plan agent then ran a read-only cached-data probe (reading
  `data/resolution/evidence_registry.sqlite` directly via `EvidenceRegistry.get(...)`,
  never constructing a `CachedPrimaryClient`, so zero possibility of a network call) and
  found real yield this time, unlike Phase 13's ticker attempt: of 1,340
  `ambiguous_candidates` names, 74 enter via a genuine 2-way validated name tie; ~38 of
  those resolve under a strict accept rule, confirmed correct for `CLR`. Scope confirmed
  with the user: tie-break only, touching only the already-ambiguous names — the same
  rule, applied to the 2,453 already-`matched` names, would separately flag 81 as having
  disjoint filing history (e.g. `AETNA INC -> 1013761`, likely a genuine pre-existing
  false positive — the operating Aetna for 2016-2018 eras is `1122304`) and 42 more as
  inconclusive; that audit is explicitly deferred to a future phase, not touched here.
  Built `sec_sic_client.fetch_filing_activity` (reuses the identical cache key `fetch_sic`
  already populated — zero new network cost in practice), `edgar_company_search_match`'s
  `_filing_activity_verdict` (three outcomes — plausible / provably disjoint / can't-tell
  — a candidate whose history merely brackets the era without a filing landing inside it
  is deliberately `unknown`, never rejected, since a real filer can be quiet across a
  short window) and `_disambiguate_by_filing_activity` (accepts only when every tied
  candidate gets a definite verdict and exactly one is plausible), wired into
  `match_issuer_name` via a new optional `era_span` parameter mirroring the (reverted)
  Phase 13 `symbol` shape. `_validate_candidates` no longer stops at 2 validated
  candidates — checked live: 0 names currently sit at 3-8 validated candidates, proof the
  break was binding; removing it cost 3 quantification-time accepts (41->38) that were
  only "unambiguous" because a real 3rd candidate was never looked at, correctly traded
  for full visibility into every genuine tie.
  `build_edgar_company_search_matches.unresolved_issuer_era_spans` supplies the per-name
  `(min(first_day), max(last_day))` union across every unresolved era sharing that name
  (name-deduped, same granularity the module already runs at — a wider union only ever
  makes the guard more permissive, never causes a false accept). 16 new tests (5
  filing-activity extraction incl. a "reuses cached payload, zero new requests" proof, 8
  tie-break scenarios incl. the CLR end-to-end case and the critical single-candidate
  regression guard, 3 era-span plumbing); 510 pass (was 494); ruff/bandit clean.
  Quantified via a throwaway script (not committed) against cached data before writing
  the real integration — zero network calls, positive control (`CONTINENTAL RESOURCES
  INC/OK -> 732834`, shell rejected) confirmed passing.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~45s wall-clock, cache-heavy): **43 names**
  resolved via `filing_activity_tiebreak` (slightly above the cache-only floor of ~38, as
  expected — some ties had an uncached 3rd+ candidate the live run could finally see).
  Tier E matched 2,453/4,342 -> **2,495/4,339**; distinct CIKs resolved 8,470 -> **8,500**;
  manual-research worklist 11,791 -> **11,707 eras**, 180.8M -> **169.7M trade rows**.
  Spot-checked all 43 newly-resolved matches by eye against known real companies (Raytheon
  Company SIC 3812, CIT Group Inc SIC 6021, Mead Johnson Nutrition SIC 2000, Nuance
  Communications SIC 7372, Sealed Air Corp SIC 2820, Callon Petroleum SIC 1311, IAC Inc
  SIC 7370, Rexnord Corp SIC 3560, Vivint Smart Home SIC 7381, GCI Liberty SIC 4813, MB
  Financial Inc SIC 6021, Renewable Energy Group SIC 2860, Welbilt Inc SIC 3580, among
  others) — all correct. Next candidates, not started: the deferred 81-name existing-match
  audit; the 1,266-name `>MAX_CANDIDATES_TO_VALIDATE` bucket (filing activity is a
  plausible enabler for raising that cap, a separate larger phase); `filings.files` shard
  walking (measured to unblock exactly 1 name today, not built). `[CA][IV][REH][CDiP][KBT]`

- 2026-08-13: SIC/sector classification, Phase 13 attempt (ticker-based ambiguity
  tie-break) — built, tested, then reverted after live quantification showed ~0 real
  yield. User: "what else is next," offered a scoped choice between the
  `ambiguous_candidates` bucket's low-risk 2-way-tie subset (74 names) and the riskier
  `GROUP`-suffix fix; picked the low-risk tie-break. Design: when exactly 2 candidates
  both validate by name/formerName (e.g. real `CLR`/Continental Resources vs an
  unrelated "Continental Resources Group, Inc." shell), accept whichever candidate's SEC
  `tickers` list contains the era's own symbol — reusing
  `utils.ticker_continuity.fetch_current_tickers`'s identical `sec_submissions` cache
  key, so free in the real client. Built `edgar_company_search_match.match_issuer_name`'s
  `symbol` parameter + `_disambiguate_by_ticker`, and
  `build_edgar_company_search_matches.unresolved_issuer_symbol_map` (name -> its one
  associated symbol, skipped for the rare name shared across >1 symbol — 71/73 real
  cases had exactly one). 5 new tests, 499 passed, ruff/bandit clean.
  Live quantification against cached data (zero new network calls) before shipping
  caught the flaw: **0 of 74 names actually resolved.** Root cause — SEC's `tickers`
  field on the submissions payload reflects only *current* listing state, never
  historical ticker history the way `formerNames` carries historical name history. This
  entire worklist bucket is, by construction, companies no longer trading — checking the
  70 real 2-way ties with a known symbol, 65/70 (93%) had *both* candidates showing empty
  `tickers` (confirmed not a fetch bug: Apple's CIK correctly returns `["AAPL"]` as a
  positive control). `CLR`/Continental Resources itself was taken private in 2023 and
  shows `tickers: []` today, identical to the unrelated shell it's tied with — the same
  current-listing bias this project has hit repeatedly (Tier C, OpenFIGI's ticker-keyed
  lookup, Phase 6's rename gap), one layer further down than any prior phase reached.
  Presented the negative result plus three options (keep it anyway since it's harmless/
  free, revert, or try a filing-activity signal instead); user: revert. `git checkout --`
  on all four touched files, confirmed working tree clean and 499/499 still passing on
  `main` post-revert. **Any future disambiguator for this bucket needs a signal that
  survives delisting** — filing-activity-during-the-era (SEC submissions' `filings.recent`
  date-stamped) is the untried candidate; ticker/current-listing-derived signals are a
  dead end for this population. `GROUP`-suffix over-normalization (Phase 12) remains the
  other open lead, untouched by this attempt. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-13: Test suite parallelized. User: "can you parallelize tests if possible,"
  asked mid-turn while Phase 12 was wrapping up. Checked parallel-safety before adding
  anything: every test's file I/O runs through the `tmp_path` fixture, nothing `chdir`s
  the process, and no test writes a shared real path (`reports/`, `data/`) or mutates an
  unguarded env var — confirmed by grep across all 84 test files, not assumed. Added
  `pytest-xdist` and set `-n auto` in `pyproject.toml`'s `addopts`, so the canonical
  `uv run -m pytest -q` command is parallel by default with no flag change needed anywhere
  else (CI, docs, muscle memory).
  The first parallel run immediately failed one real test —
  `test_workflow_emits_structured_progress_logs` — not a parallelization artifact but a
  genuine latent bug the new run order finally exposed: the test's `caplog.set_level(...,
  logger="utils.sec_high_impact_workflow")` targeted a logger name from before the
  2026-08-05 `utils/` -> `utils/legacy/` reorg; the real logger (per
  `utils/legacy/sec_high_impact_logging.py`) is
  `"utils.legacy.sec_high_impact_workflow"`. It only ever passed under strict serial
  execution because an earlier test's global root-logger level (mutable, process-wide
  state) happened to leak through in that fixed order — a real test-isolation smell
  masked by always running in the same sequence. Fixed the logger name, not the symptom.
  Re-ran 3x after the fix with no flakiness. Wall-clock: 494 tests, ~10.8s serial ->
  ~6.5s parallel on this machine. `[PA][REH][CDiP]`

- 2026-08-13: SIC/sector classification, Phase 12 (share-class spacing gaps). Session opened with
  a housekeeping step first: Phases 9-11 (`docs/TASK_LIST.md` already narrated them, 488 tests
  passing) had been built and verified in a prior session but never committed — sitting directly
  on `main`, unbranched. Verified the diff matched the narrative exactly (488/488 tests, ruff
  clean) before branching, committing, and opening PR #13, per the user's explicit choice
  ("commit it now, then find what's next") over leaving it uncommitted.
  Then, "what else is next": checked the freshly-regenerated worklist's top rows and traced why
  several real, still-findable companies (`SEE`/Sealed Air, `CPE`/Callon Petroleum,
  `HZNP`/Horizon Therapeutics, `IAC`, `CLR`/Continental Resources) were landing in
  `ambiguous_candidates` or `no_validated_match` — by replaying the *actual* `match_issuer_name`
  function against the live worklist names, not just eyeballing candidate lists (an early manual
  trace nearly mis-diagnosed `HZNP` as a `PLC`/"Public Ltd Co" suffix gap; only re-running the real
  function surfaced that its 2-word query never even finds a name-matching candidate, so it falls
  through to `HORIZON` alone and hits the candidate-count cap — a reminder to trust the actual code
  path over a manual approximation of it). That trace surfaced a bigger, separately-risky
  discovery — `normalize_name`'s legal-suffix strip loop treats "GROUP" (and other generic
  business words) as a droppable suffix, so `"Continental Resources Group, Inc."` (an unrelated
  junior mining shell, SIC 1000) and `"CONTINENTAL RESOURCES, INC"` (the real Harold Hamm oil
  company, ticker `CLR`, SIC 1311) both collapse to the same normalized name and jointly cause a
  false `ambiguous_candidates` — but a fix needs a disambiguation signal (SEC's own `tickers` field
  from the same submissions payload, already fetched, unused) and careful two-directional live
  verification against everything currently resolved correctly through that suffix list, so it's
  deliberately left as a follow-up, not built today.
  What *was* narrow and safe enough to ship today: two spacing gaps in already-accepted regex
  patterns, found the same way as Phase 9's `-CL A` spacing fix. `DESCRIPTOR_PATTERNS`'
  `-CLASS [A-Z]$` pattern required the hyphen to sit directly against "CLASS" with no space, so
  `"SWEETGREEN INC - CLASS A"` and `"FIRST DATA CORP- CLASS A"` never got stripped even though the
  equivalent abbreviated `-CL A` pattern already tolerated that spacing since Phase 9 — now fixed
  to mirror it (and both `-CL A`/`-CLASS A` patterns now also consume a space *before* the hyphen,
  which the original Phase 9 fix left as a trailing-space artifact, caught by a direct
  `strip_security_descriptors` unit test rather than by any matching behavior actually breaking).
  Separately, `JURISDICTION_SUFFIX` only matched a tight `/XX` with no space, but SEC's own
  submissions payload returns `"Alight Inc. / DE"` — a spaced variant the tight `Core Scientific,
  Inc./tx` precedent from Phase 7 never covered. Quantified entirely by replaying the full
  still-unresolved Tier E population (1,904 names) against the cached search/validation responses
  already on disk with both fixes applied — zero new network calls: 15 names flip to a validated
  match. 6 new tests; 494 pass (was 488); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py` +
  `build_sector_manual_research_worklist.py`, ~40s wall-clock, essentially all cache hits): Tier E
  matched 2,438/4,342 -> **2,453/4,342**; distinct CIKs resolved 8,455 -> **8,470**;
  manual-research worklist 11,817 -> **11,791 eras**, 187.7M -> **180.8M trade rows**. Spot-checked
  all 6 largest newly-resolved matches against known real companies (`SG`->Sweetgreen SIC 5812
  Retail-Eating Places, `ALIT`->Alight Inc SIC 7374, `AYX`->Alteryx SIC 7372, `FDC`->First Data
  Corp SIC 7389, `MCFE`->McAfee Corp SIC 7372, `VEI`->Vine Energy SIC 1311) — all correct; `SG`
  resolved via Tier D (`sec_name_matched`) rather than Tier E, confirming the shared
  `strip_security_descriptors` fix benefits both tiers as designed. Next candidate, not started:
  a ticker-based disambiguator for the `ambiguous_candidates` bucket (1,340 names, the largest
  remaining) using SEC's already-fetched `tickers` field to break ties like `CLR`/Continental
  Resources and `CPE`/Callon Petroleum — plus, separately, tightening the `GROUP`-as-suffix
  over-normalization this phase found but didn't touch. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-11: SIC/sector classification, Phase 11 (Tier E 1-word query floor). User: "what else
  is next," then "do a" (run the full live quantification and build it) after being shown the
  trade-off against the project's own prior `CFLT` 2-word-floor decision. Root cause: a name
  that's already exactly 2 words after descriptor-stripping (`"HOLOGIC INC"`, `"ZENDESK INC"`,
  `"ANAPLAN INC"`) could never truncate further under the old floor, so if the full query didn't
  literally prefix-match the registrant's real punctuation, the name got zero EDGAR candidates at
  every query tried — 527 names / 1,800 eras / 58.7M trade rows, the single largest remaining
  bucket. Live-verified the risk the old floor was guarding against no longer applies before
  changing anything: querying `HOLOGIC`/`ZENDESK`/`ANAPLAN` (1 word) each found real single
  candidates — `ZENDESK`/`ANAPLAN` validated correctly, and `HOLOGIC` surfaced an unrelated
  blank-SIC limited partnership that the existing SIC-must-exist guard *correctly rejected* rather
  than accepted, proving the guard (not the word count) was always what made a broad query
  trustworthy. Re-checked the actual `CONFLUENT` precedent live too: it now returns 9 candidates,
  over `MAX_CANDIDATES_TO_VALIDATE`, so `CFLT` still correctly stays unresolved via the existing
  count guard — the 1-word floor doesn't reopen that case.
  `MIN_QUERY_WORDS` dropped from 2 to 1 in `edgar_company_search_match.py`; no other logic
  changed. 3 new tests (two-word-to-one-word truncation, the blank-SIC guard still holding at the
  new floor, the over-candidate-cap guard still holding); 1 existing test's call-count assertion
  updated to match the now-correct extra query attempt. 488 tests pass (was 485); ruff/bandit
  clean.
  Real run (`build_edgar_company_search_matches.py`, full recomputation, 4,342 names): genuinely
  rate-limited this time since most of the new 1-word queries were never cached — 54m20s
  wall-clock. `no_candidates` 527 -> **54**; `no_validated_match` 1,265 -> **501**;
  `ambiguous_candidates` 263 -> **1,348** (the anticipated trade-off — a 1-word query is more
  permissive, so many previously-zero-candidate names landed in genuine multi-candidate ambiguity
  rather than a match, correctly not guessed between); `matched` 2,287 -> **2,438**. Reconciled:
  distinct CIKs resolved 8,351 -> **8,455**; manual-research worklist 12,007 -> **11,817 eras**,
  210.3M -> **187.7M trade rows**. Spot-checked newly-resolved matches (`ZEN`->Zendesk CIK
  1463172 SIC 7374, `PLAN`->Anaplan CIK 1540755 SIC 7372) — correct; confirmed `HOLX` (Hologic)
  stayed unresolved exactly as predicted by the blank-SIC guard, not a regression. Combined across
  all three phases in this session: worklist 13,131 -> **11,817 eras** (-10.0%), 264.1M ->
  **187.7M trade rows** (-28.9%). `[CA][IV][REH][CDiP][KBT]`

- 2026-08-11: SIC/sector classification, Phase 10 (Tier E `formerNames` validation). User: "what
  else is next." Checked the freshly-shrunk worklist's new top rows and found EDGAR search was
  finding the right single-candidate CIK for many big names (`COG`, `ETRN`, `CPE`, `FRC`, `HZNP`,
  `PE`, `ABC`, `CDAY`, `RAD`, ...) but rejecting the match, because `_names_match` only checked a
  candidate's *current* SEC registrant name — and every one of these companies renamed or merged
  since the era's ticker was active (`"CABOT OIL & GAS CORP"` finds CIK 858470 immediately, but
  that CIK is now `"Coterra Energy Inc."` post-2021-merger). SEC's submissions payload — already
  fetched for every validated candidate — carries a `formerNames` array (exact historical name +
  date range) that was sitting completely unused next to `sic`/`name`. Quantified first, entirely
  from the existing SQLite request cache (zero network calls): 515 unique names / 724 eras / 46.0M
  trade rows recoverable, 9 names correctly staying ambiguous (genuine historical-name collisions
  across two real registrants). Spot-checked the riskiest case by hand before building — `RITE AID
  CORP` -> CIK 84129, confirmed via its own `formerNames` to have held that exact name 1994-2024
  before its post-bankruptcy reorg to `NEW RITE AID, LLC`, SIC 5912 (Retail-Drug Stores) — and
  confirmed this isn't a repeat of the "180 Life Sciences Corp" false lead this module's docstring
  already warns about (that CIK's own formerNames history shows it genuinely was 180 Life Sciences
  2019-2025 before two later renames).
  Added `former_names` to `sec_sic_client.fetch_sic`'s result (extracted from the same payload,
  ignored by every existing caller since polars' schema-constrained `DataFrame` construction drops
  unknown keys); `edgar_company_search_match._validate_candidates` now checks a candidate's
  `formerNames` whenever its current name doesn't match, still gated by the existing
  SIC-must-exist guard and the existing 2-validated-matches-is-ambiguous rule — no new trust
  assumption, same authority as the field already used. 5 new tests (formerNames extraction,
  match-via-former-name, the SIC guard still applying to a former-name match, two-CIK ambiguity
  still holding); 485 tests pass (was 480); ruff/bandit clean.
  Real run (`build_edgar_company_search_matches.py` + `build_era_sector_enriched.py`, full
  recomputation over 4,342 names): only **21 new network requests** (8,330 cache hits) — matched
  1,844/4,584 (40.2%) -> **2,287/4,342 (52.7%)**. Reconciled: distinct CIKs resolved 8,276 (after
  Phase 9's Tier D fix) -> **8,351**; manual-research worklist 12,691 -> **12,007 eras**, 245.8M ->
  **210.3M trade rows**. Spot-checked several newly-resolved matches against known real corporate
  history (`COG`->Coterra Energy SIC 1311, `ETRN`->SIC 4922 Natural Gas Transmission, `ABC`->SIC
  5122 Wholesale-Drugs, `RAD`->SIC 5912 Retail-Drug Stores) — all correct. `HZNP`/`CPE`/`FRC`
  remain unresolved (candidates found, but none — current or former name — validate; a different,
  smaller gap than this phase targeted). Combined with Phase 9, today's session: worklist
  13,131 -> **12,007 eras** (-8.6%), 264.1M -> **210.3M trade rows** (-20.3%).
  `[CA][IV][REH][CDiP][KBT]`

- 2026-08-11: SIC/sector classification, Phase 9 (Tier D prefix-match fallback). User: "what
  else is next." Cross-checked the worklist's still-unresolved googleable-issuer names against
  SEC's current-listing file by ticker: 253 names whose ticker is currently SEC-listed under a
  name Tier D's exact match was too strict to see. Two generalizable patterns, not one-offs: (1)
  OpenFIGI truncates its `name` field to a hard 28-character ceiling, sometimes mid-word
  (`"ALPHA METALLURGICAL RESOURCE"` for `"...Resources, Inc."`); (2) Bloomberg abbreviations left
  un-expanded after normalization (`HLDGS` vs `HOLDINGS`, `INTL` vs `INTERNATIONAL`). Quantified
  first: 93 names/9.2M rows truncated, 127 names/11.4M rows abbreviation-shaped (220/~21M total),
  against 50 names correctly left alone as genuine ticker-reuse cases (`IAC`→People Inc,
  `USEG`→Big Sky Industrial) — confirming the pattern is real, not a wrong-company shortcut.
  Added a third fallback pass to `utils.sec_name_cik_lookup.match_by_name`: an unambiguous
  word-boundary prefix match (≥2-token floor, exactly one distinct CIK across all candidates or
  no match). Building the mid-word-truncation case surfaced a real false-positive risk before
  shipping — SPAC sequel numbering (`"...Corp II"` vs `"...Corp III"`) is a genuinely different
  company, yet `"II"` string-prefixes `"III"` — caught via the real `TMTSW`/`TVACU` worklist rows
  and fixed with a Roman-numeral-remainder guard. 5 new tests; 480 pass (was 475); ruff/bandit
  clean. Real run (`--skip-fetch`, zero network calls): distinct CIKs resolved 8,201 -> **8,276**;
  manual-research worklist 13,131 -> **12,691 eras**, 264M -> **245.8M trade rows**. Spot-checked
  several newly-resolved matches (`HTZ`, `AMR`, `CCC`, `JHX`) against known real companies — all
  correct. `SG`/`ALIT`'s `" - CLASS A"` space-before-hyphen variant stays unresolved, out of this
  phase's scope. SIC/sector coverage for the newly-resolved CIKs awaits a follow-up live SIC-fetch
  pass. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-06: SIC/sector classification, Phase 8 correction. User checked
  `reports/sector-research-worklist/sector_research_worklist.csv` directly and found `GPS` and
  `CFLT` both still at the top, contradicting the Phase 8 entry's claim that only `GPS` and `HOLX`
  remained unresolved. Verified against the real data: the claim was wrong — `CFLT` was never
  resolved, and got dropped from the "remains unresolved" list by a counting error while writing
  that summary (6 of 9 originally-named top-10 tickers actually resolved, not 7). `CFLT`'s
  unresolved status is itself correct behavior, not a gap: the Phase 7 SIC guard refuses it,
  because the only single-candidate match reachable within Tier E's 2-word truncation floor for
  `"CONFLUENT INC-CLASS A"` is an unrelated blank-SIC shell (CIK 1171179), not the real Confluent,
  Inc. (CIK 1699838) — whose exact registered name only becomes reachable by truncating to the
  single word `"CONFLUENT"`, below the floor this design deliberately holds to limit
  over-broad-query collision risk. No code changed; `docs/ARCHITECTURE.md`'s Phase 8 entry
  corrected to list all 3 genuinely-unresolved names (`GPS`, `HOLX`, `CFLT`) instead of 2.
  `[KBT][CDiP]`

- 2026-08-06: SIC/sector classification, Phase 8 (descriptor-pattern gap). User: "what else is
  next." Rather than manufacture busywork, checked the refreshed worklist's own top rows and found
  a visible, concrete pattern: `EVERPURE INC-A` (`PSTG`), `C3.AI INC-A`, `ROYALTY PHARMA PLC- CL
  A`, `MOBILEYE GLOBAL INC-A` all carry a share-class suffix format
  `sec_name_cik_lookup.DESCRIPTOR_PATTERNS` didn't cover — a bare trailing `-A`/`-B` letter with no
  `CL`/`CLASS` word, and a `"- CL A"` spacing variant. Quantified before proposing: 599 rows (29.9M
  trade rows) bare-letter, 23 rows (4.1M trade rows) spacing variant — comparable to the Phase 4
  descriptor fix's 299-row recovery. Presented two honest options (fix this small pattern, or call
  it here and hand off the worklist); user: "do 1." Added both patterns, with the bare-letter one
  requiring exactly one trailing character so it can't eat a genuine two-letter word ending like
  `-CO` (tested explicitly). Improves both Tier D and Tier E, since both share
  `strip_security_descriptors` — `PSTG` resolved immediately through Tier D alone (no live search
  needed): its real current name, "Everpure, Inc.", was already in SEC's current-listings file,
  the `-A` suffix was the only blocker. 475 tests pass (was 470); ruff and bandit clean. Real run:
  Tier D directly resolved 24 more CIKs / 106 more eras with zero network calls; a fresh Tier E
  pass (4,584 names, mostly cache hits) then rose 1,680/4,627 (36.3%) -> **1,844/4,584 matched
  (40.2%)**. Reconciled: distinct CIKs resolved 8,085 -> **8,201**; eras with real SIC+sector
  11,150 (30.2%) -> **11,466 (31.1%)**; manual-research worklist 13,448 -> **13,131 eras**, 292M
  -> **264M trade rows**; top-500 volume concentration 83.0% -> **83.4%**. `GPS` and `HOLX` remain
  the only unresolved names among the original spot-checked top-10 rows, both confirmed to be
  genuinely different failure modes (no name anywhere in the pipeline; a real EDGAR search miss)
  rather than another descriptor-pattern gap. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-06: SIC/sector classification, Phase 7 (Tier E recall fix). User asked directly: "does
  that mean the CSV top 10 are resolved and kicked from the stack?" Checked the real data: no —
  only `BK` had dropped out; `ATVI`/`X`/`HOLX`/`PSTG`/`FTCH`/`CFLT`/`CORZ`/`PXD` were all still
  hitting the Tier E search-recall gap diagnosed (not fixed) in Phase 6. User: "build that." Built
  the fix: `utils/edgar_company_search_match.py` now tries the full (descriptor-stripped) name
  first, then progressively drops trailing words to a 2-word floor — EDGAR's `browse-edgar` search
  does literal prefix matching, so a raw name with a trailing-word/punctuation mismatch against the
  exact registrant string often returns nothing where a shorter query would — and validates *every*
  candidate a query returns (reusing `fetch_sic`, often a free cache hit) instead of discarding any
  multi-candidate result as ambiguous outright. Also fixed a compounding bug in
  `utils.sec_name_cik_lookup.normalize_name`: SEC's trailing `/XX` jurisdiction tag (`"Core
  Scientific, Inc./tx"`) was blocking the legal-suffix-stripping loop from ever reaching `"INC"` —
  this also fixed Tier D directly for the same names (`CORZ`), since Tier D's current-listing match
  shares the same normalization function. A live smoke test before committing to the full run
  caught a real false-positive the fix itself introduced: searching for the real Confluent, Inc.
  (CIK 1699838, SIC 7372) also surfaced an unrelated same-named shell (`"CONFLUENT INC"`, CIK
  1171179, blank SIC) — a genuine SEC name collision plain normalized-name matching can't tell
  apart. Every confirmed-correct match checked while building this had a real SIC on record; the
  collision didn't — added a free guard (the SIC is already fetched during validation) requiring
  one before accepting any match. A second, unrelated bug surfaced mid-run: rerunning the EDGAR
  search over only the still-unresolved residual pool and overwriting the output file silently
  *dropped* the first run's 969 matches, since `reconcile_cik` rebuilds `cik_source` fresh from
  that file every run — `distinct_ciks_resolved` measurably went *down* (7,546 -> 7,267) after the
  first rerun, caught by comparing against a saved before-snapshot rather than trusting the new
  numbers blindly. Fixed by re-including any name Tier E itself resolved on a prior run in the
  search population, so every run recomputes a complete, self-consistent table rather than an
  eroding partial one. 470 tests pass (was 448 going into Phase 6+7 combined); ruff and bandit
  clean. Real run (full recomputation, 4,627 unique names, mostly cache hits): EDGAR matches rose
  969/4,453 (21.8%) -> **1,680/4,627 (36.3%)**; distinct CIKs resolved 7,546 -> **8,085**; eras
  with real SIC+sector 10,070 (27.3%) -> **11,150 (30.2%)**; manual-research worklist 14,491 ->
  **13,448 eras**, 378M -> **292M trade rows**; top-500 volume concentration 78.7% -> **83.0%**.
  Of the original spot-checked top-10 rows, 7/9 with any name in the pipeline now resolve
  correctly (`ATVI`, `X`, `BK`, `FTCH`, `CORZ`×2, `PXD`); `PSTG` (bare `-A` suffix the descriptor
  patterns don't cover) and `HOLX` (genuine EDGAR search miss) remain diagnosed residuals, and
  `GPS` stays a genuine residual with no name anywhere in the pipeline. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-06: SIC/sector classification, Phase 6 (ticker-rename/continuity detection). User
  spot-checked the worklist's own top rows against real SEC data and found `GPS`, `BK`, and
  `PSTG` are not delisted — they're ticker renames (`GPS`→`GAP`, `BK`→`BNY`, `PSTG`→`P`, all
  confirmed live against SEC's submissions endpoint), and `CORZ`'s tracked end date is a stale
  vendor-window artifact, not a real corporate event (Core Scientific never stopped trading).
  Traced to two general, structural causes rather than four one-off tickers: (1) OpenFIGI's
  ticker-keyed `/v3/mapping` lookup is current-listing-biased — the same blind spot Tier C
  already has, just one layer upstream — so querying a renamed-away ticker string returns zero
  FIGI matches and `identity_issuer` never gets populated in the first place; (2) nothing in the
  pipeline checked whether a resolved CIK's *current* SEC ticker matched the era's own symbol, so
  "genuinely delisted," "renamed," and "still trading, stale end-date" were all indistinguishable.
  Fixed both, zero new network cost either way: `utils/sector_enrichment_inputs.py` gained
  `load_iex_fallback_names`/`apply_iex_fallback_issuer`, backfilling `identity_issuer` from
  `iex_latest_issuer` (`utils/build_iex_entity_enrichment.py`'s already-ingested local snapshot
  data) whenever the identity pillar left it null, never overwriting a real assertion, with a new
  `identity_issuer_from_iex_fallback` flag for provenance. New `utils/ticker_continuity.py` reads
  `tickers`/`exchanges` from the same SEC submissions payload `sec_sic_client.fetch_sic` already
  fetches for SIC (two more fields sitting unused in that response, same pattern as `sic`/
  `sicDescription` before this program started) and derives `continuity_status` per era —
  `terminal`, `still_active_same_symbol`, or `renamed_or_successor`. Extracted
  `utils/sector_enrichment_report.py` from the orchestrator to stay under the file-size gate (was
  362 lines after the new wiring, now 270). 15 new tests (10 for `ticker_continuity`, 4 for the
  IEX fallback, 1 full end-to-end using the real GPS/GAP case) — 463 pass (was 448); ruff clean.
  Real re-run (17 network requests, mostly cache hits since the prior pass already covered most
  CIKs): `sec_name_matched` 1,948 -> **2,015** (BK now resolves and correctly flags
  `renamed_or_successor`); manual-research worklist 14,559 -> **14,491 eras**, 389M -> **378M
  trade rows**; `has_googleable_name` rows 5,155 -> **6,513** (real names now visible for
  CFLT/CORZ/FTCH/PSTG/PXD even though they still lack an automatic CIK). Across the whole
  universe — not just the four tickers that prompted the investigation — `continuity_status`
  classified **740 eras `renamed_or_successor`** and **7,915 `still_active_same_symbol`**, a
  signal that was structurally invisible before. `GPS` itself stays a genuine residual (no name
  anywhere in the pipeline, not OpenFIGI, not IEX). Separately diagnosed but explicitly left
  unfixed (out of this phase's scope): `CFLT`/`CORZ`/`PXD` already have a real `identity_issuer`
  and still fail Tier E, traced to EDGAR's `browse-edgar` search doing literal prefix matching
  against the exact registered name string — the raw name sent as the query often doesn't
  literally prefix-match (confirmed live: a shorter truncated query finds the right CIK
  immediately), and Tier E separately discards any multi-candidate result as `ambiguous` rather
  than validating each candidate. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-06: SIC/sector classification, Phase 5 (EDGAR full-text/company-search CIK tier).
  User's explicit goal: resolve more of the remaining manual-research worklist via EDGAR, subject
  to two hard constraints — respect SEC's rate-limit guidance, and design every network request to
  yield the most information possible. Tier D (Phase 4) only searches SEC's *current* company
  listings, so it structurally cannot resolve a genuinely deregistered/merged/dissolved issuer.
  Built a new Tier E on the same "search then validate, never trust a bare single hit" shape:
  `utils/sec_company_search_client.py` calls EDGAR's classic `cgi-bin/browse-edgar` company-name
  browse search — confirmed live, before writing the parser, that it *does* return
  historical/inactive registrants (a real bankrupt Circuit City Stores CIK) unlike the
  current-listings JSON file. Routed through a new backward-compatible `parse_response`/
  `is_negative` hook pair on `CachedPrimaryClient.get_json()` so this non-JSON atom/XML endpoint
  gets the same cache/retry/rate-limit machinery as every other SEC call, at no cost to existing
  callers. `utils/edgar_company_search_match.py` accepts a match only when exactly one candidate's
  actual registrant name (fetched via the same `fetch_sic` call already used for SIC — usually a
  free cache hit) validates against the query name; live testing surfaced a real single-candidate
  false lead (`180 Life Sciences Corp` → a wrong-company hit) that this correctly rejected instead
  of guessing. `utils/build_edgar_company_search_matches.py` batches the search over every unique
  unresolved issuer name (deduped once, not per era row — the yield-per-request design goal), at
  the same ~3.3 req/sec (well under SEC's guidance). The first live run hit a real SEC `503`
  ~10 minutes in and aborted the *entire* batch, discarding everything already collected — a real
  robustness gap, since `match_issuer_name` wasn't catching `PrimarySourceError` the way the
  sibling `sec_sic_client.fetch_sic` already does. Fixed to match that established pattern (a
  `fetch_error` status per name, batch continues, nothing cached so it retries), added 2 tests
  proving both the search- and validation-request failure paths degrade gracefully, then reran —
  the SQLite cache replayed everything already searched as free hits. Real run over 4,453 unique
  names: `969` matched (21.8%), `245` ambiguous, `463` name-mismatch (rejected), `2,767`
  no-candidates, `9` transient fetch errors (retryable next run). Wired as Tier E in
  `sector_cik_reconcile.py` and `build_era_sector_enriched.py` via `sector_enrichment_inputs.py`'s
  new `load_edgar_matches`. Live re-run (7,529 distinct CIKs, mostly cache hits, zero errors):
  distinct CIKs resolved 6,605 -> **7,529**; eras with real SIC+sector 8,716 -> **10,002** (27.1%
  of the universe); manual-research worklist **15,882 -> 14,559 eras**, 492M -> **389M trade
  rows**; top-500 volume concentration 72.5% -> 78.7%. 448 tests pass (was 436); ruff clean.
  `[CA][IV][REH][CDiP][KBT]`

- 2026-08-05: SIC/sector classification, Phase 4 (name-matching precision pass). Followed up on
  "what else is next" by checking whether the remaining ~6,777-row googleable-name pool (post
  Phase 3) was genuinely unfindable or just a name-matching gap. Found `identity_issuer` often
  carries a trailing Bloomberg/OpenFIGI security-descriptor suffix (`-CW23`, `-ADR`, `W/I`,
  `-CLASS A`, …) that blocks an otherwise-exact match against SEC's current company-name list.
  Added `utils.sec_name_cik_lookup.strip_security_descriptors` as a second, still-exact fallback
  pass in `match_by_name` — recovers 180 additional unique-name matches (299 era rows / 35.8M
  trade rows), zero new ambiguity risk. Also evaluated and explicitly **rejected** a
  token-subset/fuzzy matcher: on real data it matched "1895 Bancorp of Wisconsin" to an unrelated
  company simply named "Bancorp" (a single generic token satisfying a naive subset check) — a real
  wrong-company risk, so it was not built. Live re-run (43 new network requests, zero errors):
  worklist 16,181 -> **15,882 eras**, 528M -> **492M trade rows**, `sic_and_sector` coverage rose
  to 8,716 eras (23.6% of the universe). 410 tests pass (was 399); ruff and bandit clean.
  `[CA][IV][REH][CDiP][KBT]`

- 2026-08-05: SIC/sector classification, Phase 3 (shrinking the manual-research pool). The user
  pushed back on the 29,597-era manual-research worklist ("how am I expected to manually hit 30k
  manual tickers") — rightly: the top of that list was dominated by huge ETFs (IWM, XLF, XLE, GDX,
  HYG, …) that had never gone through OpenFIGI classification at all, and by dead-ticker eras
  (META, ATVI, SMCI, SNOW, …) that already had a googleable OpenFIGI-asserted issuer name but no
  automatic path to a CIK. Both are automatable, not manual work. Landed: (1)
  `utils/build_openfigi_stable_universe.py` derives an OpenFIGI input for the
  `stable_candidate`/`ipo_or_new_listing_candidate` universe (~11,244 eras, never covered because
  the original OpenFIGI pass was scoped to the dead-ticker review cohort only) — run for real,
  92.5% matched, 43.3% are `fund_etf`. (2) `utils/sec_name_cik_lookup.py` matches an era's
  OpenFIGI-asserted issuer name against SEC's already-fetched current company-name list (zero new
  network calls), rejecting ambiguous normalized-name collisions rather than guessing — wired into
  `sector_cik_reconcile.py` as a new Tier D that, unlike Tier C, safely applies to dead-ticker
  classes too (a name persists even after a ticker gets reused, unlike a ticker match). Both feed
  `build_era_sector_enriched.py` via a new `utils/sector_enrichment_inputs.py` module. Re-ran the
  full live pass (6,562 distinct CIKs, ~4 minutes thanks to heavy cache reuse from the Phase 2 run,
  zero errors): eras with a real SIC+sector rose from 6,836 to **8,417** (22.8% of the universe),
  and — the actual goal — the manual-research worklist dropped from **29,597 eras / 1.12B trade
  rows to 16,181 eras / 528M trade rows (a 45% reduction)**, with 11,767 eras now correctly
  excluded as funds/ETFs rather than sitting in the research queue.
  `stable_candidate`'s unresolved count alone fell from 542 to 13. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-05: SIC/sector classification, Phase 2 (live run). `utils/build_era_sector_enriched.py`
  and `utils/build_sector_manual_research_worklist.py` landed and ran for real against SEC's
  submissions endpoint: 6,087 distinct CIKs, rate-limited to ~3.3 req/sec (well under SEC's
  10 req/sec guidance), ~39 minutes wall-clock, **zero errors** (no `fetch_error`, no unexpected
  404s — every resolved CIK was a real SEC filer). Results landed almost exactly on the Phase 1
  estimates: 6,836 eras (18.5% of the full 36,866-era universe) got a real SIC + sector, a 93.9%
  SIC fill rate on resolved CIKs (369 blank, virtually all funds/ETF trusts — e.g. SPDR Dow Jones
  Industrial Average, a shell fund CIK — exactly the "no SIC on record" case the plan predicted).
  Coverage is exactly as structurally uneven as the CIK-provenance analysis anticipated:
  `stable_candidate` 2,134/2,872 (74%), `ipo_or_new_listing_candidate` 3,934/8,372 (47%), the four
  dead-ticker review classes combined only 768/25,622 (3%) —
  `intermittent_full_window_candidate` got zero automatic coverage at all. The 29,597-era, 1.12B
  trade-row remainder is the manual-research worklist (`reports/sector-research-worklist/`);
  15,762 of those rows already carry a googleable OpenFIGI-asserted issuer name (e.g. META, FB,
  ATVI, SNOW, SMCI) even without a resolved CIK — confirming those are FIGI-tier identity facts,
  not gaps in the reconciliation logic. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-05: SIC/sector classification, Phase 1 (offline, no live SEC calls yet). A repo-review
  concluded this codebase is a reasonable DIY security-master foundation but has no sector/industry
  classification anywhere — OpenFIGI's `marketSector` is a coarse asset-class bucket (`"Equity"` or
  `null`), not an industry. Two Explore passes confirmed SIC/`sicDescription` live only in SEC's
  `data.sec.gov/submissions/CIK*.json` endpoint (already called in 3 places, never read), and found
  CIK coverage fragmented across three unreconciled sources with very different confidence: 454
  `verified`/`sec_date_scoped_display_names` facts (a real date-scoped CIK), 364
  `legacy_historical_override` facts (CIK recoverable from the source URL for 361), and a
  current-listing-biased ticker match (`sec_cik`, 81% coverage on `stable_candidate`, 49% on
  `ipo_or_new_listing_candidate`, as low as 1.8% on `delisted_or_acquired_candidate` — confirming
  dead-ticker sector coverage really is structurally harder, per the user's own instinct). Landed
  this pass: `utils/sic_division_table.py` (standard 10-division SIC rollup),
  `utils/sector_cik_reconcile.py` (tiered CIK reconciliation, strictly scoped so a current-ticker
  match never applies to a dead-ticker review class — verified against real data: reconciled counts
  match the independently-confirmed ground truth almost exactly, ~6,087 distinct CIKs identified),
  and `utils/sec_sic_client.py` (SIC fetcher reusing `resolution_v2_network.CachedPrimaryClient`'s
  cache/retry machinery with the exact cache-key shape `resolution_v2_sec.py` already uses, so
  fetches piggyback on the live resolver's existing cache for free). Next: the live fetch+join
  orchestration tool, the no-CIK manual-research worklist, and a real (not estimated) coverage
  report — deferred to a follow-up PR since it means ~6,000+ live requests against a government
  API. `[CA][IV][REH][CDiP][KBT]`

- 2026-08-05: `utils/` reorganized after a full codebase review flagged two stale report artifacts and 127 flat files in `utils/`. (1) `reports/dead-ticker-review/dead_ticker_review_queue.parquet` and `unresolved_priority_queue.parquet` were regenerated with a new shared `utils/canonical_identity_join.py` join onto the confidence-tiered `data/resolution/identity_facts.jsonl`/`event_facts.jsonl` store — they previously only saw the pre-OpenFIGI legacy CSV (364 verified, 1,686-era regex fund count) even though the canonical store had moved to 818/1,580/14,179 tiered facts and a 7,395-era authoritative fund census 10 days earlier; the priority queue's true unresolved count drops from a legacy-only 12,431 to 4,929 once eras a usable canonical fact already covers are excluded. (2) The narrative-first SEC resolution lane (46 files: `run_sec_high_impact_identity_resolution_iterations.py`, `run_sec_lifecycle_resolution_iterations.py`, `run_sec_terminal_resolution_iterations.py`, and every EDGAR/SEC evidence, workplan, and text-scoring module behind them) moved to `utils/legacy/` — decided by parsing real import/subprocess references rather than by name, since it turned out to still be fully wired to a documented, runnable entrypoint and is the source of all 818 SEC-grade `verified` facts; it moved because `docs/EVENT_CATALOG_RESOLUTION_PLAN.md` measured it at a ~1% yield plateau, not because it stopped working. One real cross-boundary dependency surfaced (`derivative_identity_resolution.py`, a live V3 evidence gate, needed two generic date/text helpers from the archived `sec_terminal_text_evidence.py`) and was fixed by moving those two functions into the shared `sec_identity_evidence.py` module. (3) A new `utils/build_truly_missing_eras_by_year.py` answers "how many eras have zero usable canonical identity, by year": 10,368 eras / 244.1M trade rows, with the earliest-year bucket flagged as left-censored at the 2016-12-12 TOPS capture floor. All 301 tests and ruff pass; see `utils/legacy/README.md` for the full inventory. `[CA][CSD][REH][CDiP][KBT]`

- 2026-08-04: Era×identity enriched product built (`utils/build_era_identity_enriched.py` → `reports/era-identity/eras_identity_enriched.parquet`): all 36,866 eras joined to best-tier identity (verified > corroborated > openfigi_asserted, contested excluded from the default-usable view) plus best event fact and derived era spans. Coverage: 15,254 default-usable eras / 790.2M trade rows; 20,289 eras identity-less (mostly stable candidates outside the resolution cohort). First payoff stat: fund_etf median era span is **34 days** — the launch→spin-down cohort is now directly queryable. `[CA][KBT][CDiP]`

- 2026-08-04: Tiered apply of the OpenFIGI stage into the canonical store — zero manual review, per user decision. Ground-truth measurement vs the 818 SEC-verified identities: 68% exact / 74% high-similarity entity agreement, ~8-12% hard errors concentrated in reused tickers. Canonical `identity_facts.jsonl` is now confidence-tiered: `verified` 818 (SEC-grade, untouched), `corroborated` 1,580 (OpenFIGI + Form 25/SEC-name agreement), `openfigi_asserted` 14,179 (1,323 conflicted facts carry `contested` for exclusion from default joins); 363 Form 25 `event_candidate` facts applied alongside. Apply tool `utils/apply_openfigi_identity_candidates.py` is dry-run-first, idempotent, and skips eras with verified identity; nothing was overwritten. Downstream queries must select their assurance tier explicitly. `[CA][IV][REH][SFT][KBT][CDiP]`

- 2026-08-04: OpenFIGI pillar delivered end-to-end. Phase 1: keyed `/v3/mapping` with `includeUnlistedEquities=true` (the recall unlock: 0%→80.9% on verified-dead ground truth) matched `8,948/13,256` symbols (67.5%), and the authoritative census found `fund_etf` = `7,521` eras / 29.35% — the regex undercounted funds ~4.5×, so the ETF gap is real, not bias. Phase 2: Form 25 event catalog (9,691 filings 2016–2026; NasdaqTrader delisted discontinued and the Wikipedia defunct list nonexistent — both dropped) yielded 2,285 ticker-bound events but only `356/19,205` eras (1.9%) — most unresolved eras are intermittent/thin symbols, not delistings. Phase 3: staged `15,759` OpenFIGI identity candidates (89.15% of the `17,677`-era baseline; 7,395 fund_etf) + 363 Form 25 event candidates at `data/resolution/staged/7a35d98a404e95c5/`, all `verification_state=candidate` with corroboration tiers (1,580 high-confidence form25/sec-name agrees; 12,856 uncorroborated — reuse-misassignment risk lives there, e.g. AAAP). Nothing applied; review starts with the high-confidence tier. Plan/status: `docs/EVENT_CATALOG_RESOLUTION_PLAN.md`. `[CA][IV][REH][SFT][KBT][CDiP]`

- 2026-08-03: Methodology assessment concluded the narrative-first SEC lanes have plateaued at ~1% yield (terminal `7,500`→`37`, lifecycle `861`→`9`, identity `1,992`→`552`); the evidence-first direction (enumerate authoritative event catalogs, then join to eras) was approved, then revised when the user obtained an OpenFIGI API key: dead FIGIs remain queryable, so a keyed full-universe enrichment now front-runs the catalog work as the identity/classification pillar. Approved scope is Step 0 (docs, done) + Phase 1 (`utils/build_openfigi_symbol_identities.py`, keyed batch-100 enrichment over all ~13k cohort symbols retaining ALL FIGI matches, plus an authoritative instrument reclassification and the first real fund/ETF census vs the regex `6.8%` estimate). The catalog probe/build phases wait on the Phase 1 review gate. Full plan: `docs/EVENT_CATALOG_RESOLUTION_PLAN.md`. Note: an earlier catalog-only probe agent died mid-run on a provider quota error; its claimed "probe running" status was stale and no probe output exists. `[CA][KBT][AS][CDiP]`

- V2 CIK event dry run attempted `360` eras with `2,000` SEC requests and proposed `26` verified events / `15,265,414` trade rows, but review found generic-effective, prospective-delisting, and ticker-change fallthrough false positives. Resolver `evidence_delta_v3` now separates terminal and symbol-change vocabularies, requires same-clause old/new symbols plus date, blocks unconfirmed symbol changes from falling through as delistings, and invalidates the unsafe dry-run stage. A conservative stored-snippet audit retained 20 terminal candidates and held/reclassified 6; all require a corrected V3 dry run before apply. `[CA][IV][REH][RM][PA][KBT][CDiP]`

- Phase 2 event-only resolution queue is ready: fixed completed-stage reuse by keying stages to the migrated fact-ID snapshot, then rebuilt a fresh local stage with `5,507` attempts. Added a canonical identity-verified/event-unproven queue with identity/date join gates: `676` action-required eras / `267,638,847` trade rows (`237` event candidates, `439` unresolved); the generated top-200 terminal window covers `229,208,099` trade rows. The first CIK network dry run completed but was rejected for apply; V3 rerun and canonical supersession review remain open. `[CA][IV][REH][RM][PA][SFT][KBT][CDiP]`

- Pareto top-2200 local continuation refreshed after the quarantined-era V2 remap: the current identity-unresolved population is `17,677` eras / `560,616,350` trade rows, with volume cutoffs now at rank `260` (50%), `778` (80%), `1,731` (95%), and `3,309` (99%). Rebuilt the unresolved priority queue with `--top-n 2500`; the top 2,500 covers `97.98%` of unresolved volume and is entirely probable operating-company SEC/event route. Regenerated resolution lanes/workplan: `12,431` unresolved priority eras, `1,991` high-impact operating rows / `536,972,325` trade rows, `5,625` operating lifecycle rows / `10,651,120`, `3,879` derivative/parent rows / `6,695,683`, `135` low-materiality dry-run ledger candidates / `811`, and `801` manual holds / `5,013,608`. `[CA][REH][PA][KBT][CDiP]`

- External code review triaged and mostly confirmed. Fixed: the dead `CANCEL`/
  `CORRECTION` sale-condition regex (unmatchable; cancels are Trade Break messages the
  CSV path does not carry) replaced with documented default odd-lot exclusion
  (`FILTER_VERSION` `v2`); `--limit-days` now counts trading days and corrupt days no
  longer abort runs; dedupe tightened to `trade_id`+`symbol` with a collision metric;
  sessions gained an `unknown` bucket. Verified non-issues: `data/manual_overrides` is
  2.6MB tracked (the ~33MB is `data/resolution` canonical facts, intentional); `numpy`
  was already removed from the README. TradeBreak measurement: 160 breaks across 6.6B
  trades (0.000002%, 55 days) — negligible historical impact; daily bars now apply breaks
  via `trade_id` anti-join with a summary metric, so a bars rebuild is optional rather
  than required. Outstanding: packaging rename (`src` → `iexscoper`) and moving
  `requests` out of the dev group remain open. [REH][KBT]

- Session-validity quarantine implemented and applied (`utils/session_validity.py`,
  `utils/build_session_validity.py`, `--quarantine-path` wiring in the stability audit and
  daily bars). The manifest quarantines exactly the 16 Saturday test sessions with zero
  weekday false positives; the trade-share floor had to be 5%, not 50% — a 50% floor
  would have quarantined 44 real high-volume weekdays from the 2021-10..2022-02 feed-mix
  period. [REH][IV][PA]
- Quarantined era rebuild (`reports/symbol-stability-quarantined/`) measured: 37,428 to
  36,866 eras (-562 weekend micro-eras; 785 single-day weekend micro-eras existed),
  `intermittent_or_reused` 15,241 to 14,664 (-3.8%), the `20170826` end-date spike
  1,113 to 0, 9 ghost-only symbols removed, 22 splices healed. Correction to the earlier
  estimate: most 2017 fragmentation is genuine thin-symbol sparsity (the `20170925`
  1,075-end spike persists), so weekend artifacts explain ~4% of the intermittent class,
  not more. Downstream products (daily bars, V2 cohort) still point at the pre-quarantine
  era table; swapping the canonical path is the next decision. [REH][PA][KBT]

- Weekend test-session artifact discovered: 16 Saturday-dated TOPS captures (IEX weekend
  sessions — e.g. `20170826` holds 8,445 OperationalHalts and only 165 TradeReports vs
  657K trades on a normal Friday) shatter symbol continuity. 1,504 cohort eras (5.7%)
  touch a weekend day (1,397 classified intermittent/reused), 786 eras exist entirely
  inside weekend sessions, and 790 symbols carry both a weekend-end and weekend-start
  era (clean splice candidates). Era-end clustering is therefore dominated by data seams
  (2017 months: 1,000-1,800 ends/month) over real terminal events (late-2022/2023 M&A and
  SPAC waves: 200-350 ends/month). Fix path: session-validity quarantine in ingest
  validation, rebuild symbol eras without the 16 files, then reclassify. [REH][PA][KBT]

- Cohort volume-concentration analysis (confirmed with user): the `26,184`-era cohort holds
  `1,034,586,884` trade rows, but the top 100 eras cover 27%, top 500 cover 62%, and top
  `2,000` cover 92.7%. Restricting to the `25,364` eras without verified identity
  (`700,862,222` trade rows), 50% of remaining volume sits in the top 252 eras, 80% at 867,
  95% at `2,211`, and 99% at `4,484`. The tail is extreme: 54% of unknown eras have ≤100
  lifetime trades (0.027% of volume) and 73% have ≤1,000 (0.295%). [PA][KBT]
- Instrument mix of unknown eras: probable operating companies are 64% of eras but 95.4% of
  volume; preferreds/warrants/units/rights together are ~27% of eras yet under 1% of volume;
  funds/trusts are 6.8% of eras and 3.2% of volume. Volume-weighted resolution is therefore
  almost entirely an operating-company problem; derivative/fund evidence paths serve the
  long tail only. [KBT][CA]
- Top-of-cohort manual classification review (agreed with user): at least 8 of the top 40
  unknown eras are symbol renames whose era boundaries align to the day — FB→META
  (2022-06-08/09), SQ→XYZ (2025-01-17), GOLD→B (2025-05-08), SWN→EXE (2024-10-01),
  GPS→GAP (2024-08-21), FISV→FI (2023-06-06), NYCB→FLG (2024-10-25), COG→CTRA
  (2021-10-04). VXX is misclassified as `probable_operating_company` (it is an ETN).
  Agreed next build: a symbol-change candidate lane pairing an era `last_day` with another
  era `first_day` within a few trading days, emitting review-only candidates; and a manual
  review sprint over the top 200 unknown eras by volume. [KBT][CA][CDiP]

- Historical pre-quarantine V2 milestone: the original `26,184`-era cohort applied 32
  verified facts before the SEC EFTS circuit breaker. These counts were superseded by the
  quarantined-era remigration and are retained here only as run history. [CA][REH][PA][KBT]
- Independent queues generated for identity, event, instrument, observation, and research
  action. All `5,694` legacy closures remain outside research action without being promoted to
  identity or event proof; local reconciliation formed 128 derivative parent/action groups and
  found no continuity propagation that passed every entity/instrument conflict gate. [KBT][REH]
- Dry-run/apply idempotency verified after the live stage: unchanged rerun issued zero new
  requests, request metrics stayed at `7,033` source requests and `10` cache hits, and
  decision facts remained one row per review era. Full repository tests pass. [RM][REH][CDiP]
- The former V2 checkpoint is historical. Current work resumes only through a V3 dry run;
  V2 attempts remain versioned in the registry and cannot suppress V3 evidence evaluation.
  [SFT][KBT][RM]

- Standalone IEX parser parity benchmark harness landed under `utils/`. `[CA][PA]`
- Canonical TOPS normalization adapters landed for the benchmark path. `[CA][REH]`
- Focused benchmark, HIST index, and bounded backfill tests landed under `tests/`. `[REH]`
- Backfill utility landed for `hq-4/IEXTools` with bounded local staging and NAS publish. `[RM][PA]`
- Backfill is currently blocked by parser robustness on some 2025-2026 days. `[REH]`
- Runner hardening landed: isolated unknown message types are now quarantined and logged to a JSONL artifact instead of failing the day immediately. `[REH]`
- Threshold-based failure now exists for total and consecutive unknown messages so extreme framing loss still fails, but defaults now tolerate forward-compatible unknown-message bursts observed on `20250815`. `[REH][PA]`
- Added `utils/legacy/debug_iextools_day.py` to isolate IEXTools parse-only and normalize-only behavior without Parquet writes. `[CA][REH][PA]`
- `20250815` RCA: the early exit `139` did not reproduce in parse-only or normalize-only probes over the first 10M messages; the deterministic blocker is an unknown `0x28` message burst near 107M messages. The current IEX TOPS spec allows unknown future message types, so the runner now quarantines larger bursts before aborting. `[REH][KBT]`
- Backfill summary/report generation landed with retry-only failed-day lists, remaining missing-day lists, and resume checkpoint derivation from NAS state plus results logs. `[CDiP][REH]`
- Backfill recovery hardening landed: gzip corruption and negative-length parser failures now trigger fresh HIST URL refresh, scratch cleanup, redownload, and bounded per-day retry instead of immediate terminal failure. `[REH][RM][PA]`
- Backfill scratch hardening landed: default unknown-message thresholds now match the runner, native crashes are retryable, terminal failures delete failed gz/parquet scratch by default, and `--keep-failed-gz` preserves a raw input only when needed for RCA. `[REH][RM][PA]`
- Runner transport hardening landed: pcap-ng captures are converted to UDP payload streams before `IEXTools` parsing, and zero-message parses now fail explicitly instead of surfacing later as missing parquet publish errors. `[CA][REH][PA]`
- 2017 TOPS1.5 RCA and fix landed: classic pcap inputs are now extracted to UDP payload streams, TOPS 1.5 protocol IDs are recognized, and the runner passes `tops_version=1.5` to `IEXTools`. Validation on `20170103` succeeded with `19,736,841` parsed messages. `[REH][CA][PA][KBT]`
- Backfill HIST refresh race fix landed: worker threads now serialize shared HIST index refreshes and `download_hist_index()` writes through an atomic temp-file replace, preventing partial JSON reads during parallel runs. `[REH][RM][PA]`
- TOPS1.5 price-column regression found and fixed in the hq-4 adapter: IEXTools stores derived float prices in slot attributes that `dataclasses.asdict()` does not include, so published hq-4 backfill outputs before this fix may have null `price`, `bid_price`, and `ask_price` despite populated integer price fields. Streaming repair utility landed to audit first and then fill lossless float prices from integer columns with atomic Parquet replacement. `[REH][KBT][PA][RM]`
- 2017 repair sequence: audit published days with `utils/repair_iextools_price_columns.py`, apply repairs only to affected days, then resume/retry missing or `parser_short_buffer` days with the patched adapter. `[REH][RM][CDiP]`
- 2017 post-run RCA landed: November failures came from selecting tiny TOPS 1.5 HIST placeholders over full TOPS 1.6 files, and early-year short-buffer failures came from hq-4's incorrect TOPS 1.5 TradeBreak body format. Record selection now prefers the largest TOPS file, the runner patches hq-4 TradeBreak decoding, and real validation on `20170109` succeeded with `16,704,442` messages. `[REH][KBT][PA]`
- 2017 final retry RCA landed: the remaining 7 TOPS1.6 days failed on hq-4 `TradeBreak.sale_flags` arriving as a one-byte `bytes` value while the canonical decoder expected an integer. `decode_sale_flags()` now accepts both bytes and ints. `[REH][KBT]`
- Symbol stability audit utility landed for TOPS ticker-era continuity checks before long-window analysis. It flags stable, IPO/new-listing, delisted/acquired, intermittent/reused, and partial-window candidates from observed Parquet symbols. `[CA][KBT][PA]`
- Symbol-era derivation landed: the audit now emits `symbol_eras.parquet`, `symbol_eras.csv`, and `symbol_eras.jsonl`, splitting tickers at major observation gaps and marking whether an era is a `long_window_candidate` or point-in-time only. `[CA][KBT][PA]`
- Daily confirmed-trade OHLCV materializer landed for backtest prep. It excludes QuoteUpdate data and writes resumable day-partitioned bars keyed by `symbol_era_id`. `[CA][PA][RM]`
- Daily trade-bar RCA found seven latent main-Parquet column-page corruptions that require raw-day regeneration before full coverage: `20190916`, `20211228`, `20220209`, `20230123`, `20230127`, `20230620`, and `20230719`. The Parquet footers and symbol/timestamp/type columns are readable, but one row group per file fails on `price_int` or `size` with `Invalid thrift: protocol error`, explaining why symbol-stability scans passed while OHLCV failed. `[REH][KBT]`
- Daily trade-bar coverage is complete across `2409` files after regenerating the seven latent corrupt main Parquet days. `20190330` is intentionally empty because it was a Saturday source file with no confirmed `TradeReport` rows. `[REH][PA][KBT]`
- Stable long-window ticker-era universe landed under `reports/stable-long-window-universe`, with liquidity tiers derived from confirmed-trade median daily notional and trade-day coverage. `[CA][PA][KBT]`
- Stable long-window quality report landed under `reports/stable-long-window-quality`, flagging invalid OHLC rows, nonpositive/near-zero prices, extreme raw returns, and volume/notional outliers before backtest panel construction. `[REH][PA][KBT]`
- IEX entity snapshot diff and enrichment landed for local `iex_entities/` snapshots. The enrichment writes current listing evidence under `reports/iex-entity-enrichment` and joins it to both `symbol_eras.parquet` and the stable long-window universe without committing the raw snapshot directory. `[CA][KBT][PA][CDiP]`
- Stable daily research panel landed at `/media/tn/pq/derived/stable-daily-panel/stable_daily_panel.parquet`, joining confirmed-trade OHLCV, stable universe metadata, IEX entity evidence, and quality flags for `6,656,475` rows across `2,874` stable ticker eras. `[CA][PA][KBT][CDiP]`
- Stable daily panel validation landed under `reports/stable-daily-panel-validation` and passed with `0` hard failures across duplicate keys, critical nulls, OHLC invariants, nonpositive metrics, timestamp order, and quality-flag source parity. `[REH][PA][CDiP]`
- Stable returns table landed at `/media/tn/pq/derived/stable-returns/stable_returns.parquet`, deriving raw/log close-to-close returns and clean-return flags from the validated panel. It contains `6,653,601` non-null return observations and `6,561,194` clean return observations. `[CA][PA][KBT][CDiP]`
- `potential_corporate_action` now flags large raw close-to-close jumps in the stable returns table for later split/dividend triage instead of filtering them out. `[REH][PA][CDiP]`
- Symbol stability audit now skips and reports unreadable Parquet days instead of aborting the full report. `[REH][KBT]`
- OpenFIGI enrichment utility landed for cached, rate-limited current FIGI metadata triage over symbol-stability rows. It flags multiple matches, ticker mismatches, unresolved symbols, and stable candidates with matches, but does not replace a licensed historical security master. `[CA][IV][REH][SFT][PA]`
- SEC no-key ticker/CIK enrichment landed under `reports/sec-ticker-cik`, matching `10,262` symbol eras to a single current CIK, flagging `3` multiple current matches, and leaving `27,163` unmatched/current-unproven. `[CA][REH][PA][KBT][CDiP]`
- Dead ticker review queue landed under `reports/dead-ticker-review`, separating `26,184` non-stable ticker eras by current SEC/IEX evidence, manual historical overrides, and heuristic instrument hints. `18,430` eras remain `historical_identity_unresolved`; `X#001`, `TWTR#001`, `ATVI#001`, and `PXD#001` are seeded as `manual_verified_historical_identity`. `[CA][REH][PA][KBT][CDiP]`
- Dead ticker instrument heuristic audit added under `reports/dead-ticker-review`, preserving legacy `instrument_hint` while adding `instrument_type` and `instrument_reason` for preferreds, warrants, units, rights, share classes, funds/trusts, operating companies, and ambiguous patterns. `[CA][CSD][PA][KBT][CDiP]`
- Dead ticker research routing added to review, priority, and manual template outputs via `research_route`, `recommended_evidence`, and `routing_reason`, separating operating-company SEC/event work from fund/trust, preferred, security-action, share-class, and manual syntax routes. `[CA][CSD][KBT][CDiP]`
- Unresolved dead ticker priority queue landed under `reports/dead-ticker-review`, ranking `18,430` unresolved eras by `probable_operating_company` instrument type when present, delisted/acquired classification, and descending trade rows. The refreshed queue has `12,567` probable operating-company unresolved rows, and the default top-100 batch remains all probable-operating delisted/acquired rows. `[CA][PA][KBT][CDiP]`
- Dead ticker resolution workflow landed with a fillable top-priority research template and an EDGAR lead lookup helper that requires a custom SEC User-Agent before network access. `[CA][IV][REH][SFT][CDiP]`
- Manual override importer landed to dry-run and append only verified template rows while rejecting missing source evidence and duplicate `symbol_era_id` values. `[CA][IV][REH][SFT][CDiP]`
- EDGAR full-text fallback search landed for dead ticker batches where the current SEC ticker directory returns no CIK matches. Results are treated as noisy manual-review leads, not identity proof. `[CA][IV][REH][KBT][CDiP]`
- EDGAR full-text request hardening landed: the helper now mirrors SEC search-page query params, avoids unsupported `size`, defaults to narrow event-term passes without `forms`, keeps `--use-form-filter` as an opt-in probe mode, retries transient 5xx/transport failures, falls back without form filters when SEC EFTS rejects opt-in form-filtered searches, and records exhausted request failures as warning-level `search_error` rows instead of tracebacks. `[REH][PA][KBT][CDiP]`
- EDGAR full-text logging now starts with a fresh `edgar_full_text_search.jsonl` per run unless `--append-log` is explicitly requested, preventing old failed attempts from being misread as current errors. `[REH][KBT][CDiP]`
- EDGAR full-text SEC request fallback now advances across less brittle variants when EFTS 500s on ticker/date searches: primary, without forms, without dates, then ticker text in `q` without `entityName`. `[REH][PA][KBT][CDiP]`
- EDGAR full-text probe validation succeeded on the full top-100 dead-ticker template after adding quiet retry logging and a `SYMBOL AND query` fallback; isolated run exited `0` with `hit=5124`, `no_hits=40`, and no `search_error` rows. `[REH][PA][KBT]`
- EDGAR full-text alias fallback landed with an auditable alias CSV under `data/manual_overrides/`. Re-running the top-100 template resolved prior false no-hits like `XLNX` via `Xilinx AND merger`; latest runs produced merger `hit=8384` and acquisition `hit=8706`, with all 100 target symbols covered in both passes. `[REH][KBT][PA][CDiP]`
- EDGAR full-text triage reducer landed to rank noisy SEC hit rows into compact per-symbol review leads. The merger pass reduced `8,384` raw rows to `479` top-N triage rows across 100 symbols (`234` high, `175` medium, `70` manual-review rows); top-ranked symbols split `55` high, `29` medium, and `16` manual-review leads. The acquisition pass reduced `8,706` raw rows to `481` top-N triage rows (`166` high, `251` medium, `64` manual-review rows). `[CA][CSD][PA][KBT][CDiP]`
- SEC override candidate builder landed to convert high-confidence top-ranked triage rows into review-ready candidate templates without importing them as verified evidence. The merger candidate file has `55` rows and the acquisition candidate file has `47`; dry-run imports report `0` verified rows because candidates stay at `research_status=candidate_needs_review` until manual filing review completes. `[CA][IV][REH][KBT][CDiP]`
- SEC override candidate verifier landed to fetch candidate SEC filing pages with a required SEC User-Agent and score issuer, symbol, event, completion, delisting, and going-private-form evidence into strong/moderate/weak review buckets. It writes review triage only and does not mark candidates verified. `[CA][IV][REH][SFT][PA][KBT][CDiP]`
- SEC verified review batch builder landed. The latest verifier pass over `55` merger candidates produced `31` strong, `21` moderate, and `3` weak review candidates with no fetch errors or header/exhibit document selections; the 31 user-confirmed strong rows were imported into `data/manual_overrides/historical_ticker_identities.csv`, raising manual verified eras from `4` to `35` and reducing unresolved eras to `18,399`. `[CA][IV][REH][KBT][CDiP]`
- Dead ticker resolution ledger workflow landed to split the remaining `18,399` eras into route-specific lanes and track terminal workflow dispositions separately from verified historical identity overrides. New utilities build lane profiles, parent/root security disposition candidates, and dry-run/apply imports into `data/manual_overrides/ticker_era_resolution_ledger.csv`. `[CA][IV][REH][PA][KBT][CDiP]`
- Operating terminal-event workflow hardened with strict SEC date-bound fallback, terminal-window batch generation around `last_day`, and strict terminal review post-processing. This prevents reused multi-year ticker eras from matching old non-terminal S-4/proxy filings and only auto-verifies terminal-close-quality evidence. `[REH][CA][PA][KBT][CDiP]`
- Close-date evidence second pass landed for strong operating-terminal rows that missed the strict terminal-form gate. It only auto-verifies strong `8-K`/`425` evidence within five calendar days of `original_last_day` with issuer, event, and completion/delisting language; six additional rows were imported, raising manual verified eras to `51` and reducing unresolved priority eras to `16,605`. `[REH][CA][PA][KBT][CDiP]`
- SEC terminal text evidence extraction landed for high-impact operating terminal candidates. It fetches exact verifier document URLs first, falls back to archive resolution only when needed, persists bounded snippets/dates instead of full filing text, and emits review plus auto-ready CSVs without importing anything automatically. `[REH][CA][PA][KBT][CDiP]`
- CIK-based SEC terminal follow-up workflow landed for questionable terminal-text rows. It queries SEC submissions, fetches candidate terminal filings around `original_last_day`, rescans bounded snippets for explicit terminal dates, and writes review plus auto-ready outputs without import side effects. `[REH][CA][PA][KBT][CDiP]`
- End-to-end SEC terminal batch runner landed to replace one-off command loops. It processes top-N unresolved terminal rows through SEC search, triage, verifier, strict/close/text/follow-up evidence passes, and dry-run import candidate generation in one command. `[REH][CA][PA][KBT][CDiP]`
- Iterative SEC terminal resolution runner landed. It slices the unresolved priority queue, skips already-attempted rows within a run, repeatedly invokes the full SEC terminal batch, optionally applies conservative imports, and regenerates queues after successful imports. `[REH][CA][PA][KBT][CDiP]`
- Iterative SEC operating-lifecycle resolution runner landed for the remaining lifecycle lane after terminal yield decays. It emits first-day and last-day SEC search windows, builds lifecycle candidates, fetches exact filing text through the verifier path, scores bounded snippets with anchor-specific date/ticker gates, and dry-runs or applies only conservative auto-ready manual override rows. `[REH][CA][PA][KBT][CDiP]`
- CIK-based SEC lifecycle follow-up landed. The lifecycle runner now rescans candidate filings from SEC submissions around each row's first-day or last-day anchor, writes direct and follow-up review/auto-ready outputs, and imports only the combined conservative auto-ready candidate file. `[REH][CA][PA][KBT][CDiP]`
- HIST TOPS day coverage is now complete through `20260622`. `[REH][CDiP][KBT]`
- Unreadable published main Parquet repair is complete for the nine archive-quality failures surfaced by the symbol-stability scan: `20180717`, `20201214`, `20210720`, `20210908`, `20220531`, `20230105`, `20240826`, `20250310`, and `20260519`. Each day was regenerated through the explicit one-day-at-a-time repair mode and atomically replaced after local verification. `[REH][RM][CDiP]`
- Direct NAS validation after repair succeeded for all nine main files, including full row-count scans. The largest repaired days were `20250310` with `8,563,250` main rows and `327,397,099` quote rows, and `20260519` with `9,343,523` main rows and `405,703,062` quote rows. `[REH][PA][KBT]`
- Impact-weighted dead ticker resolution workplan landed under `reports/dead-ticker-review/resolution-workplan`, routing `16,605` unresolved eras into high-impact operating, operating lifecycle, derivative/parent, low-materiality bulk disposition, and manual hold buckets. Low-materiality candidates are generated for dry-run ledger review only; the latest run emitted `3,916` candidates and did not mutate the ledger. `[CA][REH][PA][KBT][CDiP]`
- Identity-first high-impact SEC resolution implementation landed with cache-first filer parsing, unique date-scoped CIK gates, historical submissions shards, same-CIK terminal and symbol-change scorers, bounded retries/circuit breaking, resumable row state, idempotent import candidates, and one-command dry-run/apply behavior. No live SEC run or override mutation was performed during implementation. `[CA][IV][REH][RM][SFT][PA][KBT][CDiP]`
- Identity-first SEC runner progress logging now emits structured startup, batch, row, retry, circuit-breaker, output, and import-step events to the existing Rich console plus JSONL sink; the state file remains the source of truth for already-running pre-patch processes. `[REH][KBT][CDiP]`
- Workplan automation reporting now distinguishes `unattempted`, `retryable`, `completed`, and `automation_exhausted` from historical resolution status. Derivative evidence gates now reject parent syntax alone and route verified instrument actions to the resolution ledger. `[CA][REH][KBT][CDiP]`
- Next operational step (completed 2026-07-19 via identity-first rounds 1–3; see the 2026-12-23 entry): run the identity-first command against the complete 1,992-row high-impact input with an approved SEC User-Agent, review dry-run candidates, then rerun with `--apply-import` if the audit outputs reconcile. `[RM][SFT][KBT]`
- Remaining follow-up: replace brittle byte-stream header scanning with a transport-aware parser that distinguishes unknown-but-well-framed messages from framing loss. `[CA][REH][AS]`
- Symbol-change (rename) candidate lane landed as the first Pareto top-2200 attack. Raw boundary pairing yields 4.6M pairs; a mutual-heaviest-volume rule collapses them to 334 review-only candidates ranked by recaptured volume, recovering all 8 seed renames at ranks 1-47. Key negative finding: IEX/SEC enrichment hints are per-symbol-latest, so dead eras carry null or smeared-modern issuer data and cannot gate rename candidates; both enrichment tables were regenerated against the quarantined era build. `[CA][IV][REH][KBT][CDiP]`
- Full daily-bars rebuild complete on the quarantined corpus: 2,389/2,393 days, 6.59B trades, 154 TradeBreak rows applied, zero unmatched. Four source days are corrupt on the NAS (`20201027`, `20220628`, `20240405`, `20240515` — thrift/snappy errors) and need PCAP repair before their bars can build. `[REH][PA][KBT]`
- V2 resolution store remigrated onto the quarantined era build. A derived era-id remap artifact (22,724 unchanged / 1,738 id-shift / 615 last-day-shift / 321 first-day-shift / 786 vanished) now translates legacy overrides, ledger, identity holds, and workplan attempts at read time; uncovered ids are dropped (not passed through) after 432 same-symbol collision misattachments were found and fixed. Cohort is now 25,622 eras; all 364 verified identities, 127 verified events, 237 leads, and 454 holds carried with zero loss; 448 weekend micro-era closures retired. Priority queue rebuilt (top 2,500). `[CA][IV][REH][KBT][CDiP]`
- Corrupt TOPS day repair complete: `20201027`, `20220628`, `20240405`, and `20240515` were regenerated from IEX HIST PCAPs through the explicit `--days ... --replace-existing` repair mode after clearing a broken cached IEXTools checkout in `/tmp` (missing `.git` and package files caused `cannot import name 'Parser'`). All four main files verified with full row-count scans; the four stale June-25 bar outputs (old era ids, no TradeBreak anti-join) were force-rebuilt one day at a time. Bars coverage is now 2,393/2,393 days with zero failed days; all 33k repaired-day bars join the current era build with zero null era ids, confirming the corrupt days never affected era boundaries. Root cause for the stale-summary trap: source-corrupt days fail before writing, leaving previous bar files in place, so incremental runs skip them. `[REH][RM][PA][KBT]`
