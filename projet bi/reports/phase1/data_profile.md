# Phase 1 - Profil du dataset (généré par scripts/phase1_data_understanding.py)

## Structure
- Fichiers Parquet : 10943
- Lignes : 4103703
- Équipements : 43
- Première fenêtre (UTC) : 2024-12-31 07:30:00
- Dernière fenêtre (UTC) : 2025-12-31 23:45:00

| column_name         | column_type              |
|:--------------------|:-------------------------|
| AssetId             | VARCHAR                  |
| Phase               | VARCHAR                  |
| window_start_utc    | TIMESTAMP                |
| DateKeyUtc          | INTEGER                  |
| TimeKeyUtc          | INTEGER                  |
| WindowStartLocal    | TIMESTAMP WITH TIME ZONE |
| HourLocal           | TINYINT                  |
| DateLocal           | DATE                     |
| Energy_kWh_15m      | DOUBLE                   |
| Demand_kW           | DOUBLE                   |
| AvgPower_kW_15m     | DOUBLE                   |
| Minutes             | DOUBLE                   |
| SecondsObserved     | DOUBLE                   |
| DataCoveragePct     | DOUBLE                   |
| IsReliableWindow    | INTEGER                  |
| SecondsReliable     | DOUBLE                   |
| ReliableCoveragePct | DOUBLE                   |
| asset_id            | VARCHAR                  |
| dt_utc              | DATE                     |

## Valeurs manquantes
|                 |      0 |
|:----------------|-------:|
| AvgPower_kW_15m | 234998 |

## Contrôles de qualité (0 attendu)
| contrôle                                               |   lignes en erreur |
|:-------------------------------------------------------|-------------------:|
| Doublons sur (AssetId, Phase, window_start_utc)        |                  0 |
| Phase hors {L1, L2, L3, ALL}                           |                  0 |
| Énergie négative                                       |                  0 |
| Demand_kW différent de 4 × Energy                      |                  0 |
| Secondes observées hors [0, 900]                       |                  0 |
| IsReliableWindow différent de (SecondsReliable >= 720) |                  0 |
| AvgPower NULL alors que SecondsReliable > 0            |                  0 |
| Équipement absent de AssetList                         |                  0 |
| Fenêtres où ALL ≠ L1 + L2 + L3 (énergie)               |                  0 |

## Par équipement (phase ALL) : fiabilité, énergie, présence de la phase L3
| AssetId   |   windows_all |   reliable_pct |   energy_kwh |   l3_windows |
|:----------|--------------:|---------------:|-------------:|-------------:|
| sb_c      |         23336 |          63.40 |        69.73 |        23336 |
| p_f       |         33562 |          70.64 |    111980.48 |        33562 |
| ahu_a     |         34522 |          91.98 |     55119.29 |         6628 |
| u_a       |         21164 |          95.87 |      1768.49 |        21164 |
| p_e       |         31348 |          95.89 |     54573.75 |        31348 |
| mi_b      |         23337 |          99.55 |       288.86 |        23337 |
| p_d       |         28642 |          99.79 |     49313.42 |        28642 |
| p_a       |         29379 |          99.80 |     26262.73 |        29379 |
| comp_a    |         21197 |          99.83 |     68391.80 |        21197 |
| p_l       |         26952 |          99.92 |     49369.87 |        26952 |
| p_n       |          1202 |          99.92 |        21.40 |         1202 |
| ex_b      |         33188 |          99.98 |    191770.61 |        33188 |
| pr_e      |          4067 |          99.98 |       793.73 |         4067 |
| p_b       |         33233 |          99.98 |     88014.42 |        33233 |
| p_m       |         26957 |          99.98 |     38213.72 |        26957 |
| sb_b      |         21095 |          99.99 |    122656.88 |        21095 |
| mix_d     |         34523 |          99.99 |      2990.05 |        34523 |
| ahu_c     |         34511 |          99.99 |      2350.43 |        34511 |
| p_k       |         33991 |          99.99 |    207444.54 |        33991 |
| u_d       |         34532 |          99.99 |       190.44 |        34532 |
| p_h       |         29390 |          99.99 |     20030.12 |        29390 |
| hp_a      |         23337 |          99.99 |        68.84 |        23337 |
| ahu_b     |         34529 |          99.99 |      8626.67 |        34529 |
| p_c       |         21302 |          99.99 |     23026.73 |        21302 |
| mix_a     |         34524 |          99.99 |     12030.91 |        34524 |
| u_e       |         34427 |          99.99 |     46266.83 |        34427 |
| mix_c     |         34524 |          99.99 |     13134.92 |        34524 |
| p_i       |         26956 |          99.99 |     52309.87 |        26956 |
| php_c     |         13092 |          99.99 |      9374.17 |        13092 |
| hp_b      |         23337 |          99.99 |        12.16 |        23337 |
| mh_a      |         34525 |          99.99 |     13809.11 |        34525 |
| mix_b     |         34523 |          99.99 |      7830.68 |         6628 |
| p_g       |         26931 |          99.99 |     43494.47 |        26931 |
| sb_a      |         21164 |         100.00 |    275460.93 |        21164 |
| u_b       |         21164 |         100.00 |     19435.23 |        21164 |
| mi_a      |         21162 |         100.00 |   1228639.05 |        21162 |
| comp_b    |         21164 |         100.00 |     76378.72 |        21164 |
| ex_a      |         21164 |         100.00 |     14558.35 |        21164 |
| p_j       |          1312 |         100.00 |       205.37 |         1312 |
| pr_f      |          3968 |         100.00 |      2080.77 |         3968 |
| u_c       |         21164 |         100.00 |     17847.57 |        21164 |
| php_j     |          1312 |         100.00 |         1.47 |         1312 |
| pr_k      |          4164 |         100.00 |      2363.63 |         4164 |

## Valeurs extrêmes (Tukey, Demand_kW > Q3 + 3 IQR)
| AssetId   |   extreme_windows |
|:----------|------------------:|
| mix_c     |              6699 |
| mh_a      |              5423 |
| p_b       |              4888 |
| u_d       |              4692 |
| mix_a     |              3759 |
| ahu_a     |              3695 |
| mix_b     |              3518 |
| mix_d     |              1763 |
| hp_b      |              1316 |
| pr_e      |               820 |
| sb_c      |               504 |
| hp_a      |               406 |
| mi_b      |               326 |
| u_a       |               293 |
| p_a       |                92 |

## Exploration
- Énergie phase ALL : 2,958,571.204 kWh ; somme de toutes les lignes : 5,917,142.409 kWh (ratio 2.000 : ALL = L1+L2+L3, il faut filtrer Phase = 'ALL')

| meter_role         |   assets |   energy_kwh |
|:-------------------|---------:|-------------:|
| end_use_load       |       38 |  1331455.755 |
| grid_import        |        1 |  1228639.046 |
| distribution_board |        3 |   398187.542 |
| pv_generation      |        1 |      288.862 |

![Énergie mensuelle](figures/01_monthly_energy.png)
![Profil horaire](figures/02_hourly_profile.png)