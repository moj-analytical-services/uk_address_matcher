# Release validation: `v2.0.0.dev4`

Postcode conditions: supplied and postcode-less. Overall status:
`completed`.

Target release: **`v2.0.0.dev4`**. Installed/source software version:
**`2.0.0.dev3`**.

## Medium Preparation

73,058,999 canonical rows; E2E runtime **641.776 seconds**.

Sampled peak RSS **16.252 GB**; sampled peak allocated spill
**42.823 GB**; final spill **0.000 GB**.

### Preparation Stages

| Stage | Runtime (s) |
|---|---:|
| Stage breakdown | Unavailable |
| Overall full-canonical preparation | 641.776 |

## Medium Balanced Resource Usage

| Mode | Dataset | Runtime (s) | Peak RSS (GB) | Peak spill (GB) |
|---|---|---:|---:|---:|
| Supplied postcodes | Pooled councils (filtered) | 90.245 | 18.214 | 3.789 |
| Supplied postcodes | Pooled councils (unfiltered) | 90.220 | 13.304 | 0.000 |
| Supplied postcodes | Hackney | 40.475 | 7.640 | 0.000 |
| Supplied postcodes | Rhondda Cynon Taf | 33.361 | 7.554 | 0.000 |
| Supplied postcodes | Aberdeenshire | 22.740 | 7.147 | 0.000 |
| Supplied postcodes | Mid Sussex | 9.644 | 6.012 | 0.000 |
| Supplied postcodes | Gwynedd | 23.227 | 6.918 | 0.000 |
| Postcode-less | Pooled councils (filtered) | 90.005 | 17.585 | 1.316 |
| Postcode-less | Pooled councils (unfiltered) | 102.114 | 18.205 | 2.947 |
| Postcode-less | Hackney | 25.760 | 7.380 | 0.000 |
| Postcode-less | Rhondda Cynon Taf | 38.463 | 7.414 | 0.000 |
| Postcode-less | Aberdeenshire | 23.158 | 7.907 | 0.000 |
| Postcode-less | Mid Sussex | 9.091 | 5.944 | 0.000 |
| Postcode-less | Gwynedd | 17.956 | 7.008 | 0.000 |

All monitored jobs finished with zero spill remaining.

## Medium Balanced: Supplied Postcodes

### Matching Summary At MW 10

| Dataset | Eligible | Runtime (s) | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Pooled councils (filtered) | 347,343 | 90.245 | 99.57% | 98.99% | 99.28% | 343,823 | 1,474 | 2,046 |
| Pooled councils (unfiltered) | 348,199 | 90.220 | 99.16% | 98.58% | 98.87% | 343,251 | 2,925 | 2,023 |
| Hackney | 113,773 | 40.475 | 99.78% | 99.61% | 99.69% | 113,329 | 250 | 194 |
| Rhondda Cynon Taf | 111,241 | 33.361 | 99.50% | 98.74% | 99.12% | 109,836 | 550 | 855 |
| Aberdeenshire | 122,259 | 22.740 | 99.46% | 98.83% | 99.14% | 120,823 | 661 | 775 |
| Mid Sussex | 3,701 | 9.644 | 96.80% | 91.49% | 94.07% | 3,386 | 112 | 203 |
| Gwynedd | 62,408 | 23.227 | 98.53% | 96.45% | 97.48% | 60,192 | 901 | 1,315 |

### MW 10, 20 And 30 Results

#### Pooled councils (filtered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.57% | 98.99% | 99.28% | 343,823 | 1,474 | 2,046 |
| 20 | 99.68% | 98.08% | 98.87% | 340,661 | 1,104 | 5,578 |
| 30 | 99.80% | 94.25% | 96.95% | 327,385 | 668 | 19,290 |

#### Pooled councils (unfiltered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.16% | 98.58% | 98.87% | 343,251 | 2,925 | 2,023 |
| 20 | 99.35% | 97.60% | 98.47% | 339,846 | 2,236 | 6,117 |
| 30 | 99.57% | 93.55% | 96.46% | 325,724 | 1,410 | 21,065 |

#### Hackney

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.78% | 99.61% | 99.69% | 113,329 | 250 | 194 |
| 20 | 99.86% | 99.23% | 99.54% | 112,897 | 158 | 718 |
| 30 | 99.93% | 94.63% | 97.21% | 107,661 | 78 | 6,034 |

#### Rhondda Cynon Taf

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.50% | 98.74% | 99.12% | 109,836 | 550 | 855 |
| 20 | 99.63% | 97.46% | 98.53% | 108,421 | 404 | 2,416 |
| 30 | 99.75% | 93.91% | 96.74% | 104,471 | 266 | 6,504 |

#### Aberdeenshire

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.46% | 98.83% | 99.14% | 120,823 | 661 | 775 |
| 20 | 99.58% | 97.98% | 98.77% | 119,784 | 504 | 1,971 |
| 30 | 99.72% | 95.03% | 97.32% | 116,184 | 324 | 5,751 |

#### Mid Sussex

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 96.80% | 91.49% | 94.07% | 3,386 | 112 | 203 |
| 20 | 97.49% | 88.06% | 92.53% | 3,259 | 84 | 358 |
| 30 | 98.50% | 78.06% | 87.10% | 2,889 | 44 | 768 |

#### Gwynedd

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 98.53% | 96.45% | 97.48% | 60,192 | 901 | 1,315 |
| 20 | 98.84% | 94.54% | 96.64% | 58,999 | 694 | 2,715 |
| 30 | 99.16% | 88.50% | 93.53% | 55,229 | 468 | 6,711 |

## Medium Balanced: Postcode-less Inputs

### Matching Summary At MW 10

| Dataset | Eligible | Runtime (s) | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Pooled councils (filtered) | 347,343 | 90.005 | 97.36% | 85.84% | 91.23% | 298,144 | 8,090 | 41,109 |
| Pooled councils (unfiltered) | 348,199 | 102.114 | 97.18% | 85.20% | 90.80% | 296,679 | 8,610 | 42,910 |
| Hackney | 113,773 | 25.760 | 99.62% | 90.88% | 95.05% | 103,399 | 390 | 9,984 |
| Rhondda Cynon Taf | 111,241 | 38.463 | 98.15% | 85.43% | 91.35% | 95,028 | 1,794 | 14,419 |
| Aberdeenshire | 122,259 | 23.158 | 99.47% | 89.83% | 94.41% | 109,825 | 582 | 11,852 |
| Mid Sussex | 3,701 | 9.091 | 97.38% | 82.30% | 89.21% | 3,046 | 82 | 573 |
| Gwynedd | 62,408 | 17.956 | 98.44% | 80.82% | 88.77% | 50,441 | 800 | 11,167 |

### MW 10, 20 And 30 Results

#### Pooled councils (filtered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 97.36% | 85.84% | 91.23% | 298,144 | 8,090 | 41,109 |
| 20 | 99.19% | 72.62% | 83.85% | 252,237 | 2,051 | 93,055 |
| 30 | 99.75% | 34.97% | 51.79% | 121,483 | 309 | 225,551 |

#### Pooled councils (unfiltered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 97.18% | 85.20% | 90.80% | 296,679 | 8,610 | 42,910 |
| 20 | 99.08% | 70.71% | 82.52% | 246,199 | 2,288 | 99,712 |
| 30 | 99.67% | 32.49% | 49.00% | 113,121 | 369 | 234,709 |

#### Hackney

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.62% | 90.88% | 95.05% | 103,399 | 390 | 9,984 |
| 20 | 99.87% | 75.85% | 86.22% | 86,296 | 113 | 27,364 |
| 30 | 99.94% | 37.70% | 54.75% | 42,891 | 25 | 70,857 |

#### Rhondda Cynon Taf

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 98.15% | 85.43% | 91.35% | 95,028 | 1,794 | 14,419 |
| 20 | 99.14% | 72.78% | 83.94% | 80,965 | 702 | 29,574 |
| 30 | 99.63% | 28.61% | 44.45% | 31,822 | 117 | 79,302 |

#### Aberdeenshire

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.47% | 89.83% | 94.41% | 109,825 | 582 | 11,852 |
| 20 | 99.82% | 79.07% | 88.24% | 96,665 | 176 | 25,418 |
| 30 | 99.84% | 35.78% | 52.69% | 43,750 | 71 | 78,438 |

#### Mid Sussex

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 97.38% | 82.30% | 89.21% | 3,046 | 82 | 573 |
| 20 | 98.52% | 62.90% | 76.78% | 2,328 | 35 | 1,338 |
| 30 | 99.33% | 31.83% | 48.21% | 1,178 | 8 | 2,515 |

#### Gwynedd

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 98.44% | 80.82% | 88.77% | 50,441 | 800 | 11,167 |
| 20 | 99.25% | 59.89% | 74.71% | 37,378 | 281 | 24,749 |
| 30 | 99.37% | 19.88% | 33.14% | 12,409 | 79 | 49,920 |

## Medium Pooled Councils With Precision Acceptance

| Postcode condition | Pooled view | Eligible | Runtime (s) | Peak RSS (GB) | Peak spill (GB) |
|---|---|---:|---:|---:|---:|
| Supplied | Restricted | 347,343 | 91.298 | 18.946 | 3.545 |
| Supplied | Unrestricted | 348,199 | 91.178 | 13.416 | 0.000 |
| Postcode-less | Restricted | 347,343 | 95.746 | 18.421 | 1.504 |
| Postcode-less | Unrestricted | 348,199 | 107.712 | 17.594 | 2.838 |

| Postcode condition | Pooled view | MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Supplied | Restricted | 10 | 99.77% | 97.79% | 98.77% | 339,658 | 780 | 6,905 |
| Supplied | Restricted | 20 | 99.78% | 97.30% | 98.53% | 337,968 | 734 | 8,641 |
| Supplied | Restricted | 30 | 99.82% | 94.07% | 96.86% | 326,758 | 590 | 19,995 |
| Supplied | Unrestricted | 10 | 99.50% | 96.73% | 98.10% | 336,804 | 1,681 | 9,714 |
| Supplied | Unrestricted | 20 | 99.54% | 96.19% | 97.84% | 334,933 | 1,541 | 11,725 |
| Supplied | Unrestricted | 30 | 99.62% | 93.33% | 96.37% | 324,969 | 1,228 | 22,002 |
| Postcode-less | Restricted | 10 | 98.94% | 78.03% | 87.25% | 271,025 | 2,892 | 73,426 |
| Postcode-less | Restricted | 20 | 99.54% | 68.56% | 81.19% | 238,130 | 1,110 | 108,103 |
| Postcode-less | Restricted | 30 | 99.76% | 34.68% | 51.47% | 120,457 | 292 | 226,594 |
| Postcode-less | Unrestricted | 10 | 98.80% | 77.27% | 86.72% | 269,054 | 3,259 | 75,886 |
| Postcode-less | Unrestricted | 20 | 99.42% | 66.67% | 79.82% | 232,144 | 1,351 | 114,704 |
| Postcode-less | Unrestricted | 30 | 99.70% | 32.19% | 48.67% | 112,088 | 334 | 235,777 |

## High Preparation

73,058,999 canonical rows; E2E runtime **638.445 seconds**.

Sampled peak RSS **17.194 GB**; sampled peak allocated spill
**41.015 GB**; final spill **0.000 GB**.

### Preparation Stages

| Stage | Runtime (s) |
|---|---:|
| Stage breakdown | Unavailable |
| Overall full-canonical preparation | 638.445 |

## High Balanced Resource Usage

| Mode | Dataset | Runtime (s) | Peak RSS (GB) | Peak spill (GB) |
|---|---|---:|---:|---:|
| Supplied postcodes | Pooled councils (filtered) | 101.231 | 18.507 | 3.747 |
| Supplied postcodes | Pooled councils (unfiltered) | 94.768 | 14.113 | 0.000 |
| Supplied postcodes | Hackney | 41.032 | 7.682 | 0.000 |
| Supplied postcodes | Rhondda Cynon Taf | 33.577 | 7.571 | 0.000 |
| Supplied postcodes | Aberdeenshire | 22.993 | 7.151 | 0.000 |
| Supplied postcodes | Mid Sussex | 9.803 | 6.008 | 0.000 |
| Supplied postcodes | Gwynedd | 23.801 | 6.950 | 0.000 |
| Postcode-less | Pooled councils (filtered) | 94.894 | 17.644 | 1.398 |
| Postcode-less | Pooled councils (unfiltered) | 105.905 | 18.052 | 3.126 |
| Postcode-less | Hackney | 39.563 | 7.381 | 0.000 |
| Postcode-less | Rhondda Cynon Taf | 39.113 | 7.460 | 0.000 |
| Postcode-less | Aberdeenshire | 23.161 | 7.910 | 0.000 |
| Postcode-less | Mid Sussex | 9.197 | 5.955 | 0.000 |
| Postcode-less | Gwynedd | 25.057 | 6.925 | 0.000 |

All monitored jobs finished with zero spill remaining.

## High Balanced: Supplied Postcodes

### Matching Summary At MW 10

| Dataset | Eligible | Runtime (s) | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Pooled councils (filtered) | 347,343 | 101.231 | 99.57% | 98.98% | 99.28% | 343,801 | 1,469 | 2,073 |
| Pooled councils (unfiltered) | 348,199 | 94.768 | 99.16% | 98.57% | 98.87% | 343,235 | 2,916 | 2,048 |
| Hackney | 113,773 | 41.032 | 99.78% | 99.61% | 99.69% | 113,328 | 249 | 196 |
| Rhondda Cynon Taf | 111,241 | 33.577 | 99.50% | 98.72% | 99.11% | 109,821 | 547 | 873 |
| Aberdeenshire | 122,259 | 22.993 | 99.46% | 98.83% | 99.14% | 120,826 | 659 | 774 |
| Mid Sussex | 3,701 | 9.803 | 96.82% | 91.46% | 94.07% | 3,385 | 111 | 205 |
| Gwynedd | 62,408 | 23.801 | 98.53% | 96.49% | 97.50% | 60,215 | 900 | 1,293 |

### MW 10, 20 And 30 Results

#### Pooled councils (filtered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.57% | 98.98% | 99.28% | 343,801 | 1,469 | 2,073 |
| 20 | 99.68% | 98.04% | 98.85% | 340,547 | 1,094 | 5,702 |
| 30 | 99.80% | 94.19% | 96.91% | 327,152 | 660 | 19,531 |

#### Pooled councils (unfiltered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.16% | 98.57% | 98.87% | 343,235 | 2,916 | 2,048 |
| 20 | 99.35% | 97.58% | 98.45% | 339,759 | 2,226 | 6,214 |
| 30 | 99.57% | 93.46% | 96.42% | 325,418 | 1,397 | 21,384 |

#### Hackney

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.78% | 99.61% | 99.69% | 113,328 | 249 | 196 |
| 20 | 99.86% | 99.23% | 99.54% | 112,893 | 157 | 723 |
| 30 | 99.93% | 94.59% | 97.19% | 107,622 | 78 | 6,073 |

#### Rhondda Cynon Taf

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.50% | 98.72% | 99.11% | 109,821 | 547 | 873 |
| 20 | 99.63% | 97.40% | 98.50% | 108,345 | 401 | 2,495 |
| 30 | 99.75% | 93.82% | 96.69% | 104,364 | 259 | 6,618 |

#### Aberdeenshire

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.46% | 98.83% | 99.14% | 120,826 | 659 | 774 |
| 20 | 99.58% | 97.96% | 98.76% | 119,760 | 500 | 1,999 |
| 30 | 99.72% | 94.96% | 97.28% | 116,099 | 322 | 5,838 |

#### Mid Sussex

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 96.82% | 91.46% | 94.07% | 3,385 | 111 | 205 |
| 20 | 97.49% | 87.98% | 92.49% | 3,256 | 84 | 361 |
| 30 | 98.49% | 77.79% | 86.93% | 2,879 | 44 | 778 |

#### Gwynedd

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 98.53% | 96.49% | 97.50% | 60,215 | 900 | 1,293 |
| 20 | 98.84% | 94.48% | 96.61% | 58,963 | 693 | 2,752 |
| 30 | 99.16% | 88.28% | 93.40% | 55,092 | 465 | 6,851 |

## High Balanced: Postcode-less Inputs

### Matching Summary At MW 10

| Dataset | Eligible | Runtime (s) | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Pooled councils (filtered) | 347,343 | 94.894 | 97.42% | 87.92% | 92.42% | 305,374 | 8,095 | 33,874 |
| Pooled councils (unfiltered) | 348,199 | 105.905 | 97.22% | 87.20% | 91.94% | 303,643 | 8,680 | 35,876 |
| Hackney | 113,773 | 39.563 | 99.64% | 91.58% | 95.44% | 104,195 | 380 | 9,198 |
| Rhondda Cynon Taf | 111,241 | 39.113 | 98.61% | 90.67% | 94.48% | 100,867 | 1,420 | 8,954 |
| Aberdeenshire | 122,259 | 23.161 | 99.50% | 91.20% | 95.17% | 111,498 | 558 | 10,203 |
| Mid Sussex | 3,701 | 9.197 | 97.35% | 82.41% | 89.26% | 3,050 | 83 | 568 |
| Gwynedd | 62,408 | 25.057 | 98.37% | 81.49% | 89.14% | 50,859 | 845 | 10,704 |

### MW 10, 20 And 30 Results

#### Pooled councils (filtered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 97.42% | 87.92% | 92.42% | 305,374 | 8,095 | 33,874 |
| 20 | 99.23% | 74.00% | 84.78% | 257,042 | 1,992 | 88,309 |
| 30 | 99.75% | 35.50% | 52.37% | 123,316 | 304 | 223,723 |

#### Pooled councils (unfiltered)

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 97.22% | 87.20% | 91.94% | 303,643 | 8,680 | 35,876 |
| 20 | 99.10% | 71.90% | 83.34% | 250,352 | 2,268 | 95,579 |
| 30 | 99.68% | 32.84% | 49.40% | 114,347 | 372 | 233,480 |

#### Hackney

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.64% | 91.58% | 95.44% | 104,195 | 380 | 9,198 |
| 20 | 99.87% | 75.74% | 86.15% | 86,172 | 114 | 27,487 |
| 30 | 99.94% | 36.52% | 53.49% | 41,545 | 24 | 72,204 |

#### Rhondda Cynon Taf

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 98.61% | 90.67% | 94.48% | 100,867 | 1,420 | 8,954 |
| 20 | 99.34% | 76.13% | 86.20% | 84,686 | 565 | 25,990 |
| 30 | 99.67% | 28.08% | 43.82% | 31,236 | 103 | 79,902 |

#### Aberdeenshire

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 99.50% | 91.20% | 95.17% | 111,498 | 558 | 10,203 |
| 20 | 99.82% | 79.55% | 88.54% | 97,260 | 173 | 24,826 |
| 30 | 99.84% | 34.72% | 51.52% | 42,451 | 69 | 79,739 |

#### Mid Sussex

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 97.35% | 82.41% | 89.26% | 3,050 | 83 | 568 |
| 20 | 98.52% | 62.82% | 76.72% | 2,325 | 35 | 1,341 |
| 30 | 99.32% | 31.61% | 47.96% | 1,170 | 8 | 2,523 |

#### Gwynedd

| MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 98.37% | 81.49% | 89.14% | 50,859 | 845 | 10,704 |
| 20 | 99.17% | 59.40% | 74.30% | 37,068 | 309 | 25,031 |
| 30 | 99.37% | 19.47% | 32.57% | 12,153 | 77 | 50,178 |

## High Pooled Councils With Precision Acceptance

| Postcode condition | Pooled view | Eligible | Runtime (s) | Peak RSS (GB) | Peak spill (GB) |
|---|---|---:|---:|---:|---:|
| Supplied | Restricted | 347,343 | 91.543 | 18.569 | 3.750 |
| Supplied | Unrestricted | 348,199 | 89.942 | 14.069 | 0.000 |
| Postcode-less | Restricted | 347,343 | 105.139 | 17.380 | 1.384 |
| Postcode-less | Unrestricted | 348,199 | 111.947 | 18.164 | 3.073 |

| Postcode condition | Pooled view | MW | Precision | Recall | F1 | TP | FP | Unmatched |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Supplied | Restricted | 10 | 99.77% | 97.77% | 98.76% | 339,583 | 781 | 6,979 |
| Supplied | Restricted | 20 | 99.78% | 97.26% | 98.51% | 337,839 | 733 | 8,771 |
| Supplied | Restricted | 30 | 99.82% | 94.00% | 96.83% | 326,517 | 582 | 20,244 |
| Supplied | Unrestricted | 10 | 99.50% | 96.71% | 98.09% | 336,742 | 1,678 | 9,779 |
| Supplied | Unrestricted | 20 | 99.54% | 96.16% | 97.82% | 334,828 | 1,536 | 11,835 |
| Supplied | Unrestricted | 30 | 99.63% | 93.24% | 96.33% | 324,648 | 1,214 | 22,337 |
| Postcode-less | Restricted | 10 | 98.90% | 79.96% | 88.43% | 277,752 | 3,087 | 66,504 |
| Postcode-less | Restricted | 20 | 99.54% | 70.00% | 82.20% | 243,140 | 1,129 | 103,074 |
| Postcode-less | Restricted | 30 | 99.77% | 35.21% | 52.05% | 122,285 | 288 | 224,770 |
| Postcode-less | Unrestricted | 10 | 98.76% | 79.16% | 87.88% | 275,621 | 3,462 | 69,116 |
| Postcode-less | Unrestricted | 20 | 99.43% | 67.93% | 80.71% | 236,515 | 1,367 | 110,317 |
| Postcode-less | Unrestricted | 30 | 99.70% | 32.55% | 49.07% | 113,326 | 339 | 234,534 |

## Notes

- Independent full national Medium and High builds used ten cleaning chunks and a single canonical Parquet per bundle. No reliable per-stage preparation timings were collected.
- Both modes ran 14 Balanced and four pooled Precision jobs. Only rows with labels present in the matching canonical subset were eligible. The postcode-less condition is an artificial stress test using the same eligible cohorts.
- Preparation and job E2E timings include process setup and teardown. Matching runtime excludes accuracy reporting and persistence. RSS and allocated spill were sampled at one-second intervals.
- This anticipates v2.0.0.dev4; the selected pre-release source still installs as 2.0.0.dev3. No materially comparable persisted run was used to update performance documentation.

Link to [manifest.json](manifest.json).
