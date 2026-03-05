# Cleis Stress Test Report

**Generated**: 2026-03-03 19:01:51
**Workers per mode**: 8
**Duration per mode**: 60s
**Phase**: all

## Summary

| Mode | Total Ops | Errors | Rejections | Error % | Rejection % | Throughput (ops/s) | Data Written |
|------|-----------|--------|------------|---------|------------|-------------------|-------------|
| standalone | 182,762 | 170,463 | 169,793 | 93.27% | 92.9% | 3,042.0 | 8.80 GB |
| standalone-inline | 184,265 | 173,122 | 172,448 | 93.95% | 93.59% | 3,068.0 | 8.95 GB |
| standalone-channeled | 183,094 | 168,475 | 167,840 | 92.02% | 91.67% | 3,047.5 | 8.53 GB |
| swarm-async | 98,280 | 82,254 | 78,996 | 83.69% | 80.38% | 1,637.2 | 11.19 GB |
| swarm-strict | 101,708 | 92,437 | 89,244 | 90.88% | 87.75% | 1,690.3 | 11.18 GB |
| swarm-acid | 85,302 | 72,964 | 69,796 | 85.54% | 81.82% | 1,421.2 | 10.94 GB |

---
## standalone — ✅ PASS
*Single node, auto engine mode*

### Container Health

| Metric | Value |
|--------|-------|
| Status | running |
| Alive | Yes |
| OOM Killed | No |
| Exit Code | 0 |
| Restart Count | 0 |

### Operations Breakdown

| Operation | Count | p99 Latency (µs) | Max Latency (µs) |
|-----------|-------|------------------|------------------|
| AUTH | 445 | 606,070 | 606,070 |
| BATCH_MGET_100 | 188 | 78,673 | 78,673 |
| BATCH_MGET_200 | 152 | 122,695 | 122,695 |
| BATCH_MGET_50 | 158 | 31,591 | 31,591 |
| BATCH_MGET_500 | 336 | 204,320 | 204,320 |
| BATCH_MSET_100 | 192 | 53,119 | 53,119 |
| BATCH_MSET_200 | 157 | 81,646 | 81,646 |
| BATCH_MSET_50 | 162 | 18,392 | 18,392 |
| BATCH_MSET_500 | 347 | 207,326 | 207,326 |
| CLUSTER_INFO | 484 | 657,371 | 657,371 |
| CONN_CHURN | 284 | 33,262 | 33,262 |
| CONN_QUICK | 1,420 | 30,250 | 32,661 |
| DELETE | 429 | 513,474 | 513,474 |
| EXISTS | 445 | 82,700 | 82,700 |
| FLOOD_MSET | 1,647 | 16,464 | 34,122 |
| FLOOD_SET | 82,213 | 4,430 | 53,147 |
| GET | 950 | 76,115 | 658,175 |
| INFO | 452 | 1,268,360 | 1,268,360 |
| MGET | 453 | 600,178 | 600,178 |
| MSET | 423 | 656,162 | 656,162 |
| OOM_MSET_4MB | 103 | 29,392 | 29,392 |
| OOM_REJECTED_4MB | 697 | 0 | 0 |
| OOM_SET_16MB | 69 | 17,005 | 17,005 |
| OOM_SET_4MB | 1,007 | 161,155 | 257,535 |
| PING | 493 | 658,905 | 658,905 |
| QUERY | 430 | 487,881 | 487,881 |
| SERVER_CRASH | 16 | 0 | 0 |
| SERVER_OOM_KILL | 125 | 0 | 0 |
| SET | 1,360 | 596,494 | 633,129 |
| SUBSCRIBE | 461 | 648,728 | 648,728 |
| TXN_ABORT | 462 | 596,840 | 596,840 |
| TXN_BIG_WRITESET | 14,042 | 2,220 | 16,999 |
| TXN_COMMIT | 436 | 710,502 | 710,502 |
| TXN_CONFLICT | 14,089 | 2,672 | 17,098 |
| TXN_DELETE | 450 | 630,179 | 630,179 |
| TXN_RAPID_ABORT | 14,307 | 3,425 | 17,619 |
| TXN_RAPID_COMMIT | 14,364 | 2,239 | 13,384 |
| TXN_READ_HEAVY | 14,084 | 2,076 | 16,444 |
| TXN_TIMEOUT | 14,430 | 2,349 | 21,027 |

### Expected Errors (Normal Under Pressure)

| Error Type | Count |
|-----------|-------|
| ServerError | 169,793 |
| ConnectionAbortedError | 481 |
| ServerDied | 141 |
| SSLError | 32 |
| SSLEOFError | 16 |

### OOM Rejections (Healthy Behavior)

> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.

| Rejection Type | Count |
|---------------|-------|
| ServerError | 169,793 |

### Server Logs (tail)
```
72.18.0.1:33980
cleis-standalone-1  | [2m2026-03-03T23:52:40.700648Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:33988 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.700668Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:33980 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.703206Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:34004
cleis-standalone-1  | [2m2026-03-03T23:52:40.704044Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:34004 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.706742Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:34032
cleis-standalone-1  | [2m2026-03-03T23:52:40.707337Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:34032 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.714711Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:34018
cleis-standalone-1  | [2m2026-03-03T23:52:40.715274Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:34018 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.730401Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:34038
cleis-standalone-1  | [2m2026-03-03T23:52:40.730596Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:34054
cleis-standalone-1  | [2m2026-03-03T23:52:40.731091Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:34038 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.731180Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:34054 closed
cleis-standalone-1  | [2m2026-03-03T23:52:40.733444Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:34064
cleis-standalone-1  | [2m2026-03-03T23:52:40.734024Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:34064 closed

```

---
## standalone-inline — ✅ PASS
*Single node, forced inline engine*

### Container Health

| Metric | Value |
|--------|-------|
| Status | running |
| Alive | Yes |
| OOM Killed | No |
| Exit Code | 0 |
| Restart Count | 0 |

### Operations Breakdown

| Operation | Count | p99 Latency (µs) | Max Latency (µs) |
|-----------|-------|------------------|------------------|
| AUTH | 381 | 712,073 | 712,073 |
| BATCH_MGET_100 | 159 | 69,659 | 69,659 |
| BATCH_MGET_200 | 190 | 134,866 | 134,866 |
| BATCH_MGET_50 | 152 | 78,003 | 78,003 |
| BATCH_MGET_500 | 346 | 272,135 | 272,135 |
| BATCH_MSET_100 | 162 | 41,145 | 41,145 |
| BATCH_MSET_200 | 196 | 118,674 | 118,674 |
| BATCH_MSET_50 | 156 | 22,961 | 22,961 |
| BATCH_MSET_500 | 357 | 233,295 | 233,295 |
| CLUSTER_INFO | 421 | 662,061 | 662,061 |
| CONN_CHURN | 264 | 43,512 | 43,512 |
| CONN_QUICK | 1,320 | 28,669 | 29,822 |
| DELETE | 394 | 713,191 | 713,191 |
| EXISTS | 400 | 46,415 | 46,415 |
| FLOOD_MSET | 1,643 | 24,266 | 46,061 |
| FLOOD_SET | 81,968 | 4,170 | 14,588 |
| GET | 857 | 338,223 | 664,158 |
| INFO | 406 | 1,261,092 | 1,261,092 |
| MGET | 413 | 643,124 | 643,124 |
| MSET | 394 | 878,718 | 878,718 |
| OOM_MSET_4MB | 103 | 57,487 | 57,487 |
| OOM_REJECTED_4MB | 694 | 0 | 0 |
| OOM_SET_16MB | 79 | 43,180 | 43,180 |
| OOM_SET_4MB | 997 | 167,878 | 192,407 |
| PING | 404 | 675,681 | 675,681 |
| QUERY | 399 | 120,172 | 120,172 |
| SERVER_CRASH | 16 | 0 | 0 |
| SERVER_OOM_KILL | 125 | 0 | 0 |
| SET | 1,229 | 634,300 | 712,617 |
| SUBSCRIBE | 388 | 333,192 | 333,192 |
| TXN_ABORT | 411 | 715,542 | 715,542 |
| TXN_BIG_WRITESET | 14,685 | 1,206 | 4,582 |
| TXN_COMMIT | 388 | 724,577 | 724,577 |
| TXN_CONFLICT | 14,666 | 1,211 | 3,308 |
| TXN_DELETE | 375 | 675,429 | 675,429 |
| TXN_RAPID_ABORT | 14,646 | 1,177 | 3,252 |
| TXN_RAPID_COMMIT | 14,756 | 1,184 | 3,694 |
| TXN_READ_HEAVY | 14,533 | 1,173 | 5,505 |
| TXN_TIMEOUT | 14,792 | 1,201 | 4,384 |

### Expected Errors (Normal Under Pressure)

| Error Type | Count |
|-----------|-------|
| ServerError | 172,448 |
| ConnectionAbortedError | 485 |
| ServerDied | 141 |
| SSLError | 35 |
| SSLEOFError | 13 |

### OOM Rejections (Healthy Behavior)

> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.

| Rejection Type | Count |
|---------------|-------|
| ServerError | 172,448 |

### Server Logs (tail)
```
[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37952 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.114506Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:37954
cleis-inline-1  | [2m2026-03-03T23:54:16.115142Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37954 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.134957Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:37956
cleis-inline-1  | [2m2026-03-03T23:54:16.136497Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37956 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.139556Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:37960
cleis-inline-1  | [2m2026-03-03T23:54:16.140210Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37960 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.166171Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:37976
cleis-inline-1  | [2m2026-03-03T23:54:16.167047Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37976 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.170651Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:37988
cleis-inline-1  | [2m2026-03-03T23:54:16.171558Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37988 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.174968Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:37996
cleis-inline-1  | [2m2026-03-03T23:54:16.175733Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:37996 closed
cleis-inline-1  | [2m2026-03-03T23:54:16.178599Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:38010
cleis-inline-1  | [2m2026-03-03T23:54:16.179182Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:38010 closed

```

---
## standalone-channeled — ✅ PASS
*Single node, forced channeled engine*

### Container Health

| Metric | Value |
|--------|-------|
| Status | running |
| Alive | Yes |
| OOM Killed | No |
| Exit Code | 0 |
| Restart Count | 0 |

### Operations Breakdown

| Operation | Count | p99 Latency (µs) | Max Latency (µs) |
|-----------|-------|------------------|------------------|
| AUTH | 361 | 590,940 | 590,940 |
| BATCH_MGET_100 | 186 | 47,060 | 47,060 |
| BATCH_MGET_200 | 163 | 105,260 | 105,260 |
| BATCH_MGET_50 | 150 | 51,053 | 51,053 |
| BATCH_MGET_500 | 311 | 212,984 | 212,984 |
| BATCH_MSET_100 | 189 | 58,396 | 58,396 |
| BATCH_MSET_200 | 168 | 90,119 | 90,119 |
| BATCH_MSET_50 | 158 | 66,725 | 66,725 |
| BATCH_MSET_500 | 319 | 192,524 | 192,524 |
| CLUSTER_INFO | 337 | 636,055 | 636,055 |
| CONN_CHURN | 268 | 30,828 | 30,828 |
| CONN_QUICK | 1,340 | 29,907 | 31,712 |
| DELETE | 401 | 636,099 | 636,099 |
| EXISTS | 362 | 690,025 | 690,025 |
| FLOOD_MSET | 1,638 | 14,504 | 40,413 |
| FLOOD_SET | 81,722 | 4,249 | 22,603 |
| GET | 757 | 522,097 | 590,783 |
| INFO | 350 | 911,087 | 911,087 |
| MGET | 374 | 777,262 | 777,262 |
| MSET | 430 | 725,970 | 725,970 |
| OOM_MSET_4MB | 101 | 53,350 | 53,350 |
| OOM_REJECTED_4MB | 679 | 0 | 0 |
| OOM_SET_16MB | 61 | 38,924 | 38,924 |
| OOM_SET_4MB | 974 | 176,453 | 189,835 |
| PING | 348 | 734,305 | 734,305 |
| QUERY | 345 | 707,961 | 707,961 |
| SERVER_CRASH | 16 | 0 | 0 |
| SERVER_OOM_KILL | 115 | 0 | 0 |
| SET | 1,067 | 253,052 | 730,141 |
| SUBSCRIBE | 374 | 585,803 | 585,803 |
| TXN_ABORT | 368 | 708,629 | 708,629 |
| TXN_BIG_WRITESET | 14,670 | 1,203 | 6,696 |
| TXN_COMMIT | 374 | 739,883 | 739,883 |
| TXN_CONFLICT | 14,586 | 1,197 | 6,251 |
| TXN_DELETE | 373 | 753,142 | 753,142 |
| TXN_RAPID_ABORT | 14,606 | 1,180 | 5,733 |
| TXN_RAPID_COMMIT | 14,621 | 1,196 | 5,585 |
| TXN_READ_HEAVY | 14,778 | 1,190 | 5,748 |
| TXN_TIMEOUT | 14,654 | 1,189 | 5,584 |

### Expected Errors (Normal Under Pressure)

| Error Type | Count |
|-----------|-------|
| ServerError | 167,840 |
| ConnectionAbortedError | 456 |
| ServerDied | 131 |
| SSLError | 40 |
| SSLEOFError | 8 |

### OOM Rejections (Healthy Behavior)

> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.

| Rejection Type | Count |
|---------------|-------|
| ServerError | 167,840 |

### Server Logs (tail)
```
ion from 172.18.0.1:39482 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.008730Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39466
cleis-channeled-1  | [2m2026-03-03T23:55:51.009363Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39466 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.024188Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39490
cleis-channeled-1  | [2m2026-03-03T23:55:51.025633Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39490 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.028525Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39496
cleis-channeled-1  | [2m2026-03-03T23:55:51.029123Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39496 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.031442Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39510
cleis-channeled-1  | [2m2026-03-03T23:55:51.031961Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39510 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.034253Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39522
cleis-channeled-1  | [2m2026-03-03T23:55:51.034791Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39522 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.036988Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39532
cleis-channeled-1  | [2m2026-03-03T23:55:51.037529Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39532 closed
cleis-channeled-1  | [2m2026-03-03T23:55:51.039706Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:39534
cleis-channeled-1  | [2m2026-03-03T23:55:51.040304Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:39534 closed

```

---
## swarm-async — ✅ PASS
*6-node swarm, async sync (fire-and-forget LWW)*

### Container Health

| Metric | Value |
|--------|-------|
| Status | running |
| Alive | Yes |
| OOM Killed | No |
| Exit Code | 0 |
| Restart Count | 0 |

### Operations Breakdown

| Operation | Count | p99 Latency (µs) | Max Latency (µs) |
|-----------|-------|------------------|------------------|
| AUTH | 337 | 187,969 | 187,969 |
| BATCH_MGET_100 | 101 | 1,882 | 2,004 |
| BATCH_MGET_200 | 70 | 4,590 | 4,590 |
| BATCH_MGET_50 | 119 | 1,409 | 2,714 |
| BATCH_MGET_500 | 165 | 8,776 | 10,257 |
| BATCH_MSET_100 | 145 | 21,742 | 34,245 |
| BATCH_MSET_200 | 137 | 10,140 | 13,844 |
| BATCH_MSET_50 | 159 | 21,557 | 101,926 |
| BATCH_MSET_500 | 302 | 35,149 | 132,134 |
| CLUSTER_INFO | 339 | 569,803 | 569,803 |
| CONN_CHURN | 36 | 28,987 | 28,987 |
| CONN_QUICK | 180 | 29,038 | 29,444 |
| DELETE | 319 | 536,885 | 536,885 |
| EXISTS | 318 | 117,208 | 117,208 |
| FLOOD_MSET | 1,454 | 32,059 | 52,088 |
| FLOOD_SET | 72,496 | 4,388 | 21,254 |
| GET | 679 | 74,919 | 74,919 |
| INFO | 322 | 1,069,113 | 1,069,113 |
| MGET | 331 | 700,238 | 700,238 |
| MSET | 325 | 1,365,063 | 1,365,063 |
| OOM_SET_16MB | 14 | 10,816 | 10,816 |
| OOM_SET_4MB | 2,127 | 17,237 | 31,571 |
| PING | 370 | 120,321 | 120,321 |
| QUERY | 347 | 213,883 | 213,883 |
| SERVER_CRASH | 101 | 0 | 0 |
| SERVER_OOM_KILL | 713 | 0 | 0 |
| SET | 1,008 | 554,919 | 1,539,144 |
| SUBSCRIBE | 312 | 164,621 | 164,621 |
| TXN_ABORT | 328 | 192,294 | 192,294 |
| TXN_BIG_WRITESET | 2,318 | 865 | 1,207 |
| TXN_COMMIT | 306 | 572,671 | 572,671 |
| TXN_CONFLICT | 2,310 | 874 | 1,099 |
| TXN_DELETE | 363 | 443,238 | 443,238 |
| TXN_RAPID_ABORT | 2,447 | 858 | 1,770 |
| TXN_RAPID_COMMIT | 2,300 | 935 | 2,819 |
| TXN_READ_HEAVY | 2,361 | 937 | 2,710 |
| TXN_TIMEOUT | 2,221 | 869 | 1,055 |

### Expected Errors (Normal Under Pressure)

| Error Type | Count |
|-----------|-------|
| ServerError | 78,996 |
| ConnectionAbortedError | 2,280 |
| ServerDied | 814 |
| SSLError | 145 |
| SSLEOFError | 19 |

### OOM Rejections (Healthy Behavior)

> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.

| Rejection Type | Count |
|---------------|-------|
| ServerError | 78,996 |

### Server Logs (tail)
```
[2m2026-03-03T23:57:29.983289Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:59200
node1-1  | [2m2026-03-03T23:57:29.983333Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:59200 closed
node1-1  | [2m2026-03-03T23:57:30.092280Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:59210
node1-1  | [2m2026-03-03T23:57:30.109405Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:59210 closed
node1-1  | [2m2026-03-03T23:57:30.363543Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 106.1 MB (data=106.1 txn=0.0) | max=192.0 MB | cgroup_rss=246.9 MB | cgroup_limit=256.0 MB (96%) | untracked_gap=140.9 MB
node1-1  | [2m2026-03-03T23:57:35.362679Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 106.1 MB (data=106.1 txn=0.0) | max=192.0 MB | cgroup_rss=240.7 MB | cgroup_limit=256.0 MB (94%) | untracked_gap=134.7 MB
node1-1  | [2m2026-03-03T23:57:40.362761Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 106.1 MB (data=106.1 txn=0.0) | max=192.0 MB | cgroup_rss=240.6 MB | cgroup_limit=256.0 MB (94%) | untracked_gap=134.6 MB
node1-1  | [2m2026-03-03T23:57:45.132730Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:36048
node1-1  | [2m2026-03-03T23:57:45.137766Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:36048 closed
node1-1  | [2m2026-03-03T23:57:45.304268Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:36062
node1-1  | [2m2026-03-03T23:57:45.315323Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:36062 closed
node1-1  | [2m2026-03-03T23:57:45.360141Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 106.1 MB (data=106.1 txn=0.0) | max=192.0 MB | cgroup_rss=240.3 MB | cgroup_limit=256.0 MB (94%) | untracked_gap=134.3 MB

```

---
## swarm-strict — ✅ PASS
*6-node swarm, strict sync (per-key distributed lock)*

### Container Health

| Metric | Value |
|--------|-------|
| Status | running |
| Alive | Yes |
| OOM Killed | No |
| Exit Code | 0 |
| Restart Count | 0 |

### Operations Breakdown

| Operation | Count | p99 Latency (µs) | Max Latency (µs) |
|-----------|-------|------------------|------------------|
| AUTH | 347 | 31,511 | 31,511 |
| BATCH_MGET_100 | 119 | 2,536 | 2,572 |
| BATCH_MGET_200 | 91 | 5,949 | 5,949 |
| BATCH_MGET_50 | 123 | 1,746 | 1,849 |
| BATCH_MGET_500 | 175 | 11,081 | 13,058 |
| BATCH_MSET_100 | 140 | 33,816 | 42,127 |
| BATCH_MSET_200 | 156 | 21,197 | 27,291 |
| BATCH_MSET_50 | 146 | 24,805 | 27,769 |
| BATCH_MSET_500 | 282 | 47,236 | 103,771 |
| CLUSTER_INFO | 325 | 547,361 | 547,361 |
| CONN_CHURN | 39 | 25,809 | 25,809 |
| CONN_QUICK | 195 | 28,778 | 29,302 |
| DELETE | 333 | 209,254 | 209,254 |
| EXISTS | 335 | 59,948 | 59,948 |
| FLOOD_MSET | 1,524 | 91,944 | 111,991 |
| FLOOD_SET | 76,004 | 4,512 | 15,502 |
| GET | 650 | 516,483 | 516,483 |
| INFO | 346 | 706,475 | 706,475 |
| MGET | 342 | 559,069 | 559,069 |
| MSET | 347 | 1,756,486 | 1,756,486 |
| OOM_SET_16MB | 7 | 11,715 | 11,715 |
| OOM_SET_4MB | 2,169 | 19,172 | 27,980 |
| PING | 326 | 20,451 | 20,451 |
| QUERY | 343 | 31,954 | 31,954 |
| SERVER_CRASH | 73 | 0 | 0 |
| SERVER_OOM_KILL | 725 | 0 | 0 |
| SET | 954 | 84,527 | 148,376 |
| SUBSCRIBE | 315 | 173,137 | 173,137 |
| TXN_ABORT | 337 | 340,792 | 340,792 |
| TXN_BIG_WRITESET | 2,285 | 915 | 2,569 |
| TXN_COMMIT | 370 | 541,812 | 541,812 |
| TXN_CONFLICT | 2,238 | 897 | 2,201 |
| TXN_DELETE | 316 | 147,753 | 147,753 |
| TXN_RAPID_ABORT | 2,340 | 883 | 1,194 |
| TXN_RAPID_COMMIT | 2,326 | 901 | 2,139 |
| TXN_READ_HEAVY | 2,296 | 897 | 1,119 |
| TXN_TIMEOUT | 2,269 | 895 | 1,169 |

### Expected Errors (Normal Under Pressure)

| Error Type | Count |
|-----------|-------|
| ServerError | 89,244 |
| ConnectionAbortedError | 2,273 |
| ServerDied | 798 |
| SSLError | 100 |
| SSLEOFError | 22 |

### OOM Rejections (Healthy Behavior)

> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.

| Rejection Type | Count |
|---------------|-------|
| ServerError | 89,244 |

### Server Logs (tail)
```
roup_rss=173.4 MB | cgroup_limit=256.0 MB (68%) | untracked_gap=173.4 MB
node2-1  | [2m2026-03-03T23:59:14.082469Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=175.2 MB | cgroup_limit=256.0 MB (68%) | untracked_gap=175.2 MB
node2-1  | [2m2026-03-03T23:59:19.079994Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=176.8 MB | cgroup_limit=256.0 MB (69%) | untracked_gap=176.8 MB
node2-1  | [2m2026-03-03T23:59:24.079630Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=179.3 MB | cgroup_limit=256.0 MB (70%) | untracked_gap=179.3 MB
node2-1  | [2m2026-03-03T23:59:29.079620Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=179.3 MB | cgroup_limit=256.0 MB (70%) | untracked_gap=179.3 MB
node2-1  | [2m2026-03-03T23:59:34.079642Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=180.6 MB | cgroup_limit=256.0 MB (71%) | untracked_gap=180.6 MB
node2-1  | [2m2026-03-03T23:59:39.079801Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=182.3 MB | cgroup_limit=256.0 MB (71%) | untracked_gap=182.3 MB
node2-1  | [2m2026-03-03T23:59:43.650962Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m New connection from 172.18.0.1:48628
node2-1  | [2m2026-03-03T23:59:43.656131Z[0m [32m INFO[0m [2mcleis_server[0m[2m:[0m Connection from 172.18.0.1:48628 closed
node2-1  | [2m2026-03-03T23:59:44.079430Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=186.4 MB | cgroup_limit=256.0 MB (73%) | untracked_gap=186.4 MB

```

---
## swarm-acid — ✅ PASS
*6-node swarm, ACID sync (full 2PC)*

### Container Health

| Metric | Value |
|--------|-------|
| Status | running |
| Alive | Yes |
| OOM Killed | No |
| Exit Code | 0 |
| Restart Count | 0 |

### Operations Breakdown

| Operation | Count | p99 Latency (µs) | Max Latency (µs) |
|-----------|-------|------------------|------------------|
| AUTH | 402 | 144,202 | 144,202 |
| BATCH_MGET_100 | 119 | 2,921 | 3,578 |
| BATCH_MGET_200 | 96 | 5,530 | 5,530 |
| BATCH_MGET_50 | 136 | 1,686 | 1,910 |
| BATCH_MGET_500 | 192 | 7,547 | 7,789 |
| BATCH_MSET_100 | 151 | 24,745 | 31,908 |
| BATCH_MSET_200 | 162 | 5,025 | 5,886 |
| BATCH_MSET_50 | 165 | 20,925 | 28,107 |
| BATCH_MSET_500 | 314 | 43,907 | 47,007 |
| CLUSTER_INFO | 382 | 186,573 | 186,573 |
| CONN_CHURN | 31 | 28,893 | 28,893 |
| CONN_QUICK | 155 | 28,360 | 28,922 |
| DELETE | 329 | 12,099 | 12,099 |
| EXISTS | 420 | 185,536 | 185,536 |
| FLOOD_MSET | 1,190 | 148,636 | 235,359 |
| FLOOD_SET | 59,280 | 5,780 | 21,221 |
| GET | 824 | 23,359 | 70,060 |
| INFO | 396 | 628,387 | 628,387 |
| MGET | 411 | 292,758 | 292,758 |
| MSET | 374 | 1,889,479 | 1,889,479 |
| OOM_SET_16MB | 27 | 9,968 | 9,968 |
| OOM_SET_4MB | 2,085 | 16,876 | 28,078 |
| PING | 410 | 30,121 | 30,121 |
| QUERY | 395 | 69,021 | 69,021 |
| SERVER_CRASH | 88 | 0 | 0 |
| SERVER_OOM_KILL | 704 | 0 | 0 |
| SET | 1,113 | 44,683 | 120,971 |
| SUBSCRIBE | 384 | 102,160 | 102,160 |
| TXN_ABORT | 397 | 190,952 | 190,952 |
| TXN_BIG_WRITESET | 2,297 | 887 | 5,152 |
| TXN_COMMIT | 419 | 222,966 | 222,966 |
| TXN_CONFLICT | 2,234 | 892 | 1,292 |
| TXN_DELETE | 403 | 88,769 | 88,769 |
| TXN_RAPID_ABORT | 2,240 | 892 | 2,920 |
| TXN_RAPID_COMMIT | 2,210 | 918 | 998 |
| TXN_READ_HEAVY | 2,188 | 881 | 2,970 |
| TXN_TIMEOUT | 2,179 | 858 | 1,124 |

### Expected Errors (Normal Under Pressure)

| Error Type | Count |
|-----------|-------|
| ServerError | 69,796 |
| ConnectionAbortedError | 2,215 |
| ServerDied | 792 |
| SSLError | 145 |
| SSLEOFError | 16 |

### OOM Rejections (Healthy Behavior)

> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.

| Rejection Type | Count |
|---------------|-------|
| ServerError | 69,796 |

### Server Logs (tail)
```
:01:42.719220Z[0m [32m INFO[0m [2mcleis_engine::memory[0m[2m:[0m MEM_DIAG | tracked: 0.0 MB (data=0.0 txn=0.0) | max=192.0 MB | cgroup_rss=216.4 MB | cgroup_limit=256.0 MB (85%) | untracked_gap=216.4 MB
node2-1  | [2m2026-03-04T00:01:42.750918Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:0 ts=116167966900748288 from node 1
node2-1  | [2m2026-03-04T00:01:42.752853Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:1 ts=116167966900813825 from node 1
node2-1  | [2m2026-03-04T00:01:42.753731Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:2 ts=116167966900944897 from node 1
node2-1  | [2m2026-03-04T00:01:42.754540Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:3 ts=116167966900944899 from node 1
node2-1  | [2m2026-03-04T00:01:42.755397Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:4 ts=116167966901010433 from node 1
node2-1  | [2m2026-03-04T00:01:42.756196Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:5 ts=116167966901075969 from node 1
node2-1  | [2m2026-03-04T00:01:42.757884Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:6 ts=116167966901207040 from node 1
node2-1  | [2m2026-03-04T00:01:42.758861Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:7 ts=116167966901272577 from node 1
node2-1  | [2m2026-03-04T00:01:42.759784Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:8 ts=116167966901272579 from node 1
node2-1  | [2m2026-03-04T00:01:42.761029Z[0m [34mDEBUG[0m [2mcleis_cluster::swarm::inbound[0m[2m:[0m Applied SyncWrite key=repl_verify:9 ts=116167966901403648 from node 1

```
