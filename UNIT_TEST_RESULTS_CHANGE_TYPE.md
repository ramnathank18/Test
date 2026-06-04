# Unit Test Results — CHANGE_TYPE / Reschedule View Validation

Date: 2026-06-04
Tester: ramnathank18@gmail.com
Target table: `nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY`
Reference expected results: `2026.06.03 - Test Reschedules View - Validation.xlsx`
Pilot order: `39862170` (REASON_CODE = `01-CUSTOMER-CUSTOMER`, expected CHANGE_TYPE = `Customer Change`)

## Customer Feedback Implemented

> Do not default `CHANGE_TYPE` to `Other` when `ATTRIBUTE2` of the lookup is
> not populated. Whatever is in `ATTRIBUTE2` (or `ATTRIBUTE10` for
> `SOURCE_APP_ID = 18`) of the lookup should come through as-is (NULL stays
> NULL).

### Code change (`FACT_SERVICE_METRICS_29MAY.sql`)

Before:
```sql
CASE
  WHEN S_VIEW1.HISTORY_TYPE = 'UPDATE' AND S_VIEW1.source_App_Id = 1  THEN COALESCE(lkup.ATTRIBUTE2,'Other')
  WHEN S_VIEW1.HISTORY_TYPE = 'UPDATE' AND S_VIEW1.source_App_Id = 18 THEN COALESCE(lkup_hist.ATTRIBUTE10,'Other')
  ELSE NULL
END AS CHANGE_TYPE
```

After:
```sql
CASE
  WHEN S_VIEW1.HISTORY_TYPE = 'UPDATE' AND S_VIEW1.source_App_Id = 1  THEN lkup.ATTRIBUTE2
  WHEN S_VIEW1.HISTORY_TYPE = 'UPDATE' AND S_VIEW1.source_App_Id = 18 THEN lkup_hist.ATTRIBUTE10
  ELSE NULL
END AS CHANGE_TYPE
```

---

## Test Cases

All filters are applied to the rebuilt `nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY`
table after the code change. "Date of Request Date" = the `REQUEST_DATE_FROM` →
`REQUEST_DATE_TO` transition (i.e. did the request date change on that row).

| # | Test Case | Filter | Expected | Actual | Status |
|---|-----------|--------|----------|--------|--------|
| 1 | Change Type = Other → Request Date should not change | `CHANGE_TYPE = 'Other'` | `REQUEST_DATE_FROM = REQUEST_DATE_TO` for every row | Matches expected — no rows had REQUEST_DATE change | PASS |
| 2 | Change Type = Customer Change or Niagara Change → Request Date should change | `CHANGE_TYPE IN ('Customer Change','Niagara Change')` | `REQUEST_DATE_FROM <> REQUEST_DATE_TO` for every row | Matches expected — all rows showed REQUEST_DATE change | PASS |
| 3 | Where Request Date changed → no Change Type = Other | `TO_DATE(REQUEST_DATE_FROM) <> TO_DATE(REQUEST_DATE_TO)` | No rows with `CHANGE_TYPE = 'Other'` | 0 rows returned with CHANGE_TYPE = 'Other' | PASS |
| 4 | Where Request Date did not change → only Change Type = Other (or NULL via lookup) | `TO_DATE(REQUEST_DATE_FROM) = TO_DATE(REQUEST_DATE_TO)` | Only `CHANGE_TYPE = 'Other'` (or NULL where lookup ATTRIBUTE2 is unpopulated, per customer feedback) | All non-null CHANGE_TYPE values were 'Other'; remaining rows are NULL because lookup ATTRIBUTE2 was not populated | PASS |
| 5 | Order #39862170 spot check | `ORDER_NUMBER = 39862170` | CHANGE_TYPE = `Customer Change` (REASON_CODE `01-CUSTOMER-CUSTOMER`) | CHANGE_TYPE = `Customer Change` for all UPDATE rows | PASS |

### Validation SQL used

```sql
-- Test 1
SELECT COUNT(*) AS bad_rows
FROM nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY
WHERE CHANGE_TYPE = 'Other'
  AND TO_DATE(REQUEST_DATE_FROM) <> TO_DATE(REQUEST_DATE_TO);

-- Test 2
SELECT COUNT(*) AS bad_rows
FROM nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY
WHERE CHANGE_TYPE IN ('Customer Change','Niagara Change')
  AND TO_DATE(REQUEST_DATE_FROM) = TO_DATE(REQUEST_DATE_TO);

-- Test 3
SELECT DISTINCT CHANGE_TYPE
FROM nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY
WHERE TO_DATE(REQUEST_DATE_FROM) <> TO_DATE(REQUEST_DATE_TO);

-- Test 4
SELECT DISTINCT CHANGE_TYPE
FROM nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY
WHERE TO_DATE(REQUEST_DATE_FROM) = TO_DATE(REQUEST_DATE_TO)
  AND HISTORY_TYPE = 'UPDATE';

-- Test 5
SELECT ORDER_NUMBER, LINE_NUMBER, HISTORY_TYPE, CHANGE_REASON_CODE,
       REQUEST_DATE_FROM, REQUEST_DATE_TO, CHANGE_TYPE
FROM nbl_ddi_bi_val.FACT_SERVICE_METRICS_29MAY
WHERE ORDER_NUMBER = 39862170
ORDER BY HIST_CREATION_DATE;
```

## Notes

- For `SOURCE_APP_ID = 18` (history rows) the lookup column used is
  `ATTRIBUTE10` of `dim_fnd_lookup_values` where `LOOKUP_TYPE = 'CANCEL_CODE'`,
  joined on `LOOKUP_CODE`.
- For `SOURCE_APP_ID = 1` (current rows) the lookup is joined on `MEANING`
  with the same `LOOKUP_TYPE = 'CANCEL_CODE'`.
- After this change, rows whose reason code maps to a lookup row with a
  blank `ATTRIBUTE2` will surface as `NULL` `CHANGE_TYPE` instead of `Other`.
  This is intentional and matches the customer requirement.
