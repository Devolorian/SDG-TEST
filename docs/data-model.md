# Data model

The source is eight TPC-H style tables, delivered once a month as CSV files. Each layer has one job.

| Schema | Holds | Built by |
| --- | --- | --- |
| `RAW_TPCH` | The files as delivered: every value as text, with period, file, row number and run | Generated SQL |
| `STAGING` | Types, business keys and hashes of the period being loaded: a view with the types (`BASE_`), a transient table with the hashes (`STG_`) | Generated dbt models |
| `RAW_VAULT` | Hubs, links and satellites: full history, no business rules, rows are only added | Generated dbt models with AutomateDV |
| `BUSINESS_VAULT` | Point-in-time tables, bridges and calculated amounts | dbt models written by hand |
| `PERSONAL_DATA` | Personal data of customers: its satellite and its dimension | The satellite generated, the dimension written by hand |
| `MART` | Facts and dimensions, without personal data of customers | dbt models written by hand |
| `CONTROL` | Runs, loaded files and check results | Generated SQL |

The structure of the Raw Vault follows from the metadata, so it is generated. Business rules need a person's decision, so those models are written by hand.

## Raw Vault

```mermaid
flowchart LR
  region((HUB_REGION)) --- nr[LINK_NATION_REGION] --- nation((HUB_NATION))
  nation --- cn[LINK_CUSTOMER_NATION] --- customer((HUB_CUSTOMER))
  nation --- sn[LINK_SUPPLIER_NATION] --- supplier((HUB_SUPPLIER))
  customer --- oc[LINK_ORDER_CUSTOMER] --- order((HUB_ORDER))
  order --- ol[LINK_ORDER_LINE]
  supplier --- ol
  part((HUB_PART)) --- ol
  part --- ps[LINK_PART_SUPPLIER] --- supplier
```

- **Hubs** exist for the things that have their own key and that other tables refer to: customer, supplier, part, order, nation and region. `lineitem` and `partsupp` get none, because a line or a part and supplier pair means nothing without its parents.
- **`REF_SOURCE`** lists the source systems, one row each: three-letter key, name, description and raw schema. It is built from `metadata/sources.yml`.
- **Every hub has `SOURCE_KEY`** (`TPC` for this source), and all hub and link hashes include it. Customer 1 of two systems therefore stays two rows. The other side of this choice: a customer that really is the same in two systems also gets two rows, and joining them needs a same-as link with a matching rule, which is not built.
- **Nation and region** could also be plain reference tables. They are hubs because both customer and supplier point to nation, and one template then covers every table.
- **`LINK_ORDER_LINE`** connects order, part and supplier in one link. The line number is part of its key, because one January order repeats the same part and supplier on two lines.
- **Satellites:** one per source table, on a hub or, for `lineitem` and `partsupp`, on a link. Customer has a second one for personal data, see below.
- **No address hub.** An address is one free-text field without a business key, and nothing refers to it. Its history is already in the customer and supplier satellites. A hub would make sense if the source sent an address code, several addresses per customer, or orders with a delivery address.
- **RAW is text, types come later.** The January files write `2091.2` where December has `2091.20`. Casting before hashing keeps these equal, so the second load finds the 11 real changes and no false ones.
- **History starts on the first day of the period**, not on the day of the run (`EFFECTIVE_FROM`).
- **Hubs collect keys from every table that has them.** `hub_nation` reads nation, customer and supplier, so no table has to be loaded first.
- **One load time per run.** `LOAD_DATETIME` is the moment the run's files had all passed their checks (`LOADED_AT` in `CONTROL.PIPELINE_RUN`), the same for every row the run adds. The files load in parallel, so with a time per file the `RECORD_SOURCE` of a hub would depend on which file came first. At equal times AutomateDV takes the first `RECORD_SOURCE` in the alphabet: a country new in January gets `TPCH.CUSTOMER` if a customer has it. A repeated run, or a load task cleared inside a run, always gets a later time. RAW keeps the time of each file in `_LOADED_AT`.
- **Other tables' keys stay in the satellites.** `sat_customer` keeps `C_NATIONKEY`, which dates a customer's move to another country without an extra object.

**Changing a source key** changes every hub and link hash, so it needs a full reload. A vault loaded before `SOURCE_KEY` existed must be dropped too; the `not_null` tests on the hubs stop the run otherwise.

**Known limit:** a key that disappears from a full snapshot gives a warning in `CONTROL.CHECK_RESULT`, but the vault does not mark it as deleted. Stock is the exception in the mart: `FACT_INVENTORY` leaves out a position that is missing from the month's file.

## Personal data

`PERSONAL_DATA.SAT_CUSTOMER_PERSONAL` is a second satellite of `HUB_CUSTOMER`. It holds name, address, phone and the free-text comment, which can name a person. Country, market segment and account balance stay in `SAT_CUSTOMER`: they describe the account and the reports need them. Suppliers are companies, so their contact data is not split off. A personal satellite rather than a hub: a hub holds only keys, and these values change and must be erasable.

- **Access:** the satellite and `DIM_CUSTOMER_PERSONAL` share one schema, so one grant decides who sees them. `MART` has no personal data of customers, and this needs no masking policy. `RAW_TPCH` and `STAGING` still carry the values, so only the pipeline's roles should read those two. A role with access to the whole database sees everything.
- **Finding it:** these columns have the comment "Personal data" in every table that holds them.
- **Adding a column:** set `personal: true` on it in the metadata. The build stops if no personal satellite holds it, if another satellite lists it, or if it is a key.

To erase one customer, first have the source remove or blank the values, or the next full delivery brings them back. Then blank the four columns in `RAW_TPCH.CUSTOMER`, delete the customer's rows from `SAT_CUSTOMER_PERSONAL`, and run the next load, which rebuilds the dimension. Keys, account history and sales stay as they were. The same load replaces `STAGING`, which holds one month. Also remove the delivered files from the landing folder and the stage. Snowflake keeps the old rows for the Time Travel period and seven days of Fail-safe after it (see [How long Snowflake keeps old rows](#how-long-snowflake-keeps-old-rows)).

## How long Snowflake keeps old rows

| Tables | Kind | Time Travel | Fail-safe after it |
| --- | --- | --- | --- |
| `RAW_TPCH`, `RAW_VAULT`, `BUSINESS_VAULT`, `PERSONAL_DATA`, `MART`, `CONTROL` | Permanent | The retention setting: 1 day by default, up to 90 on the Enterprise edition | 7 days, only through Snowflake support |
| `STAGING.STG_*` | Transient | 1 day at most | None |

- **Where it is set:** dbt makes tables transient unless told otherwise, so `dbt_project.yml` sets `+transient: false`, and only the generated `STG_` models set `transient=true`. They hold one month, and the next load replaces them.
- **Retention is not set by this project,** so `SDG_DEV` has the default of 1 day. To keep more on Enterprise: `ALTER DATABASE SDG_PROD SET DATA_RETENTION_TIME_IN_DAYS = 30`. Longer retention costs storage for every changed or replaced row, and keeps erased personal data for that much longer.
- **Existing tables keep their kind.** Incremental tables created before this setting stay transient until they are dropped and all months are loaded again.

## Business Vault and mart

| Model | One row per |
| --- | --- |
| `BUSINESS_VAULT.PIT_CUSTOMER`, `PIT_SUPPLIER`, `PIT_PART`, `PIT_PART_SUPPLIER`, `PIT_NATION` | key and month: which satellite row was in force |
| `BUSINESS_VAULT.BRIDGE_ORDER_LINE` | order line: its order, customer, part, supplier and stock, hash keys and source keys |
| `BUSINESS_VAULT.BRIDGE_CUSTOMER_REGION`, `BRIDGE_SUPPLIER_REGION` | customer or supplier and month: the country and region it belonged to |
| `BUSINESS_VAULT.BSAT_ORDER_LINE` | order line: discount, net, tax and total amounts, late and date anomaly flags |
| `BUSINESS_VAULT.AS_OF_MONTH`, `NATION_CURRENT` | month since the first delivery; country with its region |
| `MART.DIM_CUSTOMER`, `DIM_SUPPLIER`, `DIM_PART` | version (SCD2), with `VALID_FROM`, `VALID_TO` and `IS_CURRENT` |
| `PERSONAL_DATA.DIM_CUSTOMER_PERSONAL` | version of a customer's personal data; joins to `DIM_CUSTOMER` on `CUSTOMER_KEY` |
| `MART.DIM_DATE` | day |
| `MART.FACT_SALES` | order line |
| `MART.FACT_INVENTORY` | part, supplier and month. Do not add quantities up across months |

- **Bridges walk the links once**, so the mart does not repeat those joins. `FACT_SALES` starts from `BRIDGE_ORDER_LINE` and joins no hub or link itself. The customer and supplier dimensions take their country from the region bridges.
- **A bridge shows the link in force.** Links only gain rows, so after a customer moves to another country both link rows are in the vault. The bridge keeps the one that matches the country number in the satellite row of that month. An order moved to another customer works the same way.
- **The last file of a month decides which lines count.** A corrected file can drop an order or a line, or move a line to another part. The vault keeps what the earlier file said, because its rows are only added. `BSAT_ORDER_LINE` therefore takes only the lines that are in `RAW_TPCH.LINEITEM` for their month, and the bridge and `FACT_SALES` follow it. This works because orders and lines arrive only in the file of their own month. There is no table of deletions, so `RAW_TPCH` must keep all months: a full rebuild needs them.
- **Dropped lines give a warning** (dbt test `lines_dropped_by_corrected_file`), because a file that lost orders and their lines by mistake looks the same as a correction. If a dropped line comes back later, its `CREATED_AT` in `FACT_SALES` starts again.
- **At this volume the bridges save no noticeable time** (1,050 order lines). They keep the join rules in one place and pay off as the tables grow. The path from stock to part and supplier has no bridge, because it is a single link.
- **Facts point to the version in force in the month of the order or of the stock.** A December sale keeps the December price of the part after January changes it.
- **A month's stock is what its file holds.** `partsupp` comes in full every month, so a missing position is no longer in stock. The vault keeps its last row, so `FACT_INVENTORY` checks the month's rows in `RAW_TPCH.PARTSUPP`. Earlier months keep the position, and it returns once a later file has it again. This needs RAW to keep every month, because a full rebuild reads them all.
- **Amounts are not rounded per line.** The source rounds once per order. Added up and then rounded, the lines give `o_totalprice` for all 210 orders; rounded per line, many orders would be off by a cent.
- **Tables that grow every month are incremental, the others are rebuilt from the vault.** A repeated run gives the same rows either way. See [Growth](growth.md).
- **Every mart table has `CREATED_AT`, `UPDATED_AT` (UTC) and `RUN_ID`**, the run that added the row or last changed it (`CONTROL.PIPELINE_RUN`). Each calculated row is compared with the previous table and keeps the three values when nothing changed (`dbt/macros/with_audit_columns.sql`), so a repeated run leaves the mart identical. When a new version closes an old one, the old row gets a new `UPDATED_AT`. Dropping a mart table restarts these values. The vault has no `UPDATED_AT`, because its rows are only added: `LOAD_DATETIME` is enough there.
- **An order dated before the first delivered month** has no version to point to. Its keys stay empty and the `not_null` tests stop the run.
