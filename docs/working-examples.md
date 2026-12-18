# Working examples

Copy-and-paste recipes for the Pinot data source in Grafana. Every example here was run against a
live Pinot cluster, and the screenshots come from that run. The [macro reference](../src/README.md)
lists every macro; this page shows how to use them on a real dashboard.

Have a recipe that works for you? Add it. See [Adding an example](#adding-an-example).

## Contents

- [Before you start](#before-you-start)
- [Sample data](#sample-data)
- [Filter macros](#filter-macros)
  - [Drop a filter when "All" is selected: `$__conditionalAll`](#drop-a-filter-when-all-is-selected-__conditionalall)
  - [Apply the dashboard's ad hoc filters: `$__adHocFilter`](#apply-the-dashboards-ad-hoc-filters-__adhocfilter)
  - [Search a variable dropdown as you type: `$__searchFilter`](#search-a-variable-dropdown-as-you-type-__searchfilter)
  - [All three on one panel](#all-three-on-one-panel)
- [Checking what a macro expanded to](#checking-what-a-macro-expanded-to)
- [Adding an example](#adding-an-example)

## Before you start

- The examples use **PinotQL** queries in **Code** mode (Query Type: PinotQL, then Code).
- They were verified with plugin **v1.1.12**. `$__adHocFilter`, `$__conditionalAll` and
  `$__searchFilter` need v1.1.3 or later. The `-- $__noTimeRange` comment the examples end with
  is for v1.1.12 and later, which warn when a query ignores the time range; the comment hides
  that warning. Older versions have no such warning and treat the line as an ordinary SQL
  comment, so the queries run unchanged.
- Panels in these examples use the **Table** display, so the result is easy to read. The macros work
  the same in Time Series panels.

## Sample data

The examples query a small table of 30 flights, `flight_table_via_s3`:

| Column        | Type   | Example     |
|---------------|--------|-------------|
| `Airline`     | STRING | `IndiGo`    |
| `Origin`      | STRING | `Hyderabad` |
| `Destination` | STRING | `Bengaluru` |
| `FlightNumber`| INT    | `755`       |

This table has no usable time column, so the queries end with `-- $__noTimeRange`, which tells the
plugin the query ignores the time picker on purpose. **On your own tables, add the time filter
instead**, for example `WHERE $__timeFilter AND ...`, and drop the comment.

The finished dashboard has an **Airline** variable, a **Filters** (ad hoc) variable and two panels:

![Dashboard with the Airline variable set to All and no ad hoc filters](images/working-examples/dashboard-overview.png)

## Filter macros

### Drop a filter when "All" is selected: `$__conditionalAll`

**Use it when** a multi-value variable has an **All** option. Without the macro, selecting All
makes Grafana send every value, as in `"Airline" IN ('Air India', 'AirAsia India', ...)`. On a
high-cardinality column that list can hold tens of thousands of values and slow the query down or
fail it. `$__conditionalAll` removes the filter instead.

**Syntax**

```
$__conditionalAll(<condition>, $<variable>)
```

- If the variable is set to **All**, or has no value, the macro becomes `1=1`, so nothing is filtered.
- Otherwise the macro becomes `<condition>`, with the variable's values filled in.
- `<condition>` can be any SQL condition and may contain commas and parentheses.

**1. Create the variable.** Dashboard settings > Variables > New variable:

- Type: **Query**, Name: **`airline`** (the panel query refers to it as `$airline`)
- Data source: your Pinot data source
- Query type: **Sql Query**, Table: `flight_table_via_s3`, and this query, which lists the values
  for the dropdown:

  ```sql
  SELECT DISTINCT "Airline"
  FROM "flight_table_via_s3"
  ORDER BY "Airline"
  LIMIT 100
  -- $__noTimeRange
  ```

- Under *Selection options*, turn on **Multi-value** and **Include All option**

If the name doesn't match, the panel fails: `$__conditionalAll` can't find the variable, so it
keeps the condition, and the unreplaced `${airline:singlequote}` reaches Pinot as a syntax error.
To make this dropdown searchable, see [`$__searchFilter`](#search-a-variable-dropdown-as-you-type-__searchfilter).

![Selection options with Multi-value and Include All option turned on](images/working-examples/variable-selection-options.png)

**2. Use it in the panel query.**

```sql
SELECT "Airline", COUNT(*) AS flights
FROM "flight_table_via_s3"
WHERE $__conditionalAll("Airline" IN (${airline:singlequote}), $airline)
GROUP BY "Airline"
ORDER BY "Airline"
LIMIT 100
-- $__noTimeRange
```

![The panel query in the PinotQL code editor](images/working-examples/conditionalall-query.png)

`${airline:singlequote}` formats the selected values as a quoted, comma-separated list for `IN`.

**Result**

| Airline selection   | SQL sent to Pinot                                   |
|---------------------|-----------------------------------------------------|
| All                 | `WHERE 1=1`                                         |
| IndiGo, Vistara     | `WHERE "Airline" IN ('IndiGo','Vistara')`           |

![The Airline variable set to IndiGo and Vistara, with the panel showing only those two rows](images/working-examples/conditionalall-selected.png)

### Apply the dashboard's ad hoc filters: `$__adHocFilter`

**Use it when** you want users to add filters from the dashboard header (`Origin = Hyderabad`,
`Destination != Delhi`) without a variable for each column. Grafana only applies ad hoc filters to
a code query that says where they go, and `$__adHocFilter` marks that place.

**1. Add an ad hoc filter variable.** Dashboard settings > Variables > New variable, type
**Ad hoc filters**, data source: your Pinot data source.

The **Filters** picker lists the columns of the table chosen in the panel query's **Table** field.
Code mode lets you leave that field empty, but then the picker has no columns to offer, so set it.
The picker doesn't suggest values for code-mode panels: after choosing a column and operator, type
the value, for example `Hyderabad`, and press Enter.

**2. Put the macro in the `WHERE` clause.**

```sql
SELECT "Origin", "Destination", COUNT(*) AS flights
FROM "flight_table_via_s3"
WHERE $__adHocFilter
GROUP BY "Origin", "Destination"
ORDER BY flights DESC
LIMIT 100
-- $__noTimeRange
```

**Result**

| Ad hoc filters on the dashboard              | `$__adHocFilter` becomes                                   |
|----------------------------------------------|------------------------------------------------------------|
| none                                         | `TRUE`, so the query is unfiltered                         |
| `Origin = Hyderabad`                         | `"Origin" = 'Hyderabad'`                                   |
| `Origin = Hyderabad`, `Destination != Chennai` | `"Origin" = 'Hyderabad' AND "Destination" != 'Chennai'`  |
| `Airline =~ ^Air`                            | `REGEXP_LIKE("Airline", '^Air')`                           |
| `Airline !~ India$`                          | `NOT REGEXP_LIKE("Airline", 'India$')`                     |

![The Routes panel filtered to Origin = Hyderabad while the other panel is unchanged](images/working-examples/adhocfilter-applied.png)

Only the panel that uses `$__adHocFilter` is filtered. The *Flights per airline* panel above
doesn't use it, so it still shows every airline.

**Notes**

- Supported operators: `=`, `!=`, `<`, `>`, `=~` (regex match) and `!~` (regex doesn't match).
  These are the six the picker offers. A filter with any other operator, for example one set
  through the URL or the API, is dropped without a warning, so it has no effect.
- Column names are quoted and values are escaped, so a filter value can't change the query. A value
  such as `x' OR '1'='1` matches nothing.
- Values are sent as strings. For `<` and `>` on numeric columns, Pinot converts the string to the
  column's type.
- In a query with subqueries, put the macro in the subquery whose columns the filters refer to.

### Search a variable dropdown as you type: `$__searchFilter`

**Use it when** a variable has too many values to list, such as host names or customer IDs. With
`$__searchFilter` in the variable's query, the dropdown runs the query again as you type and
returns only the values that match.

**Use it only in a variable's query**, not in a panel query.

**1. Write the variable query** (type **Sql Query**):

```sql
SELECT DISTINCT "Airline"
FROM "flight_table_via_s3"
WHERE "Airline" LIKE '$__searchFilter'
ORDER BY "Airline"
LIMIT 100
-- $__noTimeRange
```

![The variable's Sql Query with LIKE '$__searchFilter'](images/working-examples/searchfilter-variable-query.png)

**2. Type in the dropdown.** Typing `Air` runs the query with `LIKE 'Air%'`:

![Typing Air in the Airline dropdown returns Air India and AirAsia India](images/working-examples/searchfilter-dropdown.png)

**Result**

| Typed in the dropdown | `'$__searchFilter'` becomes          |
|-----------------------|--------------------------------------|
| nothing               | `'%'`, so every value matches        |
| `Air`                 | `'Air%'`, values that start with Air |
| `O'Hare`              | `'O''Hare%'`, the quote is escaped   |

**Notes**

- Keep the macro inside single quotes: `LIKE '$__searchFilter'`.
- The match is a prefix match. To match anywhere in the value, put a `%` in front:
  `LIKE '%$__searchFilter'`.
- Keep a `LIMIT`, so an empty search doesn't return every value in the column.
- If the query uses `$__timeFilter`, set the variable's **Refresh** to *On time range change*.

### All three on one panel

The three macros combine. With the **Airline** variable (multi-value, All, searchable) and an ad
hoc filter variable on the dashboard:

```sql
SELECT "Origin", "Destination", COUNT(*) AS flights
FROM "flight_table_via_s3"
WHERE $__conditionalAll("Airline" IN (${airline:singlequote}), $airline)
  AND $__adHocFilter
GROUP BY "Origin", "Destination"
ORDER BY flights DESC
LIMIT 100
-- $__noTimeRange
```

With All selected and no ad hoc filters, this runs as `WHERE 1=1 AND TRUE`: no `IN` list and no
filtering.

On a table with a time column, add the time filter:

```sql
WHERE $__timeFilter
  AND $__conditionalAll("service" IN (${service:singlequote}), $service)
  AND $__adHocFilter
```

## Checking what a macro expanded to

To see the SQL a panel sent, open the panel menu > **Inspect** > **Query**, click **Refresh**, then
**Expand all**. The `pinotQlCode` field holds the query after `$__conditionalAll` and the
variables were replaced. `$__adHocFilter` and the time macros are expanded by the plugin's backend,
so they still appear as macros there; the filters themselves are listed under `adHocFilters`.

## Adding an example

Each example follows the same layout, so readers can scan for the part they need. Copy this
template into the right section, or start a new section if none fits:

````markdown
### <What it does, in plain words>: `<macro or feature>`

**Use it when** <the situation that calls for it>.

**1. <Setup step>.** <Variables, panel type or settings it needs.>

```sql
<the query, exactly as you ran it>
```

![<what the screenshot shows>](images/working-examples/<file-name>.png)

**Result**

| Input | What Pinot receives |
|-------|---------------------|
| ...   | ...                 |

**Notes**

- <Limits, gotchas, version requirements.>
````

Guidelines:

- Run the example before you add it, and paste the query exactly as it ran.
- Use the [sample data](#sample-data) where you can, or a small generic table of your own.
  Don't use customer data, internal hostnames or real user names in queries or screenshots.
- Take screenshots in Grafana's **light** theme. To switch for one page, add `&theme=light` to the
  dashboard URL. Crop to the part that matters, keep the mouse pointer out of the shot, and save
  them as PNG in `docs/images/working-examples/`.
- Add the new example to the [Contents](#contents) list.
