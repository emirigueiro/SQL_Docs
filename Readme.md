
![Logo SQL Docs](Logo_SQL_Docs_Wide.PNG)

___________________________________________________________________________________________________________________________________________

SQL Docs is a framework designed to standardize SQL query documentation. It provides a clear and consistent structure that improves readability and maintainability, and it generates HTML documentation automatically from the header of each query.

It is recommended to document every query in your pipelines with this framework and to finish the process with a Python script that generates the documentation of each query.

___________________________________________________________________________________________________________________________________________

## 🎯 Objective

The documentation of a query lives in a block comment at the top of the file. Sections 1 to 5 are completed before writing the SQL, and sections 6 and 7 while developing it.

___________________________________________________________________________________________________________________________________________

## 📑 Framework Structure

The header is divided into sections by banners made of `━` characters. Each banner is a line of `━`, the section title and another line of `━`.

* **SUMMARY**: name, created date, description and references (ticket, issue, etc.). Written as `Key: value` lines; a line without a known key continues the previous value.
* **DEPENDECIES AND RELATED PROGRAMS**: related queries, scripts, dashboards or processes, one per bullet (`•`, `-` or `*`).
* **SOURCES**: data sources consumed, as a table with `#`, `Schema`, `Table` and `Use`.
* **PRODUCTS**: outputs of the query, as a table with `#`, `Table`, `Type`, `Process` and `Description`.
* **HISTORICAL VERSIONS**: change log, as a table with `Version`, `Date`, `Author` and `Change`.
* **TRANSFORMATION ARCHITECTURE**: the logic broken into steps. Each step is a line with the step number and title, followed by bullets with its details. The canonical form is:

  ```
  [Step 1] → Title of the stage
    * First detail of the logic.
    * Second detail.
  ```

  The parser accepts these variants of the step line: `Step 1 → Title`, `[Step 1]: Title`, `[Step 1] - Title`, `[Step 1] -> Title`, `[Paso 1] → Title`, and `[Step1]` without a space. Bullets can start with `*`, `-` or `•`. A bullet placed before the first step is ignored, so every bullet needs a step above it.
* **TECHNICAL NOTES**: observations about the implementation, one per bullet.

Inline comments in the body of the query (after the header) are also documented, with their line numbers and the CTE they belong to:

* `-- STEP n: ...` placed right before a CTE (or a final `SELECT`) documents that CTE. It is shown next to the CTE name, so every CTE has its own step.
* `-- NT: ...` adds a note about a specific line. It is attached to the CTE or `SELECT` where it appears.

Top-level `SELECT` statements are numbered (`SELECT 1`, `SELECT 2`, ...). Statements inside parentheses, such as subqueries, are not treated as separate CTEs.

Tables use `|` as separator. Their first row is the header, and separator lines made of `-`, `+` or `|` are ignored.

_____________________________________________________________________________________________________________________________________________

## 📦 Installation

```bash
pip install sqldocs
```

_____________________________________________________________________________________________________________________________________________

## 📑 Example use

```python
from sqldocs import generate_doc
from IPython.display import display, HTML

with open("customer_churn_analysis.sql", "r", encoding="utf-8") as f:
    sql_content = f.read()

doc = generate_doc(sql_content)

display(HTML(doc))
```

From the command line, `python -m sqldocs.main file.sql > file.html` prints the HTML.

![Screenshot HTML](Screeshot_SQL_Docs_test.png)
___________________________________________________________________________________________________________________________________________

## 📑 Framework to copy

```
/*
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SUMMARY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Name: example_name
Created Date: 2025-01-01
Description: Technical and functional details about what the query does.
References: Ticket 1234

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
DEPENDECIES AND RELATED PROGRAMS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

• Example.sql

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SOURCES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  #  | Schema          | Table        | Use
  ---|-----------------|--------------|--------------------
  01 | prod_bronze.crm | customers    | Customer master data.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
PRODUCTS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  #  | Table                    | Type              | Process | Description
  ---|--------------------------|-------------------|---------|-----------------------
  01 | prod_gold.schema.table   | CREATE OR REPLACE | Job     | Brief description.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
HISTORICAL VERSIONS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  Version | Date       | Author      | Change
  --------|------------|-------------|------------------------
  01      | 2025-01-01 | Example User| Initial creation.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
TRANSFORMATION ARCHITECTURE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

[Step 1] → Short title of the stage
  * Detail of the logic applied in this stage.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
TECHNICAL NOTES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

• Observation about the implementation.
*/

-- STEP 1: Short comment on the logic of this CTE.
cte_name AS (
    SELECT ...
),

-- STEP 2: Short comment on the final output.
SELECT ...
```

___________________________________________________________________________________________________________________________________________

## ⚠️ Important Notes

* The header must be inside a `/* ... */` block and sections must use the banner format shown above. Headers in the previous format (`/* SUMMARY */` with `-- key: value` lines) are no longer parsed.
* Inline `STEP` comments are matched to the next CTE, so put each one directly above the CTE it describes.
* Section titles are case-insensitive, and `DEPENDECIES AND RELATED PROGRAMS` and `DEPENDENCIES AND RELATED PROGRAMS` are both accepted.
* Sections can be omitted; the HTML shows "No ... defined" for them.
* Keys in SUMMARY accept Spanish aliases: `Nombre`, `Fecha de creacion`, `Descripcion` and `Referencias`.

___________________________________________________________________________________________________________________________________________

## 🔄 Changes in 0.2.0

* The parser reads the banner-based format and no longer depends on PyYAML.
* Inline comments show the CTE or SELECT they belong to, and CRLF line endings are accepted.
* The HTML template shows the Schema/Table/Use columns of SOURCES, the Table/Type/Process/Description columns of PRODUCTS, the Author and Change columns of HISTORICAL VERSIONS, and the TRANSFORMATION ARCHITECTURE and TECHNICAL NOTES sections.
* Values are HTML-escaped in the output.
* The template folder is now `sqldocs/templates` (lowercase), so the package loads on case-sensitive file systems.
* `generate_doc` returns the same HTML as before; `parse_sql_documentation` returns a different structure (see `sqldocs/parser.py`).

___________________________________________________________________________________________________________________________________________

## 📄 License

MIT. See [LICENSE](LICENSE).
