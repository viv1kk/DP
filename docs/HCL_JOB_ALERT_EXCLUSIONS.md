# How to edit the HCL job alert mail exclusion list

Alerts that match a row in the exclusion file are not emailed. They still appear in the `HCL_JOB_ALERTS` table.

## Steps

1. In the BACC UI, open **Maintenance → Data files** and find `hcl_job_alert_exclusions`. Click **Download current**.
2. **Edit** it in Notepad: one rule per line, header line unchanged.
3. Choose the edited file and click **Replace file**. The UI stops `HCL_JOB_ALERTS`, uploads the file and starts the pipeline again. The new rules apply on its next run.

The card's **How to edit the exclusion list** section has these rules and an example.

## File format

```csv
job_stream_workstation,job_stream_name,job_name,workstation,folder,comment
```

- Leave a cell empty to mean "any". Every filled cell in a row must match.
- `*` matches any characters, `?` matches one. Case is ignored.
- Copy values exactly as the alert mail shows them, including the leading `/` on workstations (`/NBQ`, not `NBQ`).
- `comment` is free text: why the rule exists and who added it.

In the mail, the job `/NBQ#O9SFXSAP005.ECOMMSFXTOBW` means job stream workstation `/NBQ`, job stream `O9SFXSAP005` and job `ECOMMSFXTOBW`.

## Examples

| To stop mail for | Line to add |
| --- | --- |
| Every job in a folder and its subfolders | `,,,,/NEXPERIA/TEST/*,Test jobs` |
| The PING job in every D_ALL\_\* job stream | `,D_ALL_*,PING,,,Heartbeat job` |
| Every job in one job stream | `/NBQ,O9SFXSAP005,,,,Known issue INC0123456` |
| Jobs whose names start with TEST_GRC\_ | `/GRC,JOBS,TEST_GRC_*,,,GRC test jobs` |

A complete file with these rules:

```csv
job_stream_workstation,job_stream_name,job_name,workstation,folder,comment
,,,,/NEXPERIA/TEST/*,Test jobs
,D_ALL_*,PING,,,Heartbeat job
/NBQ,O9SFXSAP005,,,,Known issue INC0123456
```

To remove a rule, delete its line. A file with only the header line excludes nothing.

## If the upload is refused

- **Missing required columns:** the header line was changed, or the file was saved with semicolons. Open it in Notepad and make sure it is comma-separated with the header above.
- **Expected a .csv file:** save as CSV, not as an Excel workbook.
