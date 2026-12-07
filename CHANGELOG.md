## v0.10.3 (2026-12-07)

### Fix

- values starting with expression triggers not rendering correctly (ndsp-807) (#215)
- amend audit manager context manager exit and process queue management (#220)
- added new rule to allow users to specify caching of entities during business rules (ndsp-810) (#218)
- ensure that error raised where filter produces null rather than boolean (ndsp-787) #213

### Build

- upgrade zensical to v0.1.3
- add skip ci option to cz c (#217)
- move conda recipe creation to using jinja template (ndsp-771) (#212)
- fix conda recipe and modification script

### Docs

- remove $id from the json schema docs as it's not resolving correctly (ndsp-780) (#216)

### Tests

- re-introduce sleep into audit manager due to tests hanging (#222)

## v0.10.2 (2026-11-13)

### Fix

- use default error codes & messages during data contract if not defined (ndsp-776) (#209)

### Build

- add conda recipe and customise commitzen to bump with releases (ndsp-771) (#207)

## v0.10.1 (2026-11-09)

### Fix

- refactor group rejection logic to ensure that filtering only occurs after all messages generated from all affecting nodes (#206)
- ensure empty entities have schema applied in duckdb contract application (#205)
- ensure reader errors are handled correctly in file transformation stage (#204)
- ensure empty string rather than None or entity name is present in report for Data Item Submission Name (#201)

### Build
- update pylint (#203)

## v0.10.0 (2026-10-30)

### Feat

- add error_report config to toggle record rejection reporting (#189)
- add orphan and group rejections to spark backend (#174)
- add facility to add additional checks at end of file transforma… (#165)
- add empty_entity check post filters for mandatory entities (#163)
- group rejections for mandatory primary keys (#152)
- add orphan record identification and removal (#150)

### Fix

- ensure error summary sheet populates entities in deterministic way (#191)
- total no records rejected showing when it shouldn't (#194)
- adjust regex check for timezone offsets, allowing : to be included (#181)
- refactor the join_header method in duckdb to deal with out of bound date values (#177)
- group rejection not filtering out invalid records correctly (#175)
- exit processing for files that fail file transformation (#171)
- ensure that original entity detials persisted in feedback messages for further processing (#168)
- ensure network and load_dtd are disabled in xml reading (#167)
- raise processing error where filter is materialising null values (#162)
- add entity into data contract details to deal with duplicate column definitions (#159)
- add message templating to error messages on orph+group rej (#161)
- ensure missing parent and group rejection records are being removed (#160)
- revert change to SubStats population in error reports (#156)
- change record rej ct to be eq to records processed when file rejected (#154)
- add user feedback message for unsupported file type (#142)

### Refactor

- uppercase all entity names in error report (#190)
- rename of error code and messages related to empty entities post business rules (#187)
- removed ods udfs as they were functionally useless
- remove original entities (#164)
- tweak hierarchy node design to allow iteration both directions on hierarchies (#155)
- unify HierarchyNode and ChildHierarchyNode also tweaked background writer queue type and use in orphaned records implementation (#153)

### Perf

- cache entities during orphan and group rejections to avoid recomputing multiple times (#172)
- remove orphan tracker as it's causing significant performance degradation (#170)
- only check for orphaned records on entities with at least one record (#166)

## v0.9.0 (2026-08-12)

### Fix

- alphanumeric and identifier type (#136)

## v0.9.0rc0 (2026-07-16)

### Fix

- inherit is_mandatory with get_type_and_validators
- adjusted the `is_type_complex` function to work with subclasses of 'simple' types

### Refactor

- upgrade pydantic to v2 (#107)

## v0.8.4 (2026-08-11)

### Fix

- ensure that format for times can be accessed and supplied in duckdb casting (#135)

### Build

- bump cryptography from 48.0.1 to 50.0.0 (#133)
- bump pymdown-extensions from 10.21.3 to 11.0.1 (#134)


## v0.8.3 (2026-07-14)

### Fix

- fix issue with non iso date/datetime values in duck db casting after data contract validations (#129)
- implement non iso timestamp formats in spark. constrain ddb and spark parsers to only cast where format exactly as stipulated (#129)

### Build

- bump pyspark to 3.5.5 (#129)

## v0.8.2 (2026-07-01)

### Feat

- add record count into error report

### Fix

- ensure that data contract errors can be assigned an error level (#118)
- default the value for submission failure in the error report
- filter out record that are record rejection and failed the data contract
- adjust error reports to differentiate between submission and record rejection

### Refactor

- add rejected records to sub status object (#122)
- change submission rejection to file rejection in the error reports (#119)

## v0.8.1 (2026-06-17)

### Build
- Update lxml from v4.6.4 to 6.1.1
- Update pyarrow from 17.0.0 to 23.0.1

## v0.8.0 (2026-06-10)

### Feat

- add additional fields check into csv readers (#109)

### Fix

- add greater error handling around polars and duckdb csv reader (#112)
- adjust csv header check feedback message to be more detailed

## v0.7.6 (2026-04-30)

### Fix

- ddb xml reader connection args consistent with other ddb readers
- remove default connection from ddb json reader
- remove default connection in csv reader causing hanging in multithreaded setups
- configured refdata loader to be instantiated when required without class vars #99

### Refactor

- add in backend kwargs for readers to allow reader args not determinable at config write time to be passed

## v0.7.5 (2026-04-29)

### Fix

- configured refdata loader to be instantiated when required without need for class vars (#98)

## v0.7.4 (2026-04-17)

### Fix

- fix failures not being properly audited in foundry pipeline (#94)

## v0.7.3 (2026-04-16)

### Fix

- make time format more strict to stop invalid time date flowing (#92)
- enhance duckdb casting to be less permissive of poorly formatted dates and trim whitespace

### Refactor

- integrated duckdb casting into data contract and added initial spark casting

## v0.7.2 (2026-04-02)

### Fix

- amend messaging for missing CSV fields check in ddb reader (#83)
- ensure publish audit only captures information about the indivdual submission (#77)

### Refactor

- add extra clarification to the units presented in the file size row of the error report (#81)

## v0.7.1 (2026-03-12)

### Fix

- enable passing of original_entity_override to fix instance where id cannot be sourced from current entity

## v0.7.0 (2026-03-12)

### Feat

-  add row index (#57)
- add option in csv readers to clean and null empty strings (#64)

### Fix

- add ability to strictly enforce date format in conformatteddate (#70)
- add postcode type to model gen (#69)

## v0.6.2 (2026-03-09)

### Fix

- fix issue where formattedtime type not triggering validate correctly (#54)
- fix postcode type to raise error when postcode submitted without space (#53)
- amend arrow file read to use streams
- deal with case sensitivity on file extension derivation (#50)

## v0.6.1 (2026-02-19)

### Fix

- ensure that captured errors during business rule evaluation are being captured and logged
- included submission status (with additional processing failure check) in error report population to reduce chance of incorrect status
- issue with si filename handling when the filename contains special chars

## v0.6.0 (2026-02-16)

### Feat

- added reference data loading of arrow ipc files including enhanced test coverage for reference data loaders
- Add read of arrow ipc files to reference data loaders
- Change how error messages are generated (by writing in batches). Duckdb no long relies on pandas- use of pyarrow, multiprocessing and background thread batch writing to avoid memory pressure

### Refactor

- removal of processing pool for duckdb data contract
- amended process pool to use executor supplied to duckdb pipeline/data contract rather than always instantiating new pool
- address review comments
- merging develop v06
- merging logging additions from release branch
- merge in main and resolve conflicts and linting issues
- Modified business rule step to write feedback messages in batches to increase tolerance to large files with large numbers of validation errors

## v0.5.2 (2026-02-02)

### Refactor

- allow passing of custom loggers into pipeline objects
- ensure traceback in broad exceptions
- improve the logging around dve processing errors and align reporting to module name rather than legacy name
- add sense check for text based file (#32)

## v0.5.1 (2026-01-28)

### Fix

- deal with pathing assumption that file had been moved to processed_file_path during file transformation

## v0.5.0 (2026-01-16)

### Feat

- added entity name override option in data contract error details to align with business rules

### Fix

- Amend relation to python dictionaries approach as using polars (… (#25)
- fix issue where reporting_entity resulted in key fields being removed from error reports (#23)

### Refactor

- added reporting_period_start and end attribute to submission_info model (#28)
- rename "Grouping" to "Group"
- rename the column headers for elements of the error report

## v0.4.0 (2025-12-17)

### Feat

- add persistance of error aggregates to pipeline
- add Foundry pipeline

### Fix

- issue where templated error messages would not correctly format when passing in parameter values

### Refactor

- include submission status for services passthrough

## v0.3.0 (2025-11-19)

### Feat

- new domain type formattedtime for time only data

### Refactor

- small tweak to allow use of dynamic fields in select rules

## v0.2.0 (2025-11-12)

### Refactor

- ensure dve working on python 3.10
- ensure dve working on python 3.11

### BREAKING CHANGE

- Numerous typing updates that will make this codebase unusable below python 3.9

note - this does not mean the package will work on python 3.9. Minimum working version is 3.10.

### Feat

- added functionality to allow error messages in business rules t… (#8)

### Refactor

- bump pylint to work correctly with py3.11 and fix numerous linting issues

## 0.1.0 (2025-11-10)

*NB - This was previously v1.0.0 and v1.1.0 but has been rolled back into a 0.1.0 release to reflect lack of package stability.*

### Feat

- Added ability to define custom error codes and templated messages for data contract feedback messages
- Added new JSON readers
- Added SparkCSVReader
- Added PolarsToDuckDBCSVReader and DuckDBCSVRepeatingReader
- Added quotechar option to DuckDBCSVReader

### Fix

- Fixed issues with refdata loader table implementations
- Fixed duckdb try_cast statements in data contract phase
- Allowed use of entity type in file transformation

### Refactor

- release initial dve source code
