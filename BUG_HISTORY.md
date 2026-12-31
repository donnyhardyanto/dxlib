# Fixed bugs

Entries move here from [BUG_OUTSTANDING.md](BUG_OUTSTANDING.md) when fixed, newest first.

## BUG-235: `NotDeleted` of the query builders writes `is_deleted = false` on Oracle

- **Reported**: 2026-12-31, found by reading. `NotDeleted` of `TableSelectQueryBuilder`, `TableUpdateQueryBuilder` and
  `TableDeleteQueryBuilder` wrote `is_deleted = false` for Oracle. The library makes the column as `NUMBER(1)`.
- **Cause**: the switch in `tables/query_builder` had a case with `0` for SQL Server only.
- **Confirmed**: 2026-12-31. Oracle Database 21c refuses the condition in a select, an update and a delete, with `ORA-00904:
  "FALSE": invalid identifier`. Oracle 23.26 has a SQL boolean type and accepts it. No statement changed a wrong row.
- **Fixed**: 2026-12-31, in the commit that says `Fixes BUG-235`. The three builders write `is_deleted = 0` for Oracle, as for SQL
  Server. Both versions accept it on a `NUMBER(1)`, and 23.26 also on a `BOOLEAN`. `TestNotDeletedWritesTheLiteralOfTheEngine`
  checks the condition of each builder for each engine.

## BUG-234: the check of a deleted row in `DoUpdateWithValidation` did not work for a number

- **Reported**: 2026-12-31, found by reading. `DXTable.DoUpdateWithValidation` looked at `is_deleted` of the row it read, and
  went on when the value was not a Go `bool`. MariaDB and Oracle give a number, so there the check found no deleted row.
- **Cause**: `tables/tables_table_update.go` read the value with `row["is_deleted"].(bool)` and took a failed assertion
  for "not deleted".
- **What it did not do**: the statement that reads the row has the condition `is_deleted = false`, so the database did
  not return a deleted row and the update got a 404. The check in Go is the second one.
- **Confirmed**: 2026-12-31, before the fix, with `TestDoUpdateWithValidationRefusesADeletedRow`, on a test driver that
  returns the row whatever the condition says.
- **Fixed**: 2026-12-31, in the commit that says `Fixes BUG-234`. `rowIsDeleted` (`tables/tables_table_update.go`) is the one
  place that reads the value: a `bool` as it is, and each number but 0 is deleted. A row without the column, or
  with NULL, a text or bytes in it, stops the update with an error that names the table, the column and the type.
- **What it costs**: a `DXTable` whose `is_deleted` is a text, a `DECIMAL` of MariaDB or SQL Server, or a `BIT(1)` of
  MariaDB cannot use the three updates with validation until the column has the type that the library makes. Before, they
  worked without the second check.

## BUG-233: `RedactErrorText` leaves a part of a URL password that has a `/` or an `@` in it

- **Reported**: 2026-12-30, found in the review of the masking of outbound URLs (BUG-173). `RedactErrorText`, which masks the
  cause of each error answer of `api`, leaves `ter2` of `http://ana:hun@ter2@host`, and the whole password of
  `http://ana:hun/ter2@host`.
- **Cause**: the pattern (`userInfoInURL`, `api/api_error_response.go`) stopped at the first `/` or `@`. It also needed a
  user name with no `@`, so `redis://:hunter2@host` and `smtp://ana@corp.example:hunter2@host` were not masked at all. The
  error of Go for a URL that does not parse has a part of the password a second time (`invalid port ":hun" after host`).
- **Confirmed**: 2026-12-30, before the fix, with `TestRedactErrorTextMasksTheWholePasswordOfAURL` and
  `TestRedactErrorTextMasksThePasswordInAURLParseError`.
- **Fixed**: 2026-12-30, in the commit that says `Fixes BUG-233`. The password is the text from the `:` after the user to the
  last `@` before a white space, or before the closing quote when a double quote is right before the URL. In the error
  of a URL that does not parse, all the text after that `:` goes, with or without an `@`, and so does the quoted part.
- **What stays**: the rest of a password after a white space, when no double quotes are around the URL; the rest of a
  password after a double quote that nobody escaped, when the URL is in double quotes too and a white space or one of
  `, ; : . ) ] } " \` follows that quote (`"http://ana:h",un@host"`), and the whole password when such a quote is in
  the user name (`"http://an",a:hunter2@host"`), which the old pattern masked; a password after a user name with a `/`
  that is not escaped (`http://an/a:hunter2@host`), or, with no double quotes around the URL, after a user name with a
  white space; a part of a password that the network code took for a port or a host, in an error that names it without
  the URL; and, in the error of an outbound call of `api` (`HTTPClientDo` and the functions on it), a part before a `#`
  or a `?` in a password that gives a URL with a host (`http://ana:1/34#er@host` shows `ana:1/34`), since that error
  leaves out the fragment and writes the `@` of a query as `%40`.
- **What it costs**: a URL with a port and an `@` before the next white space loses the text between them, since nothing
  tells it from a password: `http://host:8080/x,mail=bob@example.com` is `http://host:***REDACTED***@example.com`. When
  a double quote is right before the URL, as in JSON, only an `@` before the closing quote counts. In the error of a URL
  that does not parse, a URL with a port loses them also with no `@`.

## BUG-232: the tests at the limit of the locked memory fail now and then on macOS

- **Reported**: 2026-12-30, from one failed run of `TestAtTheLimitOfTheLockedMemory/Secure/key_purged_4` on macOS: `cannot
  lock 65536 bytes`, although the case left 4 pages free. The message of the test showed its two values the wrong way
  round: it said that the case went to its end, but its process had ended early.
- **Cause**: on macOS each thread takes one or two pages of the limit of the locked memory (measured on macOS 27.3.1 with
  Go 1.27.5: 6 to 10 pages with 5 threads, 66 to 70 with 45). When the Go runtime started a thread after `limitTo` had
  counted the pages, fewer were left than the case asked for. The refusal was correct, the test was not.
- **Confirmed**: 2026-12-30, before the fix, on macOS: 5 of 2500 runs of the case failed, 1 with this error and 4 with a
  call that did not return (see "What stays"). Without the fix, `TestThreadsTakeNoneOfTheLimitOfACase` fails each time.
- **Fixed**: 2026-12-30, in the commit that says `Fixes BUG-232`. `limitTo` first makes the threads that a case can need,
  and the runtime uses these. The message shows its values correctly. Only the tests changed.
- **What stays**: the first case under "What stays" of BUG-171, a call that waits for ever, can also come from such a
  thread on macOS: it starts between the check and the call of memguard, when the process has almost no locked memory
  left. The Mac of the measurement sets no limit (`ulimit -l` is `unlimited`).

## BUG-231: a stop loses the last metrics when the trace collector does not answer

- **Reported**: 2026-12-30, found in the tests of the update to OpenTelemetry v1.48.0. With the trace collector down and the
  metric collector up, a stop sends no metrics, so those since the last regular export are lost.
- **Cause**: `ShutdownOpenTelemetry` (`otel/otel.go`) stopped the traces first and the metrics after them, with one limit of
  5 seconds for both. A trace exporter that tries again uses all of it. v1.141.0 has the fault when the trace collector
  answers 503. Since OpenTelemetry v1.48.0 the exporter also tries again when nothing listens at the address.
- **Confirmed**: 2026-12-30, before the fix, with `TestShutdownSendsTheLastMetricsWhenTheTraceCollectorIsDown`.
- **Fixed**: 2026-12-30, in the commit that says `Fixes BUG-231`. Both stop at the same time, in the same 5 seconds. A limit
  for each, one after the other, would make a stop take up to 10 seconds, after which Podman and Docker kill a container
  when nothing else is set. `TestShutdownWithBothCollectorsDownStaysWithinOneLimit` holds the limit.

## BUG-230: `not_in` refuses lists that `in` accepts

- **Reported**: 2026-12-29, in the review of BUG-194. `{"op": "in", "value": [true]}` worked and `{"op": "not_in", "value": [true]}` was
  refused. `NotIn` also refused a `[]float64` and a `[]any` with Go `int` values, and its error did not say which value was wrong.
- **Cause**: each filter had its own reading of the list.
- **Confirmed**: 2026-12-29, before the fix, with `TestInAndNotInAcceptTheSameLists`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-230`. Both use `internal/jsonlist`. The error keeps its code
  `NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY` and names the column, the position and the kind of the value.

## BUG-229: PostgreSQL refuses each write of `tables` and `databases` with a salted hash

- **Reported**: 2026-12-29, found while BUG-228 was fixed, on PostgreSQL 17. An insert or update of a column with `HashFieldName` and
  a hash salt failed with `could not determine data type of parameter $3 (SQLSTATE 42P18)`.
- **Cause**: `digest(CONCAT(<salt>, $n), 'sha256')`: `CONCAT` takes any type, so the server cannot type `$n`. BUG-143 corrected the
  same text in `databases/models` only.
- **Confirmed**: 2026-12-29, before the fix, with `TestTablesLiveWritesASaltedHash` (integration) and
  `TestASaltedHashTypesItsValueOnPostgreSQL`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-229`. On PostgreSQL the value is `CAST($n AS text)`. The other engines and a
  hash with no salt are written as before. No stored data changes, since no such row could be written.

## BUG-228: the unique check does not find the value of an encrypted column

- **Reported**: 2026-12-29, in the review of BUG-198. With an encrypted column in `ValidationUniqueFieldNameGroups`, a second row
  with the same value was accepted by the creates and edits with validation, and by `InsertAuto`, which had the fault before
  BUG-198 too. When the table had no column with the name `DataFieldName`, the check failed and the answer was 500.
- **Cause**: the check searched the plain value in the column `DataFieldName`, which an encrypted write does not fill.
- **Confirmed**: 2026-12-29, before the fix, with `TestAUniqueGroupFindsTheValueOfAnEncryptedColumn` and, on PostgreSQL,
  `TestTablesLiveUniqueGroupOnAnEncryptedColumn` (integration).
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-228`. The check compares the column `HashFieldName` with the hash that the
  write stores. An edit that does not send the value compares the stored hash of its row. With no `HashFieldName` the write is
  refused with `UNIQUE_GROUP_NEEDS_HASH_FIELD_NAME`. The error text holds the mask, not the value.

## BUG-206: a list request with a wrong filter or sort order answers 500

- **Reported**: 2026-12-28, found by reading `tables` line by line. An unknown field in `filter_key_values`, `search_columns` or
  `order_by`, an unknown operator, a list of mixed values and a wrong sort direction were refused with status 500.
- **Cause**: the list and download handlers returned the refusal as a plain error.
- **Confirmed**: 2026-12-29, before the fix, with `TestAWrongListRequestHasTheStatusOfTheClient`: 8 wrong requests, 5 handlers.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-206`. The refusal is an `api.DXAPIError` with status 422 and the code
  `LIST_REQUEST_NOT_ACCEPTED`. It names the parameter and the cause, not the table. A wrong table definition stays 500.

## BUG-205: an edit or a delete of a row that is not there answers 500

- **Reported**: 2026-12-28, found by reading `tables` line by line. An edit or a hard delete through `DXRawTable` or
  `DXTableAuditOnly` answered 500 for a missing row. A read, and an edit through `DXTable`, answered 404.
- **Cause**: the row was looked up with `ShouldGetById` or `ShouldGetByUid`, which return an error for a missing row, so the check
  that answers 404 was never reached. Three functions had no such check.
- **Confirmed**: 2026-12-29, before the fix, with `TestAWriteToAMissingRowAnswers404`: 10 of 17 functions.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-205`. The lookup is `GetById` or `GetByUid`, and each function answers 404
  `RECORD_NOT_FOUND`.

## BUG-204: a write that the database refuses for a value of the client answers 500

- **Reported**: 2026-12-28, found by reading `tables` line by line. A duplicate key in an edit, or a hard delete of a row that another
  row uses, answered 500. `DoCreate` and its forms answered 409 or 422 already.
- **Cause**: `DoInsert`, `DoCreateWithValidation`, `DoCreateReturnUidWithValidation`, `DoUpdate`, `DoUpdateWithValidation`,
  `DXRawTable.DoDelete`, `RequestHardDelete` and `RequestHardDeleteByUid` returned the error of the database as it was.
- **Confirmed**: 2026-12-29, before the fix, with `TestAWriteRefusedByTheDatabaseHasTheStatusOfTheClient`: 19 functions of
  `DXRawTable`, `DXTable` and `DXTableAuditOnly`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-204`. They return the same `ErrInsertRefused` as `DoCreate`.

## BUG-203: two selects end in a panic

- **Reported**: 2026-12-28, found by reading `tables` and `databases/db` line by line. `TxSelectWithBuilderAuto` panicked with a nil
  pointer when it was the first call on a table with encrypted columns. A select with a join that is not a string, for example
  `[]builder.JoinDef`, panicked on a table with none.
- **Cause**: the first one read the connection of the table before `EnsureDatabase`. The second one took the join as a string with no
  check of its type.
- **Confirmed**: 2026-12-29, before the fix, with `TestTxSelectWithBuilderAutoAsTheFirstCall` and
  `TestSelectRefusesAJoinOfAnotherType`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-203`. The first one looks up the connection first. The second one is the
  error `JOIN_TYPE_NOT_SUPPORTED`.

## BUG-202: a select with the text FOR UPDATE does not lock the rows

- **Reported**: 2026-12-28, found by reading `databases/db` line by line. `TxShouldSelectOne(tx, nil, where, nil, nil, "FOR UPDATE")`
  read the row with no lock and no error. The select of a table with encrypted columns locked it.
- **Cause**: `SQLPartConstructSelect` compared `forUpdatePart` with `true` only.
- **Confirmed**: 2026-12-29, before the fix, with `TestSelectLocksTheRowsForATextToo`, and on PostgreSQL 18.7 with two connections.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-202`. `true` and the text `FOR UPDATE` lock the rows. `nil`, `false` and an
  empty text do not. Any other value is the error `FOR_UPDATE_NOT_SUPPORTED`.

## BUG-201: a signed envelope with a time in the future is accepted

- **Reported**: 2026-12-28, found by reading `utils/crypto/datablock` line by line. `UnpackLVPayload` opened an envelope dated a year
  ahead, so that envelope stayed valid until that date and `PayloadUnpackTTL` after it.
- **Cause**: the check of the age refused an envelope that is too old only.
- **Confirmed**: 2026-12-29, before the fix, with `TestUnpackRefusesATimeInTheFuture`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-201`. A time more than `PayloadUnpackTTL` ahead of the reader is the
  error `TIME_IN_THE_FUTURE`.

## BUG-200: an empty encryption key or hash salt is given to the database

- **Reported**: 2026-12-28, found by reading `databases` line by line. When the configuration or the secure memory held an empty key or
  salt, `TxSetSessionKey` set it in the database session, so the statements of the transaction ran with an empty key.
- **Cause**: `TxSetSessionKey` wrote the warning `resolved value is EMPTY for session key` and went on. An empty environment variable
  was an error already, and so was an empty value in the encrypted `Insert` and `Update` of `databases/models`.
- **Confirmed**: 2026-12-29, before the fix, with `TestTxSetSessionKeyRefusesAnEmptyKey`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-200`. An empty value of any source but `ModelDBKeySourceRaw` is the error
  `TX_SET_SESSION_KEY_VALUE_IS_EMPTY`, and nothing is set.

## BUG-199: values in a struct, a pointer or raw JSON are not masked, and two helpers show values

- **Reported**: 2026-12-28, found by reading `utils` line by line. `MaskForLog` and `MaskForAnswer` left a password in a struct, a
  pointer, a `json.RawMessage` or a map with keys that are not strings as it was. `json.PrettyPrint` wrote the data to the
  standard output when it could not be marshalled. The error of `json.GetBool` held the value.
- **Cause**: the walk gave such a value to the leaf masker as one value, under the name of the field that holds it. The two
  helpers put their input in a message.
- **Confirmed**: 2026-12-29, before the fix, with `TestMaskForLogWalksStructsPointersAndRawJSON`,
  `TestPrettyPrintWritesNoDataToTheStandardOutput` and `TestGetBoolErrorHoldsNoValue`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-199`. Such a value is walked as the JSON it is written as, and masked
  whole when it cannot be written as JSON. `PrettyPrint` prints nothing. The error of `GetBool` names the key and the type.

## BUG-198: a create, and an edit with validation, write a declared encrypted column as plain text

- **Reported**: 2026-12-28, found by reading `tables` line by line. On a table with `EncryptionColumnDefs`, 17 functions sent the
  value as plain text under its data name: `DoInsert`, the `DoCreate` functions and `DoUpdateWithValidation` of `DXRawTable`,
  `DXTable` and `DXTableAuditOnly`. `DoUpdate` encrypted it.
- **Cause**: they used the plain insert and update, which do not read `EncryptionColumnDefs`.
- **Confirmed**: 2026-12-29, before the fix, with `TestARequestWriteEncryptsTheDeclaredColumns`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-198`. Data with a value for an encrypted column goes to the encrypted
  statement. Other data is written by the plain statement, as before. The upsert functions do not encrypt.

## BUG-197: a select with encrypted columns leaves out a part of the join text

- **Reported**: 2026-12-28, found by reading `tables` line by line. With `INNER JOIN branch ON w.branch_id = branch.id AND
  branch.owner_id = 5` on a table with encrypted columns, the statement had the first condition only, so the result held more
  rows, and there was no error.
- **Cause**: `parseAndValidateJoinString` took the parts that its pattern matched and did not look at the rest.
  `convertJoinToQueryBuilder` ignored a join of a type that it does not know.
- **Confirmed**: 2026-12-29, before the fix, with `TestAJoinTextThatIsNotReadInFullIsRefused`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-197`. A text with an unread part is refused with
  `INVALID_JOIN_SYNTAX`, and a join of another type with `JOIN_TYPE_NOT_SUPPORTED`. The error quotes no value.

## BUG-196: an edit with validation answers the columns that the view hides

- **Reported**: 2026-12-29, found by reading `tables` line by line. `DXTable.DoUpdateWithValidation` answered the whole row of the
  table, so a caller got the columns that the view of the table leaves out, for example a password hash.
- **Cause**: after the update it read the row with `DirectShouldGetById`, which selects from the table. The other update
  functions read it from the view.
- **Confirmed**: 2026-12-29, before the fix, with `TestAnUpdateAnswersTheRowOfTheView`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-196`. The row of the answer comes from the view. The check for a
  duplicate value still reads the table.

## BUG-195: a filter list asks for other values than the caller sent

- **Reported**: 2026-12-29, found by reading `tables` line by line. A list in `filter_key_values`, plain or with the operator
  `in`: `[1, 2.5]` asked for 1 and 2, `["a", 5]` for `a` only, `[5, "a"]` for 5 only, and a null became the text `<nil>`. The
  filter of an array column cut a fraction too. No case gave an error.
- **Cause**: the code took the kind of the first value, left the values of another kind out, and converted each number with
  `int64()`.
- **Confirmed**: 2026-12-29, before the fix, with `TestAFilterListThatCannotBeAskedForIsRefused`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-195`. A list must hold only texts, or only whole numbers up to
  2^53 - 1 (JSON decoding can have rounded a larger one); a list of booleans works as before. Another list is refused with
  `FILTER_VALUE_NOT_SUPPORTED`, or `ARRAY_FILTER_VALUE_NOT_WHOLE` for an array column. The error names the column, the position
  and the kind of the value, not the value.

## BUG-194: the filter `not_in` refuses every list of a request

- **Reported**: 2026-12-28, found by reading `tables` line by line. `{"op": "not_in", "value": ["draft"]}` in `filter_key_values`
  gives `NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY`, so the operator never works for a request.
- **Cause**: `SelectQueryBuilder.NotIn` accepted `[]int64` and `[]string` only, and a JSON list is a `[]any`.
- **Confirmed**: 2026-12-29, before the fix, with `TestNotInTakesTheListOfARequest`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-194`. A `[]any` that holds only texts, or only whole numbers up to
  2^53 - 1, is accepted. A mixed list, a null and a fraction give the error as before: a value that is left out would bring
  back the rows that it excludes.

## BUG-193: an empty list of allowed values gives every row

- **Reported**: 2026-12-28, found by reading `tables` line by line. `InInt64`, `InStrings` and `ArrayContainsAnyInt64` of the table
  query builder, `InInt64`, `InStrings` and `OrInStrings` of `ConditionGroup`, and the filter operator `in` add no condition for
  an empty list. A service that limits the rows to a list of allowed ids then shows every row to a user with none.
- **Cause**: each of them returned early for an empty list. `In`, `BuildInClause` and `SQLBuildWhereInClauseStringsFor` (BUG-024)
  give `1=0`.
- **Confirmed**: 2026-12-29, before the fix, with `TestAnEmptyListOfInGivesNoRows`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-193`. All of them give `1=0`. A plain empty list in
  `filter_key_values` still means that nothing was selected, and `not_in` with an empty list excludes nothing:
  `TestAnEmptyListThatExcludesNothing`. That commit corrected the operator `in` only for the list of a request (`[]any`). An
  empty `[]string`, `[]int64` or `[]float64`, which Go code can give to `ProcessFilterKeyValues`, gives `1=0` since the second
  commit that says `Fixes BUG-193`, of the same day.

## BUG-192: with OpenTelemetry on and its setup not called, each database, Redis or HTTP call panics

- **Reported**: 2026-12-28, found by reading `redis`, `databases` and `api` line by line. `OTEL_EXPORTER_OTLP_ENDPOINT` turns
  `core.IsOtelEnabled` on. A program that does not use `app` and does not call `SetupOpenTelemetry` then panics with a nil
  pointer after its first query, Redis operation, outbound HTTP call, Vault call or request.
- **Cause**: the metric handles of `otel/metrics.go` were nil until `InitMetrics`, and their users look at `IsOtelEnabled` only.
- **Confirmed**: 2026-12-29, before the fix, with `TestMetricsCanBeRecordedBeforeSetup` and
  `TestHTTPClientWithOtelOnAndNoSetup`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-192`. The package makes the handles when the program starts. Until
  a meter provider is set, a recorded value goes nowhere.

## BUG-191: a lost connection leaves pools open, and each caller opens its own

- **Reported**: 2026-12-29, found by reading `databases` line by line. After a failed ping, the next use calls `Connect`, which
  opens a new pool and leaves the one of before open, with its connections and goroutines. Callers that do this at the
  same time open a pool each (20 callers, 20 pools), and one of them stays in use. The database can then refuse every
  client with "too many connections". `Disconnect` after a failed ping does nothing.
- **Cause**: `Connect` (`databases/database.go`) wrote the new pool over the fields of the old one and had no guard against
  callers at the same time; `Disconnect` looked at `Connected` only.
- **Confirmed**: 2026-12-29, before the fix, with `TestConnectClosesThePoolItReplaces`,
  `TestCallersThatConnectAtTheSameTimeShareOneAttempt` and `TestDisconnectAfterALostConnectionClosesThePool`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-191`. One attempt runs at a time and its callers share the result.
  The new pool replaces the old one only when it answers, and the old one is closed in the background. A late failed ping
  of the old pool does not mark the new one as lost, and the errors of a closed pool count as a connection error, so
  the statement is tried again. The tests run against a small PostgreSQL server of their own.
- **Not covered**: `TransactionBegin` has no retry, so a transaction that starts at the moment of the change can get the error
  of a closed pool. The fields of `DXDatabase` are read without a lock, as before.

## BUG-190: the start-up log shows a value that a second caller names as sensitive

- **Reported**: 2026-12-29, found by reading `configuration` line by line. When a configuration exists already,
  `NewIfNotExistConfiguration` adds the data of the caller, but its `sensitiveDataKey` has no effect and there is no message.
  A value with a name that is no credential keyword (`upstream.dsn`) is then readable in the start-up log.
- **Cause**: the branch for an existing configuration (`configuration/configuration.go`) did not use the parameter.
- **Confirmed**: 2026-12-29, before the fix, with `TestAnAddedConfigurationKeepsItsSensitiveKeys`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-190`. The names are added to `SensitiveDataKey`, each name once.

## BUG-189: the start-up log shows a password that is in a typed map or under a number key

- **Reported**: 2026-12-29, found by reading `configuration` line by line. `ShowToLog`, `AsNonSensitiveString` and the log of
  `Manager.Load` show a password that is in a `map[string]string` or a `[]map[string]any` which code put in the data, and one
  that is in a YAML map with a key that is not text (`ports: {1: {password: ...}}`).
- **Cause**: `maskConfigValue` (`configuration/configuration.go`) looked into `map[string]any` and `[]any` only, and copied each
  other type as it is. YAML decodes a map with a number key as `map[any]any`.
- **Confirmed**: 2026-12-29, before the fix, with `TestFilterSensitiveDataWalksTypedContainers` and
  `TestFilterSensitiveDataWalksAYAMLMapWithNumberKeys`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-189`. Maps and lists of every type are masked.
  `TestFilterSensitiveDataKeepsPlainTypedValues` holds what stays the same. A struct, or a pointer to one, is still copied
  as it is.

## BUG-188: a filter finds out the value of a column that the table does not name

- **Reported**: 2026-12-29, found by reading `tables` line by line. On a table with no `FilterableFieldNames`, a filter with
  `eq` on a column that no list of the table names is refused, but `gt`, `gte`, `lt`, `lte`, `between`, `like_any`, `is_null`,
  `not_null`, `not_empty` and `not_null_and_not_empty` are accepted. With `gt` on such a column, step by step, a caller
  finds out its value.
- **Cause**: `applyOperatorFilter` (`tables/tables_raw_table.go`) writes the condition of these operators itself. The others go
  through a method of the query builder, which calls `CheckFieldExist`.
- **Confirmed**: 2026-12-29, before the fix, with `TestEveryFilterOperatorRefusesAColumnNoListNames`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-188`. `applyOperatorFilter` calls `CheckFieldExist` first, for every
  operator. `TestEveryFilterOperatorAcceptsAColumnAListNames` holds what stays the same.

## BUG-187: a placeholder whose key is not in Vault gives a wrong secret and no error

- **Reported**: 2026-12-29, found by reading `vault` line by line. `VaultMapString` returns `VAULT:REDIS_PASS` as it is when
  Vault has no such key. When Vault has the key `DB` only, `VAULT:DB_PASS` becomes the value of `DB` with `_PASS` behind it.
  Both give no error, so a wrong text is used as the password, and the second one sends the secret of another key to
  the server that is signed in to.
- **Cause**: `VaultMapString` (`vault/vault.go`) replaced the keys that Vault has, and did not look for a placeholder that was
  left or cut. `VaultMapping` refuses a missing key.
- **Confirmed**: 2026-12-29, before the fix, with `TestVaultMapStringRefusesAKeyThatIsNotThere`.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-187`. The name after the prefix (letters, digits, underscores)
  must be a key. The error names the missing key and the path, and no secret.
  `TestVaultMapStringKeepsTheTextAroundAPlaceholder` holds what stays the same. One case stays: with `DB` and no
  `DB-MAIN`, `VAULT:DB-MAIN` gives the value of `DB` with `-MAIN` behind it, since `-` and `.` can also follow a placeholder.

## BUG-186: a delete builder with no condition deletes every row of the table

- **Reported**: 2026-12-29, found by reading `databases/db/query` line by line. `DeleteWithDeleteQueryBuilder2` and
  `TxDeleteWithDeleteQueryBuilder2` send `DELETE FROM <table>` for a builder with no condition. Code that adds a
  condition only when a value is there then deletes every row, with no error. `DeleteWithBuilder`,
  `TxDeleteWithBuilder` and their `Auto` forms in `tables` do the same. `ModelDBTable.Delete` with an empty `where`
  sends `DELETE FROM <table> WHERE `, which the database refuses.
- **Cause**: `databases/db/query/delete_query.go`, `delete_tx_query.go` and `databases/models/database_model_table.go` had no
  check of the condition. BUG-141 added one to every update, and `db.Delete` had one.
- **Confirmed**: 2026-12-29, before the fix, with `TestBuilderDeleteRefusesAnEmptyWhere` and
  `TestDeleteRefusesAnEmptyWhere` on the four database types.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-186`. Each of them refuses it before anything is sent, with
  `DELETE without WHERE clause is not allowed` and the name of the table.

## BUG-185: the error of a failed SELECT holds the values that were searched for

- **Reported**: 2026-12-29, found by reading `databases/db` line by line. When the database refuses a SELECT or the count of
  a raw query, the error holds every value of the WHERE as it is: a session token, an email, an identity number. The
  error is logged, and the 500 answer of the API shows it to the caller. The answer masks a token in most cases, and no
  personal data.
- **Cause**: `BaseSelect` (`databases/db/select.go`) and `RawCount` (`databases/db/raw_query.go`) wrote the values into the
  text of the error. INSERT, UPDATE, DELETE and UPSERT use `DBOperationError`, which masks the values of sensitive names
  and which `api` takes out of an answer.
- **Confirmed**: 2026-12-29, before the fix, with `TestAFailedSelectNamesNoWhereValue` and
  `TestAFailedRawCountNamesNoArgumentValue` on the four database types, and with
  `TestAFailedSelectShowsTheCallerNoSearchedValue` for the answer.
- **Fixed**: 2026-12-29, in the commit that says `Fixes BUG-185`. A failed SELECT gives a `DBOperationError`. The error of
  `RawCount` holds the names of the arguments only.

## BUG-184: a read of a table model gives values under the names of other columns

- **Reported**: 2026-12-28, found by reading `databases/models` line by line. `ModelDBTable.SelectOne` and `SelectMany` can
  give a value under the name of another column, with no error, when two fields have the same `Order` (0 when it is not
  set).
- **Cause**: `getOrderedFields` (`databases/models/database_model_table.go`) sorted the fields of a map by `Order` only, so
  fields with the same `Order` came in a random order. A read calls it for the column list and again for the result, and
  the two lists could differ.
- **Confirmed**: 2026-12-28, before the fix, with `TestSelectReadsFieldsOfEqualOrderUnderTheirOwnNames`: most of 50 reads
  gave a value under a wrong name.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-184`. Fields with the same `Order` are sorted by name.

## BUG-183: a stop signal cuts the requests that still run

- **Reported**: 2026-12-28, found by reading `api` line by line. When a service gets SIGTERM or an interrupt, the server
  does not wait for the requests that still run: the process ends and the callers get a broken connection. A handler
  that saves in more than one step can stop between two steps.
- **Cause**: the signal ends `core.RootContext`, and `StartShutdown` (`api/api.go`) gave that ended context to
  `http.Server.Shutdown`, which waits until its context ends.
- **Confirmed**: 2026-12-28, before the fix, with `TestAStopWaitsForARunningRequest`: the stop was done while the request
  still ran.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-183`, for an API that sets `shutdown-timeout-sec`
  (`DXAPI.ShutdownTimeoutSec`). Without the setting a stop signal works as before, so a service of today sees no change.
  A value below 0 in the configuration stops the start (`TestApplyConfigurationsRefusesASettingOfAnotherType`).

## BUG-182: a number in a `map-string-string` parameter gets an exponent

- **Reported**: 2026-12-28, found by reading `api` line by line. A client that sends a number in a parameter of the type
  `map-string-string` gets it changed to a text. The number 12345678 became `1.2345678e+07`, so a service that keeps
  the text as an id does not find it again. Numbers below 1000000 were correct.
- **Cause**: `resolveValue` (`api/api_endpoint_request_parameter_value.go`) wrote the decoded float64 with `%v`, which
  uses an exponent from 1e+06 up and below 1e-04.
- **Confirmed**: 2026-12-28, before the fix, with `TestMapStringStringKeepsTheDigitsOfANumber`: the value was
  `map[id:1.2345678e+07 on:true ratio:0.5]`.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-182`. A number is written with its digits and without an
  exponent. A number above 2^53 - 1 is rounded when the JSON is read, before this code, as it was.

## BUG-181: the temporary file of a large upload stays on the disk

- **Reported**: 2026-12-28, found by reading `api` line by line. A multipart request with more than 10 MiB of files is
  written to temporary files. When OpenTelemetry or New Relic is on, or an `OuterMiddleware` hands on a copy of the
  request, these files stay after the answer. The disk fills up, and the content of the uploads stays on it.
- **Cause**: net/http deletes the files of the request that it made. Tracing and a middleware give the handler a copy of
  the request (`WithContext`), and `ParseMultipartForm` sets the form on the copy only.
- **Confirmed**: 2026-12-28, before the fix, with `TestMultipartFilesOfACopiedRequestAreDeleted`: one file was left 3
  seconds after the answer.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-181`. `routeHandler` (`api/api.go`) deletes the files of the
  request that it used, also after a panic. A failed delete is logged as a warning.

## BUG-180: an error of an audit hook or of a shutdown leaves no line in the log

- **Reported**: 2026-12-28, found by reading `api` line by line. When `OnAuditLogStart`, `OnAuditLogUserIdentified` or
  `OnAuditLogEnd` returns an error, the audit log misses an entry and no log line says so. When the shutdown of an API
  fails, for example because a request still runs and the context has ended, the log says only that it is done.
- **Cause**: `routeHandler` (`api/api.go`) wrote the error of a hook into the error of the request, where the next step
  replaced it. The goroutine of `StartAll` kept the first shutdown error and returned nil.
- **Confirmed**: 2026-12-28, before the fix, with `TestAuditHookErrorsAreLogged` and `TestAShutdownErrorIsLogged`: none of
  the four errors was in the log.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-180`. An error of a hook is logged as an error and does not
  refuse the request. A failed shutdown is logged as a warning.

## BUG-179: a request that panicked is traced and counted with status 0

- **Reported**: 2026-12-28, found by reading `api` line by line. When a handler panics, the caller gets 500, but the
  `route_end` line of the execution trace and the request metric have status 0, the line has no error, and the trace
  is not marked as failed. A monitor that counts the answers with 500 does not see the panic.
- **Cause**: in `routeHandler` (`api/api.go`) the deferred `route_end` step ran before the deferred recovery, which sets
  the status and the error.
- **Confirmed**: 2026-12-28, before the fix, with `TestAPanicIsTracedWithItsStatus`: the `route_end` line of a request
  that got 500 had no status 500 and no text of the panic.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-179`. The recovery runs before `route_end`, and once more after
  it for a panic in `route_end` itself.

## BUG-178: an answer that JSON cannot hold gives an empty 200, and a refusal of that kind lets the handler run

- **Reported**: 2026-12-28, found by reading `api` line by line. When the body given to `WriteResponseAsJSON` holds a value
  that JSON does not have (NaN, an infinity, a channel), the caller gets an empty 200 and the log has one warning. When
  a middleware refuses a request with such a body, the handler runs for the refused caller.
- **Cause**: `WriteResponseAsJSON` (`api/api_endpoint_request.go`) returned after the warning and wrote no answer, so
  net/http sent its default 200. `ResponseHeaderSent` stayed false, which the route handler reads as "not refused".
- **Confirmed**: 2026-12-28, before the fix, with `TestAnAnswerThatCannotBeMarshalledIsA500`: the status was 200 with an
  empty body, and the handler ran after a refusal with 403.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-178`. The failure is logged as an error and answered with 500,
  `INTERNAL_SERVER_ERROR`, the cause and the `error_log_ref`.

## BUG-177: a getter hides the error of a missing mandatory parameter

- **Reported**: 2026-12-28, found by reading `api` line by line. `GetParameterValueAsString`,
  `GetParameterValueAsNullableString` and `GetParameterValueAsNullableInt64` answer the caller with 422 when a mandatory
  parameter has no value, and return no error. `GetParameterValueAsBool` does so when a default is given. The handler
  goes on with an empty value or with the default. The severity is low: dxlib refuses a request without a mandatory
  value before the handler runs, so only a service that makes the entry in `ParameterValues` itself reaches this.
  Second fault: the message of a default of the wrong type shows an empty value in place of the default.
- **Cause**: the getters (`api/api_endpoint_request_get_parameter_value.go`) looked at `isExist` and did not look at the
  error of `GetParameterValueAsAny`. The message printed the result of the failed type check.
- **Confirmed**: 2026-12-28, before the fix, with `TestAGetterReturnsTheErrorOfAMissingMandatoryParameter`: each of these
  getters gave the status 422 and a nil error. `TestAGetterNamesTheDefaultOfTheWrongType`: the message for the default
  4711 ended in `k=` or `k=0`.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-177`. The getters return the error first, also when a default
  is given, and the message shows the default.

## BUG-176: a broadcast on the endpoint that a service keeps reaches no WebSocket client

- **Reported**: 2026-12-28, found by reading `api` line by line. `WSBroadcast` on the endpoint that `NewWSEndPoint`,
  `NewEndPoint`, `FindEndPoint` or `FindEndPointByURI` returned gives 0, and `WSClients` gives an empty list, while
  clients are connected. No error and no log line says why. Inside a handler of the endpoint both work.
- **Cause**: these functions return a copy of the endpoint, and the server uses a copy too. The set of clients was made at
  its first use (`wsClientSetEnsure`, `api/api_endpoint_websocket.go`), so each copy made its own.
- **Confirmed**: 2026-12-28, before the fix, with `TestABroadcastReachesTheClientsOfTheServedEndPoint`: the returned and
  the found endpoint delivered to 0 clients with one client connected.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-176`. The set is made when the endpoint is registered, and at
  the start of the API for an endpoint that a service adds to `EndPoints` itself. All later copies share it.

## BUG-175: a WebSocket connection stays open after a panic in its handler

- **Reported**: 2026-12-28, found by reading `api` line by line. When `OnWSMessage`, `OnWSOpen`, `OnWSClose` or `OnWSLoop`
  panics, the panic is recovered and logged, and the connection stays open with nobody who reads it. The client waits
  for ever, and each panic leaves one open connection in the process.
- **Cause**: `handleWebSocket` (`api/api_endpoint_websocket.go`) closed the connection in its last line, which a panic
  skips. net/http does not close it: the upgrade took the connection over.
- **Confirmed**: 2026-12-28, before the fix, with `TestAPanicInAWebSocketHandlerClosesTheConnection`: the connection was
  still open 3 seconds after the panic.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-175`. The connection is closed in a deferred call.

## BUG-174: a WebSocket endpoint hides the reason of a refusal and gives its checks no headers

- **Reported**: 2026-12-28, found by reading `api` line by line. On an endpoint of type `EndPointTypeWS`:
  1. When a middleware or `OnExecute` returns an error and wrote no answer, the caller gets an empty 200 and the log has
     no line. The WebSocket is not opened.
  2. `EffectiveRequestHeader` is empty while the middlewares run. A session check that reads `Authorization` there, as it
     does for an HTTP endpoint, refuses each caller.
  3. The audit log gets the status 0 for an opened WebSocket and for a call that is no WebSocket handshake.
- **Cause**: `handleWebSocket` (`api/api_endpoint_websocket.go`) runs in place of the steps of an HTTP endpoint. It dropped
  the errors, did not fill the headers and did not record the status of the upgrade.
- **Confirmed**: 2026-12-28, before the fix, with `TestAWebSocketRefusalIsAnsweredAndLogged`,
  `TestAWebSocketMiddlewareSeesTheRequestHeaders` and `TestAFailedWebSocketUpgradeIsRecordedWithItsStatus`.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-174`. The errors are logged and answered as those of an HTTP
  endpoint, the headers are filled before the middlewares, and the status of the upgrade is recorded: 101, or the
  status of the refusal.

## BUG-173: `api` writes passwords and tokens in refusals, in the log of outbound calls and in request dumps

- **Reported**: 2026-12-28, found by reading `api` line by line. Three places write a secret as it was sent:
  1. A refusal of a parameter named `password`, `pin`, `otp` or `token`, for 15 parameter types. For the check for SQL
     injection, an email, a phone number, a tax number, a timestamp and a JSON type the value is in the log and in the
     answer to the caller. For a number, a date and a time it is in the log.
  2. An outbound call (`HTTPClientDo`, `HTTPClientDoBodyAsJSONString`, `HTTPClient`, `HTTPClient2`,
     `ProxyHTTPAPIClient`): the Debug lines have the query, the request body and the response body. When the call fails,
     the error that the service gets, and its log line, have the query. The answer to the caller was masked.
  3. The dump of a request whose JSON body is a text, or an array of texts, outside an object.
- **Cause**: the other refusals mask the value by the name of the parameter (`maskedForMessage`); these did not. The dumps
  of an outbound call masked the headers only. A JSON text outside an object has no field name, and was written.
- **Confirmed**: 2026-12-28, at the commit before the fix, with `TestARefusalNeverShowsTheValueOfASecretParameter`,
  `TestAnOutboundCallIsLoggedMasked`, `TestAFailedOutboundCallNeverShowsASecretOfItsURL` and
  `TestRequestDumpLeavesOutABareJSONValue`.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-173`. The refusals go through `maskedForMessage`. The query,
  the URL, the body and the error text of an outbound call are masked by field name, and a body that is not JSON or a
  form is written as its size and type. Of a JSON text or number without a field name, the value is left out.
- **Completed**: 2026-12-30. The first fix masked the user part of a URL with a text pattern, so a password with `/`, `#`,
  `?`, `%`, `@` or a space that was not escaped, a password without a user name, and a token given as the user name were
  still written, in the Debug line or in the error and the answer. Confirmed before the change with
  `TestAnOutboundCallNeverShowsAnUnescapedPasswordOfItsURL` and `TestRedactURLForLog`. Now the user part comes from the
  parsed URL. For a URL that does not parse, the error has a reason without a part of the URL, and so
  has a query or a form that does not parse (`TestAQueryOrFormThatDoesNotParseShowsNoPartOfAValue`). A URL without a
  host, for example `http:/ana:hunter2@host/x`, is masked as one that does not parse, also in the request line of the
  Debug dump. One case stays: a password or a token with a `/`, `?` or `#` that is not escaped can still give a URL that
  parses and has a host, for example `http://ana:12/34@host`, and is then written as the address that it names.

## BUG-172: the handler runs for a refused caller when the refusal cannot be encrypted

- **Reported**: 2026-12-28, found by reading `api` line by line. On an endpoint of type `EndToEndEncryptionV2`, `V3` or
  `V4`, a middleware writes a refusal (for example 401 `SESSION_EXPIRED`) and returns no error. When that answer cannot be
  encrypted, or its pack hook is not set, the caller gets an empty 400 or 422 and the handler runs all the same, so its
  data changes are done for a caller that was refused. The audit log gets the status 0 or 200.
- **Cause**: the failure exits of `WriteResponseAsBytes` (`api/api_endpoint_request.go`) sent the status and did not set
  `ResponseHeaderSent` and `ResponseStatusCode`. The route handler reads the first one to know that a middleware has
  answered.
- **Confirmed**: 2026-12-28, with `TestAnEncryptedRefusalThatCannotBePackedStillStopsTheHandler` at the commit before the
  fix: the handler ran once in each of the 6 cases (3 endpoint types; the hook fails, the hook is not set).
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-172`. A failed encryption counts as the answer of the request:
  each of these exits goes through `answerPackFailure`, which records the answer and its status. The caller gets the same
  status as before.

## BUG-171: `secure_memory` waits for ever when the process reaches its limit of locked memory

- **Reported**: 2026-12-27, found in the review of BUG-164's fix. When the process has almost no locked memory left
  (`ulimit -l`), `Get`, `Use`, `SecureValue.Resolve`, `StoreEnclave` or `Secure` of a secret in an Enclave does not
  return. Every later call that needs the manager then waits too, also `DestroyAll`, which `app.Stop()` calls, and also
  after the limit is raised. Only a restart of the process ends it.
- **Cause**: memguard v0.23.0, its newest version. `Coffer.View` makes a buffer while it holds the lock of the key, and
  `getOrCreateKey` makes three while it holds the lock around the key. When the memory of such a buffer cannot be locked,
  memguard purges before it panics, and the purge waits for the lock that its own goroutine holds. The manager holds its
  own lock during the call, so its other calls wait behind it.
- **Confirmed**: 2026-12-28, with `TestAtTheLimitOfTheLockedMemory` and `TestDestroyAllWhileACallWaits`.
- **Fixed**: 2026-12-28, in the commits that say `Fixes BUG-171`. Before each call of memguard that needs memory for the
  data or the key, the package locks as much memory and gives it back. When that fails, the call returns
  `SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY` with the key, the size and the cause, and memguard is not called, so
  no secret is lost. One lock of the package covers the check and the call, so that calls of this package do not take the
  memory of one another. The manager is not locked while memguard locks memory, so `DestroyAll` returns. For that,
  `Store` makes the new buffer before it destroys the old one. `Store` does not return the error: when its check fails, it
  destroys the old buffer first and calls memguard.
- **What stays**: two cases still wait for ever. In both, `Get` of a secret stored with `Store`, `Exists`, `Delete` and
  `DestroyAll` return.
  - A call of this package waits, because code outside it locked the last memory between the check and the call. Later
    calls that need memguard to lock memory wait behind it.
  - A call of memguard from outside this package waits at the limit. A later call for an Enclave returns the error while
    there is too little memory, and waits too when there is enough. `Store` waits when it gets no memory. With memory,
    `Store`, and `Use` of a secret stored with `Store`, work until a call for an Enclave waits: then they wait behind it.

  `Store` returns no error at the limit: memguard panics and destroys every secret. The way to avoid all this is a limit
  that is high enough.

## BUG-170: a failed Vault read puts the text of the server into the OpenTelemetry span

- **Reported**: 2026-12-27, found by reading the code after BUG-165. With OpenTelemetry on, a failed read of
  `DXHashicorpVault` writes the text of its error into the status of its span. That text has the URL and what the server
  or a proxy in front of it wrote; when the answer is not JSON, it has the whole answer.
- **Cause**: `vaultOtelStart` (`vault/vault.go`) set the status to the text of the error.
- **Confirmed**: 2026-12-28, with the test in `vault/span_status_test.go` at the commit before the fix.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-170`. `spanErrorText` writes the status from the operation and
  the HTTP status, a network or context error, or the Go type of any other error.
- **What stays**: the returned error and the log have the URL and the text of the server, as before. The attribute
  `vault.path` stays: it is the path that the configuration of the service names, the same for each read, and it says
  which read failed. The address of the server stays too.

## BUG-169: the path of a request or of an outbound call is in the OpenTelemetry span

- **Reported**: 2026-12-27, found by reading the code after BUG-167. With OpenTelemetry on, the span of an `api` endpoint
  has the path of the request in `http.url`, so an object name or an id in a path reaches the traces. More people read
  the traces than the data.
- **Cause**: `routeHandler` (`api/api.go`) wrote `r.URL.Path` into `http.url`. `otelhttp`, which `StartAndWait` puts
  around the server, writes the same path into `url.path` of its own span, also for a request that no endpoint takes.
  When the mux redirects a `CONNECT` request to the final slash, it gives the path as the pattern of the request, and
  `otelhttp` writes the pattern into the name of its span and into `http.route` of its metrics.
  `httpClientOtelStart` (`utils/http/client/client.go`) wrote the URL with its path into `http.url`, and the text of the
  error, which repeats the URL, into the status.
- **Confirmed**: 2026-12-28, with the tests in `api/api_span_path_test.go` and `utils/http/client/span_path_test.go` at
  the commit before the fix: the path was in the span of the endpoint, in the span of the server for a raw handler, a
  redirect, an `OPTIONS` request, a 404, a 405 and a 500, and in the span of an outbound call. The
  `CONNECT` cases of the first test, at the commit before their fix, had the path in the name of the span and in the
  metrics.
- **Fixed**: 2026-12-28, in the commits that say `Fixes BUG-169`. `http.url` of the endpoint is its registered URI.
  `url.path` is a fixed text: `otelhttp` has no option that leaves it out, but an attribute given to it comes after its
  own, and the last value of a key stays. `withoutConnectPattern` takes the pattern off each `CONNECT` request before
  `otelhttp` reads it, so the name of that span is `CONNECT`. The span of an outbound call has the scheme and the
  host, and its status has the method and a network or context error, or the Go type of any other error.
- **What stays**: the returned error and the logs have the path, as before. The registered URI, the host, the address of
  the client and its `User-Agent` stay in the spans. Spans that a collector stored before the update still have the paths.

## BUG-168: the spans and the metrics of each database engine say `postgresql`

- **Reported**: 2026-12-27, found by reading the code after BUG-166. With OpenTelemetry on, a call on MariaDB, SQL Server
  or Oracle has `db.system = postgresql` in its span and in its metrics, so the traces name a wrong engine.
- **Cause**: `dbOtelStart` (`databases/db/otel.go`) wrote the fixed text `postgresql` into `db.system` and
  `peer.service` of the span, and into `db.system` of the metrics.
- **Confirmed**: 2026-12-28, with the tests in `databases/db/otel_engine_test.go` at the commit before the fix.
- **Fixed**: 2026-12-28, in the commit that says `Fixes BUG-168`. `dbOtelEngine` gives the value that OpenTelemetry
  defines for the engine of the driver name. `DbOtelStart` gets no driver name, so it writes `other_sql`.
- **What stays**: MySQL and MariaDB have one Go driver, `mysql`, and dxlib reads it as MariaDB, so a MySQL server is
  `mariadb` too.

## BUG-167: a failed upload or download puts the path of the object into the OpenTelemetry span

- **Reported**: 2026-12-27, found by reading the code of v1.141.0. With OpenTelemetry on, a failed `UploadStream` or
  `DownloadStream` of `DXObjectStorage` writes the text of its error into the status of its span. That text has the
  bucket and the path of the object. A path can say whose object it is and what is in it, and more people read the traces
  than the objects.
- **Cause**: `otelStartNamed` (`object_storage/object_storage.go`) set the status to the text of the error. For an upload
  this is the returned error, which names the path. For a download it is the error of the S3 client, which names the bucket
  and the key and has the message of the server. A tag that is refused, and the text of a body that cannot be read, were
  in it too.
- **Confirmed**: 2026-12-27, with the tests in `object_storage/span_status_test.go` at the commit before the fix: the
  path was in the span of a refused upload, of an upload whose connection closes or whose body cannot be read or is too
  short, and of a refused download.
- **Fixed**: 2026-12-27, in the commit that says `Fixes BUG-167`. `spanErrorText` (`object_storage/span_status.go`)
  writes the status from the operation and the S3 operation with its HTTP status and error code, a network or context
  error, the name that the S3 client gives its own error, or the Go type of any other error. An error code that is not in
  the list of known codes is left out, since a server can write any text there. `UploadStream` gives the span the cause of
  the error, because the error for a refused upload does not keep it.
- **What stays**: the returned error and the log have the bucket and the path, as before. The name of the bucket and the
  address of the server stay in the span as attributes. Spans that a collector stored before the update still have the
  paths.

## BUG-166: a database call puts the values of a row and of the SQL text into the OpenTelemetry span

- **Reported**: 2026-12-27, found by reading the code of v1.141.0. With OpenTelemetry on, a failed database call writes
  the text of its error into the status of its span. A server quotes the value it refuses in that text (MariaDB:
  `Duplicate entry '<value>' for key`), so an email address or a name can reach the traces. More people read the traces
  than the data.
- **Cause**: `DbOtelStart` (`databases/db/otel.go`) set the status to the text of the returned error, which has the text
  of the server and the SQL text. It also wrote the SQL text as it was into the attribute `db.statement`, for a call that
  succeeds too, so a value that is written in the SQL text was in the span. The attribute `db.sql.table` was read from
  that text, so a word after "from" in a value could become the name of the table. sqlx puts all arguments into the
  error of a named parameter that is missing.
- **Confirmed**: 2026-12-27, with the tests in `databases/db/otel_span_test.go` at the commit before the fix: the value
  was in the span for `RawExec`, `RawTxExec`, `RawQueryRows`, `RawTxQueryRows`, `BaseQueryRows2` and
  `TxBaseQueryRows2`, with the error types of all four drivers.
- **Fixed**: 2026-12-27, in the commit that says `Fixes BUG-166`. `dbOtelErrorText` (`databases/db/otel_status.go`)
  writes the status from the operation and the error code of the server, a network or context error, a fixed text of Go
  or of a driver, or the Go type of any other error. `dbOtelMaskStatement` (`databases/db/otel_statement.go`) writes `?`
  in place of each text and number of the SQL text and leaves out the comments; it cuts the statement where the text
  cannot be read without doubt. Some statements take a word without quotes as a value. So `?` also stands for the value
  of a setting (`SET x = word`, `SET ROLE word`), the statement is cut before the password after `IDENTIFIED BY`, and on
  SQL Server it is cut before the arguments of a procedure call, with `EXEC` or without it (`p word`), and before the
  parameters of a procedure or function that is created. A text in double quotes is `?` on SQL Server too, since
  `QUOTED_IDENTIFIER OFF` makes it a text. `db.sql.table` is read from the masked text. The new `DbOtelStartForDriver`
  takes the driver name, since the engines do not read all quotes in the same way.
- **What stays**: the returned error has the text of the server and the SQL text, as before, and the debug log has the SQL
  text. A program that logs the error writes both into its log. Names of tables and columns, `true`, `false`, `null`,
  placeholders and network addresses stay in the span. Spans that a collector stored before the update still have the
  values.

## BUG-165: a failed `redis` call puts the key into the OpenTelemetry span

- **Reported**: 2026-12-27, found by reading the code of v1.141.0. With OpenTelemetry on, a failed `Set`, `Get`, `GetEx`,
  `MustGet` or `Delete` of `redis` writes the key into the status of its span. The key of a session or a token is
  often enough to use it, so a reader of the traces could take a live session.
- **Cause**: `redisOtelStart` (`redis/redis.go`) set the status to the text of the returned error, and that text names
  the key. The cause in the error can hold the key too, and the value: a server that does not know a command (`GETEX`
  before Redis 6.2, or a command that is renamed) answers with the arguments, and go-redis quotes a reply it cannot
  read.
- **Confirmed**: 2026-12-27, with `TestAFailedCallPutsNoKeyIntoTheSpan` at the commit before the fix: the key was in the
  span for all five calls, and the value of `Set` too when the server repeated the arguments. Valkey 9.1.3 with `GETEX`
  and `SET` renamed answers `ERR unknown command 'SET', with args beginning with: '<key>' '<value>'`.
- **Fixed**: 2026-12-27, in the commit that says `Fixes BUG-165`. `spanErrorText` (`redis/span_status.go`) writes the
  status from the operation and from texts that cannot hold a key or a value: the code of a server error, a network or
  context error, a fixed text of go-redis, or the Go type of any other error. The returned error does not change.
- **What stays**: the returned error names the key, and a server that repeats the arguments of `SET` puts the value into
  it. A program that logs this error writes both into its log. Spans that a collector stored before the update still
  have the keys.

## BUG-164: a purge of memguard while `secure_memory` decrypts a secret can end the program

- **Reported**: 2026-12-27, found with a stress run after BUG-162. When `memguard.Purge` runs while `Get`, `Use` or
  `SecureValue.Resolve` decrypts a secret stored with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`, the program
  can end.
- **Cause**: in memguard v0.23.0, its newest version, `Enclave.Open` uses its buffers without their locks. A purge then
  makes it panic (`ErrBufferTooSmall`, `ErrInvalidKeyLength`, `ErrCofferExpired`), or read or write memory that the
  purge gave back. The second is a `fatal error: fault`, which a recover does not stop.
- **Confirmed**: 2026-12-27, with `TestAPanicOfMemguardInTheOpenIsAnError` at the commit before the fix, and with stress
  runs of 15 seconds: with a recover alone, 4 of 8 runs ended with the fault.
- **Fixed**: 2026-12-27, in the commit that says `Fixes BUG-164`. While `Enclave.Open` runs, and only then, a panic and a
  memory fault become the error `SECURE_MEMORY_ENCLAVE_OPEN_ERROR` with the key and the cause. Before the change, 5
  stress runs with the same protection in the test caught 258 panics and 15 faults in 148581 reads. With the change, 3
  runs gave 255 errors for panics in 108619 reads, and met no fault. No run ended and no read gave wrong data.
- **What stays**: a panic of memguard purges again, so secrets stored after the first purge are lost too. After a fault,
  a decrypted copy can stay in normal memory until it is reused. A write of memguard to memory that the system has
  already given to other code is not seen. The way to avoid all three is not to purge while a read runs.
  When memory cannot be locked for a buffer of the key of memguard, `Enclave.Open` does not panic but waits for ever
  for a lock that it holds itself (fixed with BUG-171).

## BUG-163: `secure_memory` `Get` of a stored buffer can give a partly erased secret when memguard purges during the read

- **Reported**: 2026-12-27, found by reading the code at `9f6d2de`, after BUG-162. A purge of memguard during `Get` of a
  secret stored with `Store` or `StoreFromVault` can give a secret of which a part is zero bytes, and no error. The read
  can also be a memory fault that ends the program.
- **Cause**: `Get` (`secure_memory/secure_memory.go`) checked that the buffer still existed, then copied its data
  without the lock of the buffer, while a purge wipes the data and then gives the memory back.
- **Confirmed**: 2026-12-27, at the commit before the fix, with `TestGetDuringAPurge` under `-race`: 112403 of 262144
  bytes were not of the secret, and there was no error. The memory fault was not seen for `Get`; the same pattern in
  the old `Use` gave it (BUG-162).
- **Fixed**: 2026-12-27, in the commit that says `Fixes BUG-163`. `Get` copies the data under the lock of the buffer, as
  the reads of BUG-162 do: the whole secret, or `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED` with the key.

## BUG-162: `secure_memory` can give empty data and no error when memguard purges during a read

- **Reported**: 2026-12-26, found by reading the code at `514fcb8`. `memguard.Purge` can run at any moment, and memguard
  also runs it before a panic of its own. When it runs between two steps of a read, `Get` of a secret stored with
  `StoreEnclave`, `StoreEnclaveFromVault` or `Secure` returns empty data and no error, and `Use` of any secret calls
  its function with empty data.
- **Cause**: in `secure_memory/secure_memory.go`, `Get` reads the buffer that `Enclave.Open` returned, and `Use` reads
  the buffer it made for the function, without a check that the buffer still exists. `Use` checks the stored buffer
  before it copies it, not while it copies it.
- **Confirmed**: 2026-12-27, at the commit before the fix, with tests that purge between the opening of the data and its
  read: `TestGetOfAnEnclavePurgedAfterTheOpen`, `TestUsePurgedAfterTheOpen` and `TestOwnBufferOfAPurgedBuffer`.
- **Fixed**: 2026-12-27, in the commit that says `Fixes BUG-162`. The data is read under the lock of its buffer, which a
  purge waits for, so the read gives the whole secret or `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED` with the key. `Use`
  then does not call its function. A purge while that function runs still takes its memory away (LIBRARY.md,
  `secure_memory`). `TestUseDuringAPurge` runs a purge beside `Use`.

## BUG-161: `api` drops a setting of the wrong type, and the default is used without a message

- **Reported**: 2026-12-25, found by reading the code at `dd82ef3`. In the configuration of an API, a value that
  cannot be read gives the default. For `enable-browser-security-headers` the security headers then stay off, and for
  `omit-server-error-cause` a 5xx answer still carries the cause. The same holds for `problem-details`,
  `problem-type-base-uri`, `echo-raw-request`, `writetimeout-sec` and `readtimeout-sec`.
- **Cause**: `DXAPI.ApplyConfigurations` (`api/api.go`) reads them with `utils/json.GetBoolWithDefault` and
  `GetNumberWithDefault`, which put the default in place of any error, and drops the error of `GetString`.
- **Confirmed**: 2026-12-26, with the tests of `api/api_config_types_test.go` at the commit before the fix: an array,
  an object and `null` for each setting, an unknown text for a true or false, a text (`"30"` too), a bool and a fraction
  for a timeout, and a number and a bool for `problem-type-base-uri` each let the start go on. The text `true` was
  never dropped: `utils/json.GetBool` reads it as true.
- **Fixed**: 2026-12-26, in the commit that says `Fixes BUG-161`. A key that is present and cannot be read stops the
  process with `API_CONFIG_ERROR`, which names the configuration, the API, the key and the type, and never the value.
  Every form that was read before is still read, and an absent key gives the default.
  `TestApplyConfigurationsRefusesASettingOfAnotherType` checks the stop, `TestApplyConfigurationsReadsItsSettings` the
  values that are read.

## BUG-160: `secure_memory` gives empty data and no error for a secret that memguard has purged

- **Reported**: 2026-12-25, found by reading the code at `6902e30`. After `memguard.Purge`, which memguard also runs
  before a panic of its own, `Get` of a secret stored with `Store` or `StoreFromVault` returns empty data and no
  error, so a program can send an empty secret without knowing it. `Use` returns an error.
- **Cause**: `DXSecureMemory.Get` (`secure_memory/secure_memory.go`) copies the data of the LockedBuffer and does not
  check that the buffer still exists. The data of a destroyed buffer reads as empty.
- **Confirmed**: 2026-12-26, with `TestGetAfterAPurge` at the commit before the fix: `Get` of the LockedBuffer entry
  returned empty data and no error.
- **Fixed**: 2026-12-26, in the commit that says `Fixes BUG-160`. `Get` returns
  `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED` with the key, as `Use` does. A secret stored empty still reads back as
  empty (BUG-084). `TestGetAfterAPurge` checks both, for each storage type.

## BUG-159: `api` drops a `cors-allowed-origins` that is not a text, and then every website is allowed

- **Reported**: 2026-12-25, found by reading the code at `56695e8`. With `cors-allowed-origins` written as a JSON
  array, the API starts, its list of allowed websites is empty, and an empty list allows every website, for normal
  calls and for WebSocket endpoints.
- **Cause**: `DXAPI.ApplyConfigurations` (`api/api.go`) reads the key with `utils/json.GetString` and uses the value
  only when there is no error. The error of a wrong type is not logged and does not stop the start.
- **Confirmed**: 2026-12-25, with the tests of `api/api_cors_config_test.go` at the commit before the fix: an array, an
  object, a number, a bool and `null` each let the start go on with an empty list.
- **Fixed**: 2026-12-25, in the commit that says `Fixes BUG-159`. A key that is present and not a text stops the
  process with `CORS_CONFIG_ERROR`, which names the configuration, the API, the key and the type, and prints no other
  setting. A text is read as before, and without the key the list set in the program stays. An array is not accepted,
  because the documented form is one text with commas. `TestApplyConfigurationsRefusesCORSAllowedOriginsOfAnotherType`
  checks the stop for each type, `TestApplyConfigurationsReadsCORSAllowedOrigins` the values that are read.

## BUG-158: a WebSocket endpoint of `api` accepts a page of any website

- **Reported**: 2026-12-25, found by reading the code at `6902e30`. A page of any website can open a WebSocket to the
  service from the browser of a user. For normal calls `api` has a list of allowed websites, `cors-allowed-origins`
  (`DXAPI.CORSAllowedOrigins`); the WebSocket does not look at it.
- **Cause**: `api/api_endpoint_websocket.go`: the upgrader's `CheckOrigin` always returns true, and nothing else
  reads the `Origin` header of the call.
- **Confirmed**: 2026-12-25, with the tests of `api/api_websocket_origin_test.go` at the commit before the fix: each
  website that is not in the list opened a connection.
- **Fixed**: 2026-12-25, in the commit that says `Fixes BUG-158`. `handleWebSocket` checks `Origin` before the
  endpoint's middlewares and `OnExecute`, with the list the CORS headers use. With a list set, a call goes on without
  an `Origin` header, from a page of the same host, or from a website in the list (exact scheme, host and port); any
  other gets a plain 403 and the warning `WEBSOCKET_ORIGIN_REFUSED` with the website. Without a list, or with `*`,
  every website is accepted as before, and the start of an API with a WebSocket endpoint logs
  `WEBSOCKET_ORIGIN_NOT_CHECKED` once. For a page of the same host the scheme is compared only when the listener has
  TLS of its own, because a proxy in front may have ended the TLS. `TestWebSocketOriginGoesOn` and
  `TestWebSocketOriginRefusedBeforeAnyMiddleware` check who goes on and who is refused,
  `TestWebSocketOriginSameHostOverTLS` the scheme, `TestWebSocketOriginRefusalIsLoggedAndAudited` the warning and the
  audited 403, `TestWebSocketOriginWarnsAtStartWithoutAList` the warning at the start, and
  `TestCORSAnswerOfNormalCallsIsUnchanged` that normal calls are answered as before.

## BUG-157: `api` answers OPTIONS requests and ServeMux redirects before a project's own check can refuse them

- **Reported**: 2026-12-09, by a consumer that refuses requests by client address or Host name in its own handlers.
  `DXAPI.StartAndWait` (v1.140.0) gives the `http.Server` the bare ServeMux (or OpenTelemetry around it). Four kinds
  of request are answered before any endpoint or raw handler runs: every OPTIONS request gets 200 from the CORS
  middleware, with the CORS headers; a subtree path without its slash (`/ui` with `/ui/` registered) and a path the
  ServeMux cleans (`//x`, `/a/../b`) get a redirect; a path with no route gets the ServeMux's 404; and `OPTIONS *`
  gets 200 from net/http itself. Such a consumer cannot refuse them: no 403, no security headers of its own, no
  record of the off-spec request.
- **Cause**: `api/api.go`, `StartAndWait`: no way to put a handler in front of the mux.
- **Confirmed**: 2026-12-09, with the tests of `api/api_outer_middleware_test.go` at the commit before the fix:
  a guard in `DXAPI.OuterMiddleware` saw none of these requests, and each got the server's own answer (200, a
  redirect with its `Location`, or 404) instead of the guard's 403.
- **Fixed**: 2026-12-09, in the commit that says `Fixes BUG-157`. `DXAPI.OuterMiddleware func(next http.Handler)
  http.Handler`, set before the API starts, makes the server's handler `OuterMiddleware(mux)` (OpenTelemetry, when
  on, wraps that, so a refused request is still traced), and with it set `http.Server.DisableGeneralOptionsHandler`
  is on, so `OPTIONS *` reaches the guard as well. A guard that returns a nil handler makes `StartAndWait` fail
  with `OUTER_MIDDLEWARE_RETURNED_NIL`, since a nil handler would serve `http.DefaultServeMux`. nil, the default,
  changes nothing. `TestOuterMiddlewareAnswersBeforeTheMux` checks that each of these requests from a refused
  client gets the guard's 403 and no `Location`, and that a client let through is served as before;
  `TestOuterMiddlewareNilKeepsTheServer` that the server without a guard answers as it did;
  `TestOuterMiddlewareReturningNilRefusesTheStart` the refused start; `TestOuterMiddlewareAnswersFirstWithOtelOn`
  that tracing wraps the guard, not the bare mux. What net/http refuses before any handler (a failed TLS handshake,
  an unparsable request, HTTP/1.1 without Host, headers too large) still never reaches the guard;
  `TestOuterMiddlewareDoesNotSeeWhatNetHTTPRefuses` shows it for a request without Host.

## BUG-156: `databases` encrypted insert and update with RETURNING fields fail on Oracle

- **Reported**: 2026-12-07, found by reading the code while fixing BUG-151. `DXDatabaseTx.InsertWithEncryption`
  and `UpdateWithEncryption` with RETURNING field names append ` RETURNING <fields>` and read the result as a row
  (`QueryRowx`, `Queryx`). Oracle has no RETURNING that returns a result set: it takes `RETURNING ... INTO` with
  out binds only.
- **Confirmed**: 2026-12-07, on a live Oracle Free 23.26 (`databases/models/testdata/integration/run.sh`), as the
  application user, with the live test `TestDatabasesOracleEncryptedReturningOnLive` on the code before the fix:
  the insert failed with `ENCRYPTED_INSERT_RETURNING_ERROR: incorrect array type` and the update with
  `ENCRYPTED_UPDATE_RETURNING_ERROR: incorrect array type` (the go-ora driver's error).
- **Why not out binds**: a probe in the same run showed the driver's out binds (`sql.Out`) give back one row
  (an `int64`, a RAW as `[]byte`), but an update of two rows fails with `more than one row affected with return
  clause`, and a slice destination with `ORA-01484: arrays can only be bound to PL/SQL statements`.
  `UpdateWithEncryption` returns every changed row, and these statements know only the field names, not their
  types, so out binds cannot keep that contract.
- **Cause**: `databases/database_encryption.go`, the insert and update builders (the `RETURNING` clause).
- **Fixed**: 2026-12-07, in the commit that says `Fixes BUG-156`. On Oracle, `InsertWithEncryption` and
  `UpdateWithEncryption` refuse RETURNING field names before anything is sent, with
  `ENCRYPTED_INSERT_RETURNING_NOT_SUPPORTED_ON_ORACLE` or `ENCRYPTED_UPDATE_RETURNING_NOT_SUPPORTED_ON_ORACLE`, the
  table, the engine and the fields; without RETURNING fields they work as before, and other engines are not
  changed. `TestOracleEncryptedReturningRefused` checks the refusal and that nothing is sent;
  the live test checks the refusal, that the refused insert and update write nothing, and that both work without
  RETURNING fields. The same `RETURNING` clause in the `tables` package's encrypted insert and update is not
  changed here.

## BUG-155: `databases` encrypted select with a limit fails on Oracle with ORA-03049

- **Reported**: 2026-12-07, seen in the same live Oracle run as BUG-154. `DXDatabaseTx.SelectOneWithEncryption`,
  and `SelectWithEncryption` with a limit, fail with `ENCRYPTED_SELECT_ERROR: ORA-03049: SQL keyword 'LIMIT' is not
  syntactically valid` (Oracle Free 23.26).
- **Cause**: `databases/database_encryption.go`, `executeEncryptedSelect`, appends ` LIMIT n` for every engine.
- **Fixed**: 2026-12-07, in the commit that says `Fixes BUG-154, BUG-155`. `executeEncryptedSelect` writes the
  limit through `db.DBDriverGenerateLimitOffsetClause`, as `databases/db` does: ` offset 0 rows fetch next n rows
  only` on Oracle, ` order by (select null) offset 0 rows fetch next n rows only` on SQL Server (T-SQL has no LIMIT
  either, so the old form could not run there; with the caller's ORDER BY, only that one), ` limit n offset 0` on PostgreSQL and
  MariaDB. A select without a limit sends the same SQL as before on every engine. The unit test
  `TestExecuteEncryptedSelectWritesTheLimitInTheEngineForm` checks the SQL of each engine with and without a limit
  and an order; it failed on the code before the fix. The live test `TestDatabasesOracleEncryptedColumnsOnLive` now
  asserts `SelectOneWithEncryption` and `SelectWithEncryption` with an order and a limit on Oracle Free 23.26. On SQL
  Server, the new live test `TestSQLServerEncryptedSelectLimitOnLive` runs a limit with and without an order and
  `SelectOneWithEncryption` (SQL Server 2022 on an amd64 Linux host).

## BUG-154: `databases` encrypted selects on Oracle return upper-case row keys, so the decrypted value is missed

- **Reported**: 2026-12-07, seen in the live Oracle run of BUG-151's test on Oracle Free 23.26 (before its fix).
  `DXDatabaseTx.SelectWithEncryption` returns each row with upper-case keys (`map[ID:1 NAME:...]`), because
  Oracle reports unquoted column names and aliases in upper case. `row["name"]` is then nil, and
  `db.TextColumnToString(row, def.AliasName)` does not find the decrypted alias. `SelectOneWithEncryption` takes
  the same path, but on Oracle it fails on BUG-155 before it returns a row.
- **Cause**: `databases/database_encryption.go`, `executeEncryptedSelect`: the row keys are taken as the driver
  gives them. The queries of `databases/db` lower-case each row key (`db.DeformatKeys`); this path does not.
- **Fixed**: 2026-12-07, in the commit that says `Fixes BUG-154, BUG-155`. On Oracle, `executeEncryptedSelect`
  lower-cases each row key with `db.DeformatKeys`, as `databases/db` does, after the row normaliser (whose plan is
  keyed by the driver's names); the decrypted alias is converted to a string under its lower-case key. The other
  engines keep the keys the driver gives. The unit test `TestExecuteEncryptedSelectGivesOracleRowsLowerCaseKeys`
  failed on the code before the fix. The live tests `TestDatabasesOracleEncryptedColumnsOnLive` and
  `TestDatabasesOracleEncryptPlainRowsOnLive` read `row["name"]` and `row["id"]` directly; the case-blind helper they
  used is removed.

## BUG-153: `tables` stores Oracle "encrypted" values as plain bytes

- **Reported**: 2026-12-07, while fixing BUG-151. On Oracle, the encrypted insert and update of `tables`
  (`tables/tables_encrypted.go`, `encryptExpression`) write `UTL_RAW.CAST_TO_RAW(<value>)`: the key is never read,
  and the column holds the plain value. The encrypted selects of `tables` read these columns through
  `db.DecryptExpression`, so a fix of BUG-151 alone would make every `tables` read on Oracle fail with `ORA-20145`.
- **Cause**: the Oracle branch of `encryptExpression` in `tables/tables_encrypted.go`.
- **Fixed**: 2026-12-07, in the commit that says `Fixes BUG-153`, with BUG-151 (the owner's decision). On Oracle,
  `encryptExpression` writes `DXLIB_CRYPTO.ENCRYPT(<value>, <key>)` with the key read from the session, and the
  selects read `DXLIB_CRYPTO.DECRYPT` through `db.DecryptExpression`. Rows written before are encrypted once by
  `DXDatabaseTx.TxEncryptOraclePlainRows` (BUG-151). The live test `TestTablesOracleEncryptedColumnsOnLive`
  (insert, update and select, the model's `DXLIB_CRYPTO` reads the row, the salted hash, a plain row encrypted by
  the step and a second run that encrypts none) failed on the code before the fix (the column held the plain
  bytes; `DXLIB_CRYPTO.DECRYPT` gave `ORA-20145`) and passes after it.

## BUG-151: `databases` and `databases/db` store and read Oracle "encrypted" values as plain bytes

- **Reported**: 2026-12-06, with BUG-144's fix. On Oracle, `databases/database_encryption.go` encrypts with
  `UTL_RAW.CAST_TO_RAW(<value>)` and decrypts with `UTL_RAW.CAST_TO_VARCHAR2(<field>)`, and
  `db.DecryptExpression` (`databases/db/encryption_expression.go`) decrypts the same way: the key is never read,
  and the column holds the plain value. This is the shape BUG-144 fixed in `databases/models`.
- **Cause**: the Oracle branches of `databases/database_encryption.go` (encrypt and decrypt expressions) and of
  `db.DecryptExpression`.
- **Fixed**: 2026-12-07, in the commit that says `Fixes BUG-151`. On Oracle, `InsertWithEncryption` and
  `UpdateWithEncryption` write `DXLIB_CRYPTO.ENCRYPT(<value>, <key>)`, and `SelectWithEncryption` and
  `db.DecryptExpression` read `DXLIB_CRYPTO.DECRYPT(<field>, <key>)`, the package and the format of
  `databases/models` (BUG-144), with the key read from the session (`SYS_CONTEXT('APP_CTX', '<attribute>',
  4000)`, where `TxSetSessionKey` sets it since BUG-150). A wrong key fails with `ORA-20144`, a plain row with
  `ORA-20145`, no key with `ORA-20146`. Rows written before hold the plain bytes: the new one-time step
  `DXDatabaseTx.TxEncryptOraclePlainRows(table, defs)` sets the keys from secure memory and encrypts them through
  `models.EncryptOraclePlainColumns`, the core of `ModelDBTable.EncryptOraclePlainRows` for a table the model does
  not describe. It is safe to run twice, and a value in the format that the key does not verify stops it before
  anything changes; its error names the session key, never the key. The commit before it refused an encrypted
  column on Oracle (`ENCRYPTED_COLUMN_NOT_SUPPORTED`); the fix removes that refusal. The live tests
  `TestDatabasesOracleEncryptedColumnsOnLive` (write, update and read through both decrypt expressions, a row in
  the model's form read back, a wrong key) failed on the code before the fix and pass after it;
  `TestDatabasesOracleEncryptPlainRowsOnLive` covers the step (a wrong key changes nothing, one plain row
  encrypted, a second run encrypts none). The salted hash is unchanged.

## BUG-150: `databases.DXDatabaseTx.TxSetSessionKey` cannot set a key on Oracle

- **Reported**: 2026-12-06, with BUG-144's fix. On Oracle it runs `BEGIN DBMS_SESSION.SET_CONTEXT(:1, :2, :3);
  END;` from an anonymous block. Oracle lets only the package a context is bound to set it, so this fails with
  `ORA-01031: insufficient privileges`, with or without the context (seen on Oracle Free 23.26).
- **Cause**: `databases/database_tx_session.go` (`TxSetSessionKey`, the Oracle branch).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-150`. The Oracle branch sends the statement of
  `models.BuildSetSessionConfigSQL`, `BEGIN DXLIB_CRYPTO.SET_CONTEXT_VALUE(:1, :2, :3); END;`, so the context
  bound to `DXLIB_CRYPTO` is set through that package, as the models package does since BUG-144. It needs the
  package, its context and the `EXECUTE` grant (`models.OracleCryptoSetupStatements`). The live test
  `TestDatabasesOracleTxSetSessionKeyOnLive` sets a key as the application user through `TxSetSessionKey` (key
  source Raw) and `TxSetSessionKeyFromSecureMemory` (a 300-byte key) and reads it back with the expression the
  encrypted statements use: on the code before the fix both failed with `ORA-01031`, and they pass after it.
  `TxSetSessionKey` also logged the source value on every call, and for key source Raw that value is the key
  itself; the log lines now say `<raw key, not shown>` for it (`TestTxSetSessionKeyDoesNotLogARawKey`).
  Nothing stored changes: no key could be set this way on Oracle before.

## BUG-149: SQL Server key source DbSessionCurrentSetting in `databases/models` gives a sql_variant key

- **Reported**: 2026-12-06, with BUG-147's fix. For `ModelDBKeySourceDbSessionCurrentSetting` on SQL Server,
  `keyExpression` writes a bare `SESSION_CONTEXT(N'<key>')` as the key or salt expression. `SESSION_CONTEXT`
  returns a sql_variant, and SQL Server refuses it in both places the model uses it: `ENCRYPTBYPASSPHRASE`
  gives error 8116 (`Argument data type sql_variant is invalid for argument 1 of EncryptByPassPhrase
  function`), and `CONCAT` for the salted hash gives error 257 (`Implicit conversion from data type
  sql_variant to nvarchar is not allowed`). Both errors were seen on SQL Server 2022 for the same bare form
  in `databases` and `databases/db` (BUG-148).
- **Cause**: `databases/models/database_model_table.go` (`keyExpression`, the SQL Server branch of
  `ModelDBKeySourceDbSessionCurrentSetting`). `databases/models/salted_hash_text_test.go` pins the bare form,
  and the models live test leaves this key source out of its SQL Server list
  (`databases/models/encryption_integration_test.go`), so no run covers it.
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-149`. The SQL Server branch writes
  `CAST(SESSION_CONTEXT(N'<key>') AS NVARCHAR(MAX))`, the form of `databases` and `databases/db`, so one key
  gives the same bytes in every package. `SESSION_CONTEXT` reads NULL for a setting the session does not
  hold, and then `ENCRYPTBYPASSPHRASE` stores NULL and `CONCAT` stores the hash without its salt, with no
  error. So `Insert` and `Update` now read each session setting the statement uses on the same executor
  first, and refuse the statement with `MODEL_ENCRYPTION_KEY_NOT_SET`, naming the table, field, key source
  (`db-session`) and setting. The live test runs the key source in its SQL Server list, and
  `TestModelEncryptionSessionKeyOnLiveSQLServer` takes the key and the salt from the session one at a time:
  on the code before the fix they failed with 8116 and 257, and they pass after it.
  `TestModelEncryptionSessionKeyNotSetOnLiveSQLServer` checks the refusal and that nothing is written. The
  text pin in `salted_hash_text_test.go` holds the cast form. Nothing stored changes: no row could be written
  with this key source on SQL Server before. PostgreSQL, MariaDB and Oracle, and the other key sources, are
  unchanged.

## BUG-152: CI job "build, vet, test" fails on every push: `go.sum` is not tidy

- **Reported**: 2026-12-06, from the GitHub Actions run 47668928855 on `96af626`. The step "go.mod and go.sum
  are tidy" runs `go mod tidy` and diffs: `go.sum` differed (`fatih/color` v1.19.0 and `fsnotify` v1.5.4 and a
  `golang.org/x/sys` `go.mod` line dropped; `fatih/color` v1.18.0 and `fsnotify` v1.4.9 added). `go.mod` was tidy.
- **Cause**: `go.sum` kept lines for versions that the module graph no longer selects. The selected versions
  are `fatih/color` v1.18.0 (required by `hashicorp/vault/api` v1.23.0) and `fsnotify` v1.4.9 (required by
  `go-redis/redis/v8` v8.11.5). The newer lines were left from an earlier graph, probably before `48491a1`
  removed `minio-go`. There is no `go.work` and no `replace`, so `GOWORK=off` gives the same result.
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-152`: `GOWORK=off go mod tidy` rewrote `go.sum`
  only (4 lines added, 5 removed); `go.mod` is unchanged. No module version in the build changed, so there is
  no changelog entry.

## BUG-144: Oracle encrypted columns are not encrypted, and the model's views cannot read them

- **Reported**: 2026-12-05, with BUG-133's fix. On Oracle the model's insert and update store
  `UTL_RAW.CAST_TO_RAW(value)`: the plain value as bytes, the key never read. The model's views decrypt the
  column with `DBMS_CRYPTO.DECRYPT(... ENCRYPT_AES256 + CHAIN_CBC + PAD_PKCS5 ...)`, which fails on bytes
  that were never encrypted. Key source Config on Oracle reads `SYS_CONTEXT('USERENV', '<name>')`, a
  namespace that holds no application setting.
- **Cause**: `databases/models/database_model_table.go` (`encryptExpression`, `keyExpression`),
  `databases/models/database_model_view.go` (`buildDecryptExpr`).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-144`; the commit before it refused an encrypted
  column on Oracle until this one. The model encrypts and decrypts through the PL/SQL package `DXLIB_CRYPTO`
  (`models.OracleCryptoSetupStatements`, `OracleCryptoSetupDDL`, `InstallOracleCrypto`): AES-256-CBC with PKCS#5
  padding, a random IV, and an HMAC-SHA256 tag, so a wrong key fails with `ORA-20144` and not with garbage or
  `ORA-28817`. Insert and update bind the key (Config included). The views read the key from a context bound to
  the package and local to each session, which `WithSessionConfig` sets through `DXLIB_CRYPTO.SET_CONTEXT_VALUE`
  (an anonymous `DBMS_SESSION.SET_CONTEXT` fails with `ORA-01031`). Rows written before are encrypted once by
  `ModelDBTable.EncryptOraclePlainRows`, which takes a value as encrypted only when its marker, length and tag
  verify with the configured key, and refuses with nothing changed when a value has the marker but does not
  verify. `TestModelEncryptionOracleOnLive` checks on Oracle Free 23.26, as a user with only the README's
  grants: the stored bytes decrypt in Go, the view reads them, a wrong key and a missing key fail with their own
  error, a plain row fails the view until the step, the step encrypts it once, a second run changes nothing, and
  a step with a wrong key changes nothing. **Breaking for stored data on Oracle**: README, "Next release after
  v1.138.0", BUG-144, has the setup and the order of the one-time steps. Left open from the same cause: BUG-150
  and BUG-151.

## BUG-145: key source Raw writes the key into the statement text

- **Reported**: 2026-12-05, with BUG-133's fix. For `ModelDBKeySourceRaw` `keyExpression` writes the
  configured value between quotes into the INSERT or UPDATE text (`AES_ENCRYPT(?, '<key>')`), on every
  engine. The key is then in statement logs and query stores, and a quote in it breaks the statement.
  BUG-133 binds the Env, Config and SecureMemory values; Raw was left as it is.
- **Cause**: `databases/models/database_model_table.go` (`keyExpression`, `ModelDBKeySourceRaw`).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-145`, with the code in the commit before it. A
  Raw key and a Raw salt are bound through `bindSecret`, the call the other sources use, on every engine
  (`encryptExpression`, `hashExpression`, `concatExpression`). `TestModelBindsTheRawKeyAndSalt` checks on
  PostgreSQL, MariaDB, SQL Server and Oracle that neither is in the statement text and that a quote in
  either works; it fails on the code before the fix. **Breaking for stored data on SQL Server only, and only
  for a Raw key or salt with a character outside the database's code page.** The old literal had no `N`
  prefix, so SQL Server turned such a character into `?`; the bound value is an `NVARCHAR` and keeps it.
  Measured on SQL Server 2022 (`TestModelReencryptRawKeyOnLiveSQLServer`, code page 1252): for the ASCII key
  `test key one` and salt `test salt one` the old and new key decrypt the same rows and the salted hashes are
  equal; for the key `key ā 钥` a row the old model wrote decrypts to NULL with the bound key, and for the
  salt `salt ā 盐` the old hash differs from the new one. Such rows need the one-time step in the README
  (`databases/models/testdata/rehash/sqlserver-raw.sql`), which re-encrypts the row and recomputes its hash
  from the plain value; the live test runs it. PostgreSQL and MariaDB bind the same bytes the literal held,
  and Oracle reads no key (BUG-144). On Oracle a Raw salt is now one more positional argument in the SET
  clause of `Update`, as an Env or SecureMemory salt already was: a caller that numbers its WHERE
  placeholders after the SET values counts it.

## BUG-147: SQL Server decrypt in `databases` and `databases/db` reads an NVARCHAR value as VARCHAR

- **Reported**: 2026-12-05, with BUG-133's fix. go-mssqldb sends a Go string as an NVARCHAR, so
  `ENCRYPTBYPASSPHRASE(key, @pN)` encrypts UTF-16 bytes, but `databases` (`decryptExpr`) and `databases/db`
  (`DecryptExpression`) read the result with `CONVERT(VARCHAR(MAX), DECRYPTBYPASSPHRASE(...))`, which gives
  every other byte as a NUL (`A\x00d\x00a\x00`). The model's views had the same conversion; BUG-133's fix
  made theirs `NVARCHAR(MAX)`, proven on a live SQL Server 2022. These two were not run live.
- **Cause**: `databases/database_encryption.go` (`decryptExpr`), `databases/db/encryption_expression.go`
  (`DecryptExpression`).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-147`. Both now read the result with
  `CONVERT(NVARCHAR(MAX), DECRYPTBYPASSPHRASE(...))`, as the model's views do. A caller of either function, or a
  query of `tables` that selects through `db.DecryptExpression`, now gets an `NVARCHAR(MAX)` column on SQL
  Server where it got a `VARCHAR(MAX)`; a Go string scans both alike. PostgreSQL, MariaDB and Oracle are
  unchanged, and no stored data changes. `TestSQLServerDecryptExpressionsReadBackTheText` (integration,
  `databases/models/testdata/integration/run.sh` with `ENGINES=sqlserver`) encrypts `Adà Lovelace, Zürich ü`
  on SQL Server 2022 and reads it back through both; with BUG-148 fixed, it fails on the code before this fix
  (each character followed by a NUL) and passes after it.

## BUG-148: SQL Server encrypt and decrypt in `databases` and `databases/db` passed a sql_variant passphrase

- **Reported**: 2026-12-06, by `TestSQLServerDecryptExpressionsReadBackTheText` on SQL Server 2022, while
  BUG-147 was being proven. `sessionKeyExpr` (`databases`) and `SessionKeyExpression` (`databases/db`) gave
  the bare `SESSION_CONTEXT(N'<key>')`, which returns a `sql_variant`, as the passphrase of
  `ENCRYPTBYPASSPHRASE` and `DECRYPTBYPASSPHRASE`. SQL Server refuses it: `Argument data type sql_variant is
  invalid for argument 1 of EncryptByPassPhrase function. (8116)`. So encrypted inserts, updates and reads
  through these two packages could not run on SQL Server at all. A salted hash (`hashExpr` in `databases`,
  `hashExpression` in `tables`) read its salt through the same expression, and `CONCAT` refuses a
  `sql_variant` as well: `Implicit conversion from data type sql_variant to nvarchar is not allowed. (257)`.
- **Cause**: `databases/database_encryption.go` (`sessionKeyExpr`), `databases/db/encryption_expression.go`
  (`SessionKeyExpression`).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-148`. Both now give
  `CAST(SESSION_CONTEXT(N'<key>') AS NVARCHAR(MAX))`, the type the models package binds its key as;
  `ENCRYPTBYPASSPHRASE` derives a different key from a `VARCHAR` passphrase, so `NVARCHAR` keeps both packages'
  data readable by the model's views. Correction (BUG-145's live test): a `VARCHAR` and an `NVARCHAR`
  passphrase give the same key when every character is in the code page; they differ only for a character
  outside it, which a `VARCHAR` turns into `?`. The salted hashes now run too, and the live test shows they give the
  bytes the models package writes for the same salt and value. Nothing stored changes: no statement of these
  two packages could encrypt or hash on SQL Server before.
  PostgreSQL, MariaDB and Oracle are unchanged.

## BUG-146: a session setting made through a `*sql.DB` is lost on SQL Server and may land on another connection

- **Reported**: 2026-12-05, by `TestModelEncryptionRoundTripOnLiveEngines` on SQL Server 2022.
  `SetSessionConfig(db *sql.DB, ...)` runs `sp_set_session_context` on whichever pooled connection
  `database/sql` hands out. go-mssqldb resets the session (`sp_reset_connection`) each time the pool hands a
  connection out again, so the next statement reads `SESSION_CONTEXT(...)` as NULL and a model view
  decrypts every row to NULL. On any engine with more than one open connection the setting may also be made
  on a connection the next statement does not use. Inside a transaction (`TxSetSessionKey`) it holds.
- **Cause**: `databases/models/database_model.go` (`SetSessionConfig`, `GetSessionConfig` on a `*sql.DB`).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-146`. Breaking at compile time.
  `WithSessionConfig(ctx, db, dbType, settings, fn)` takes one connection from the pool, sets the settings on
  it, runs `fn(conn *sql.Conn)`, and sets them back to NULL before the connection returns to the pool; a
  connection whose settings cannot be cleared is closed instead. `SetSessionConfig` and `GetSessionConfig`
  take `(ctx, *sql.Conn, ...)` instead of a `*sql.DB`. `ModelDBTable.Insert`, `Update`, `Delete`,
  `SelectOne` and `SelectMany` take a `models.SQLExecutor` (`*sql.DB`, `*sql.Conn` or `*sql.Tx`), so the
  model's statements run on the held connection. `TestModelEncryptionRoundTripOnLiveEngines` and
  `TestModelReencryptOnLiveEngines` (integration, `databases/models/testdata/integration/run.sh`) set the key
  through `WithSessionConfig` and read on its connection, with a pool of four connections;
  `TestModelEncryptionSessionConfigOnLiveEngines` checks the setting is read inside and cleared after.
  `TestWithSessionConfigHoldsOneConnection` checks, with a recording driver, that the settings, the
  statements of `fn` and the clearing run on one connection on every engine.

## BUG-143: PostgreSQL salted hash failed: CONCAT could not type its bound value

- **Reported**: 2026-12-05, with BUG-133's fix, by `TestModelEncryptionRoundTripOnLiveEngines` on
  PostgreSQL 17. An encrypted column with a hash salt wrote `digest(CONCAT(<salt>, $n), 'sha256')`;
  `CONCAT` takes `"any"`, so PostgreSQL could not type `$n` and refused the INSERT and UPDATE with `could not
  determine data type of parameter $n (SQLSTATE 42P18)`. Before and after BUG-133's fix alike, with every
  key source.
- **Cause**: `databases/models/database_model_table.go` (`concatExpression`, `hashExpression`).
- **Fixed**: 2026-12-06, in the commit that says `Fixes BUG-143`. On PostgreSQL `concatExpression` casts both
  operands to text: `digest(CONCAT(<salt>::text, $n::text), 'sha256')`. The salt is cast as well, since a
  salt from SecureMemory is a bound `$n` too (`CONCAT($5, $3)` failed the same way). MariaDB, SQL Server and
  Oracle write what they wrote before, and an unsalted hash is unchanged. No stored data changes, since no
  such row could be written. `TestModelEncryptionRoundTripOnLiveEngines` (integration,
  `databases/models/testdata/integration/run.sh`) now salts the PostgreSQL hash for key sources
  DbSessionCurrentSetting, Config and SecureMemory; on the code before the fix each failed at Insert with the
  error above, and after it each inserts, updates and reads back the salted hash.
  `TestSaltedHashCastsOnPostgreSQLOnly` pins the text on PostgreSQL, MariaDB and SQL Server.

## BUG-136: MariaDB views and materialized views of a schema were created in a database named after it

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `FullViewName` and
  `FullMaterializedViewName` give `sales.orders_v`, which MariaDB reads as view `orders_v` of database
  `sales`; under the virtual schema of `qualifiedTableName` that database does not exist, so CREATE VIEW
  failed (`Error 1049 (42000): Unknown database 'sales'`) although its FROM named the table correctly since
  BUG-126. The same names were written by `ModelDBViewRef`, a join to a view, the materialized view's index,
  refresh and DROP.
- **Cause**: `databases/models/database_model_view.go`, `database_model_materialized_view.go`,
  `database_model_entity.go` (a view entity fell back to `FullName`), `database_model_index.go` (the owner of
  an index on a materialized view).
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-136`, on the owner's decision of 2026-12-05: on
  MariaDB a schema's view and materialized view are the single identifier `` `sales.orders_v` `` in the
  current database, as its tables are, in every statement the model writes: CREATE VIEW (structured,
  `RawSQL`, `RawSQLFunc`, `ViewBuilderFunc`), CREATE OR REPLACE, DROP, a join to a view entity, a
  `ModelDBViewRef` in FROM or a join by name, the materialized view's CREATE TABLE, unique index, refresh and
  drop, and an index owned by a materialized view. A private `schemaObjectName` makes the name. The public
  names (`FullViewName`, `FullMaterializedViewName`, `ModelDBViewRef.FullName`) stay the logical
  `schema.name`: a consumer's list view (`ListViewNameId`) carries it, and `databases/db` already turns it
  into `` `schema.name` `` on MariaDB for every select and count (`QualifyTableNameForExec`), so the runtime
  reads the view CREATE VIEW now makes. PostgreSQL, SQL Server and Oracle write what they wrote before, and a
  view without a schema keeps its name on every engine. `TestViewsAreNamedAsCreated` pins every statement on
  the four engines (`testdata/view_names/`); `TestModelViewsOnLiveEngines` (integration, `run.sh`) creates,
  selects through `db.Select` and `db.Count`, refreshes and drops the views on a live MariaDB and PostgreSQL;
  on the code before the fix it failed on MariaDB with the error above.

## BUG-096: state_diagram.StateDiagram does not implement StateDiagramInterface

- **Reported**: 2026-12-04, in the audit of `state_diagram/`. `StateDiagramInterface` declared `SetState` and
  `Action` with no return value, and `ActionTo`; `*StateDiagram` returned `error` from `SetState` and `Action`
  and had no `ActionTo`. The type did not satisfy its own interface, so a diagram could not be held through
  it.
- **Cause**: `state_diagram/state_diagram.go`.
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-096`, on the owner's decision of 2026-12-05: the
  interface is aligned with the type. `SetState`, `Action` and `ActionTo` return `error` in the interface, and
  `*StateDiagram` gains `ActionTo`, read from its `LIBRARY.md` line ("like `Action` but explicitly names the
  target state"): it takes the connection that leaves the current state with the action and leads to the named
  state, with the hooks and history of `Action` (one shared step now does both). A compile-time assertion
  `var _ StateDiagramInterface = (*StateDiagram)(nil)` keeps them aligned. Breaking for a consumer type that
  implements the interface, in README "Behaviour changes"; nothing in dxlib or `dxlib_module` implements or
  uses it. The tests in `state_diagram/state_diagram_test.go` did not build on the old code (in the commit
  before the fix); `TestStateDiagramHeldThroughTheInterface` drives a diagram through the interface,
  `TestActionToTakesTheNamedTarget` and `TestActionToRefusals` cover `ActionTo`.

## BUG-134: BuildSetSessionConfigSQL and BuildGetSessionConfigSQL put an unchecked key into SQL on MariaDB

- **Reported**: 2026-12-04, in the audit of `databases/models/`. On MariaDB both write the key into the
  statement text as a user variable name (`SET @<key> = ?`, `SELECT @<key>`); the comment said the key was
  validated, but neither called `ValidateSessionConfigKey`, so a key with a space or `;` became SQL.
- **Cause**: `databases/models/database_model.go`.
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-134`, on the owner's decision of 2026-12-05. Both
  return `(string, []any, error)` and check the key with `ValidateSessionConfigKey` first, on every engine; an
  invalid key, or an unknown database type (which gave a statement that was only an SQL comment), returns an
  error and no statement. A breaking signature change, in README "Behaviour changes". The callers in dxlib
  (two tests in `databases/models`) take the error; `dxlib_module` has none.
  `TestSessionConfigSQLKeepsAnInvalidKeyOutOfTheStatement` fails on the old code (as its first version, on the
  old signature, in the commit before the fix); `TestSessionConfigSQLForAValidKey` holds each engine's
  statement for a valid key.

## BUG-133: key sources Env, Config and SecureMemory encrypted with the setting's name

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `keyExpression` wrote the configured
  setting's name as a literal for `ModelDBKeySourceConfig` (SQL Server) and `ModelDBKeySourceEnv` (every
  engine but PostgreSQL), so the passphrase and the hash salt were the name, such as
  `'app.encryption_key'`, not its value. `ModelDBKeySourceSecureMemory` fell to the default and did the same
  on every engine, PostgreSQL included (found while fixing).
- **Cause**: `databases/models/database_model_table.go` (`keyExpression`).
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-133`, on the owner's decision of 2026-12-05.
  Those sources are resolved to their value by `models.ResolveKeySourceValue` (the rule `TxSetSessionKey`
  already used) and bound as an argument: positional on PostgreSQL, MariaDB and Oracle, a named
  `@dxlib_key_N` cast to `NVARCHAR(MAX)` on SQL Server, after every positional argument so an `Update`
  caller's WHERE placeholders keep their numbers. A source that resolves to nothing is refused, naming the
  table, the field and the setting, never the value. `TestModelEncryptsWithTheConfiguredValueBound`,
  `TestModelRefusesAKeyThatResolvesToNothing` and `TestModelEncryptsWithTheSecureMemoryValueBound` fail on
  the old code; `TestModelEncryptionRoundTripOnLiveEngines` and `TestModelReencryptOnLiveEngines`
  (`-tags integration`, `databases/models/testdata/integration/run.sh`) run on live MariaDB and SQL Server.
- **Rows written before the fix** were encrypted with the setting's name and cannot be read with the real
  key; their hash was salted with the name. README "Behaviour changes" gives the one-time step per engine
  (`databases/models/testdata/reencrypt/`, run by the live test). On Oracle the column was never encrypted
  (BUG-144); only a hash salted from Env or SecureMemory changes.

## BUG-132: MariaDB encrypted columns read the key from a variable nothing sets

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `keyExpression` wrote `@app.encryption_key`
  for MariaDB; `BuildSetSessionConfigSQL` sets `@app_encryption_key` (dots replaced). MariaDB keeps them as
  two variables, so the key was NULL and `AES_ENCRYPT` stored NULL; a salt read the same way was NULL, and
  `SHA2(CONCAT(NULL, value))` stored NULL in the hash column.
- **Cause**: `databases/models/database_model_table.go` (`keyExpression`, key sources
  `DbSessionCurrentSetting` and `Config`), `databases/models/database_model.go`: the dot-to-underscore rule
  was written by hand in each writer and missing from the model's encrypt and hash.
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-132`, on the owner's decision of 2026-12-05.
  `db.MariaDBSessionVariable` is the one rule (`app.encryption_key` is `@app_encryption_key`); the model's
  encrypt and hash, `BuildSetSessionConfigSQL`, `BuildGetSessionConfigExpr`, `BuildGetSessionConfigSQL`,
  `SetSessionConfig`, `GetSessionConfig`, `TxSetSessionKey`, `db.SessionKeyExpression` and the `databases`
  package's encrypted statements use it. `TestMariaDBModelReadsTheVariableTheSessionSets` fails on the old
  code; `TestModelEncryptionRoundTripOnLiveEngines` (`-tags integration`,
  `databases/models/testdata/integration/run.sh`) writes and decrypts rows on a live MariaDB.
- **Rows written before the fix** hold NULL in the encrypted column, and in its hash column when the salt
  came from the same sources. The value is not in the database and cannot be recovered from it: re-enter it
  from its source through `Insert` or `Update` after upgrading. Other engines are not affected.

## BUG-142: db.Count ignored its HAVING clause

- **Reported**: 2026-12-03, from an audit of the `databases` package.
- **What it did**: `db.Count` took `havingClause` as a `string` and never used it, so a grouped count with a
  HAVING condition counted every group. `db.TxCount` took a `utils.JSON` map and bound it.
- **Cause**: `databases/db/count.go`: the parameter was never passed to the SELECT it builds.
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-142`. `db.Count` takes `havingClause utils.JSON`,
  like `TxCount`, and binds it the same way (written only after a GROUP BY; with a GROUP BY the count is
  the number of groups that pass). `DXDatabase.Count` passes `nil`; its signature is unchanged. Test:
  `databases/db` `TestCountBindsHaving` (PostgreSQL, MariaDB, SQL Server and Oracle dialects).
- **Breaking, at compile time**: a caller of `db.Count` that passed `""` for `havingClause` passes `nil`.

## BUG-141: an update with an empty WHERE changed every row of the table

- **Reported**: 2026-12-03, from an audit of the `databases` package.
- **What it did**: `db.Update` and `db.TxUpdate` with a nil or empty WHERE map wrote an UPDATE with no WHERE
  clause and changed every row of the table; `db.Delete` refuses the same call. The query builder's
  `UpdateWithUpdateQueryBuilder2` and `TxUpdateWithUpdateQueryBuilder2` did the same for a builder with no
  condition, and `ModelDBTable.Update` with an empty `where` sent `UPDATE ... WHERE ` for the database to
  refuse. Every `tables` update (`DXRawTable`, `DXTable`, `DXTableAuditOnly`, the `*Auto` and builder
  variants) goes through these, so they did the same.
- **Cause**: `databases/db/update.go`, `databases/db/query/update_query.go`, `update_tx_query.go` and
  `databases/models/database_model_table.go`: no check of the WHERE before the statement was built.
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-141`. Each of them refuses an empty WHERE before
  anything is sent, with `UPDATE without WHERE clause is not allowed` and the table's name; on Oracle with
  returning fields the builder refuses before its SELECT too. The encrypted updates and the update half of
  `Upsert` and `TxUpsert` already refused it (`ENCRYPTED_UPDATE_WITHOUT_WHERE...`, `whereKeys cannot be
  empty`) and are unchanged. Tests: `databases/db` `TestUpdateRefusesAnEmptyWhere` and
  `TestUpsertRefusesEmptyWhereKeys`, `databases/db/query` `TestBuilderUpdateRefusesAnEmptyWhere`,
  `databases/models` `TestModelUpdateRefusesAnEmptyWhere`, `tables` `TestTableUpdateRefusesAnEmptyWhere`.
- **Breaking**: code that updated every row on purpose through these calls now gets an error.

## BUG-140: db.Update returned the values before the update on SQL Server

- **Reported**: 2026-12-03, from an audit of the `databases` package.
- **What it did**: `db.Update` and `db.TxUpdate` with returning fields wrote `OUTPUT DELETED.<column>` on
  SQL Server, so they returned each row as it was before the update. `RETURNING` on PostgreSQL returns it
  after, as does the query builder's SQL Server path (`OUTPUT INSERTED`). MariaDB has no `UPDATE ...
  RETURNING`, so an update with returning fields fails there; that is not changed here.
- **Cause**: `databases/db/update.go`, the SQL Server branch of both functions.
- **Fixed**: 2026-12-05, in the commit that says `Fixes BUG-140`: `OUTPUT INSERTED.<column>`, the values
  after the update. Tests: `databases/db` `TestUpdateReturnsTheValuesAfterTheUpdate` and
  `databases/db/query` `TestBuilderUpdateOutputsInsertedOnSQLServer`.
- **Not changed**: `db.Update` and `db.TxUpdate` with returning fields on Oracle still return the error
  `Oracle RETURNING INTO for UPDATE not implemented in this version`.
- **Breaking**: on SQL Server the returned values are now the new ones.

## BUG-044: a request could set the audit identity and the other library-written fields

- **Reported**: 2026-12-03, from the review of BUG-042's fix. `DXTable.SetInsertAuditFields` and
  `SetUpdateAuditFields` (`tables/tables_table.go`) kept a caller-set `created_by_*` / `last_modified_by_*`
  whenever there was no request user, which includes a request with no signed-in user (an endpoint open to
  anyone). `RequestCreate` copies every request parameter into the row, so on such an endpoint a body that
  carried `created_by_user_id` or `last_modified_by_user_nameid` was recorded as given. Nothing stopped a
  developer from declaring these columns as endpoint parameters, and `DXRawTable`'s request paths wrote
  whatever the data held for them.
- **What the hole needed**: a value for one of the library's own columns in the data of a table write that
  has a request: a declared parameter, or a handler that copies the raw input into the row.
- **Cause**: `tables/tables_table.go`, `tables/tables_table_audit_only.go` (identity kept or set to
  `0`/`SYSTEM` by whether a user was signed in, not by whether there was a request), the `DXRawTable` request
  paths, and no check of parameter names in `api`.
- **Fixed**: 2026-12-04, in `67b9a2a` and the commit that says `Fixes BUG-044`, on the owner's decision. The
  library-written columns are one list, `base.BuiltInSecurityFields` (`is_deleted`, `created_at`,
  `last_modified_at`, `created_by_user_id`, `created_by_user_nameid`, `last_modified_by_user_id`,
  `last_modified_by_user_nameid`). `api` refuses an endpoint that declares one as a parameter, at any depth,
  when it is registered (`NewEndPoint`, `NewParameter`, `BindOpenAPI`, `StartAndWait`). Every table write
  that has a request drops any value for them, in any case, logs a warning naming the table, the field and
  the endpoint (never the value) and writes its own: the signed-in user; with no user `-1` and
  `SERVICE:<certificate identity>` for a verified client certificate, else `-1`/`ANONYMOUS`. Only a write
  with no request (internal code) writes `0`/`SYSTEM` or keeps an identity it set. `DoSoftDelete` writes
  `is_deleted` after the drop; `DXTableAuditOnly` gains its `*WithValidation` paths with audit fields, and
  both audited types gain `UpsertWithAudit` and `TxUpsertWithAudit`. Tests: `api`
  `TestRegistrationRefusesEachBuiltInSecurityField`, `TestOpenAPIBindRefusesABuiltInSecurityField` and
  `TestStartAndWaitRefusesABuiltInSecurityField`, `tables` `TestOpenEndpointCannotSetBuiltInSecurityFields`
  (17 write paths, raw-input bodies, encrypted insert and update, upsert), `TestRequestIdentityIsTheSignedInUserOrTheService`,
  `TestInternalWriteKeepsTheIdentityTheCallerSet`, `TestRequestSoftDeleteWritesIsDeletedAndTheRequestIdentity`
  and `TestAuditOnlyAnonymousRequestCannotSetTheIdentity`.
- **Breaking, for a security reason**: a service that declared one of these names as a parameter now stops at
  startup with `BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER`, naming the endpoint and the parameter. Rows
  written by open endpoints are recorded as `-1`/`ANONYMOUS` where they were `0`/`SYSTEM`; rows already
  stored are not changed.

## BUG-024: utils.SQLBuildWhereInClauseStrings wrote string values inline, open to injection on MariaDB

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. It quoted each value and doubled only
  the quote, like the builder's `In` before BUG-023: on MariaDB and MySQL, where a backslash escapes inside a
  literal by default, `\' OR 1=1 -- ` closed the literal. It returned a bare string with no arguments and had
  no database type, so it could neither bind nor escape for the engine. `SQLBuildWhereInClauseInt64` had no
  injection, but returned an empty string for an empty list, which drops the filter.
- **Cause**: `databases/db/query/utils/common.go` (`SQLBuildWhereInClauseStrings`), and no way to carry
  bound arguments with a `db.SQLExpression` in a where map.
- **Fixed**: 2026-12-04, in `bb50c09` and the commit that says `Fixes BUG-024`. New
  `SQLBuildWhereInClauseStringsFor` and `SQLBuildWhereInClauseInt64For` take the engine and bind every value
  as `<prefix>_<n>`, quote the field, return `1=0` for an empty list, split Oracle lists at 1000 (ORA-01795)
  and refuse more values than the engine binds in one statement (`SQLInClauseParameterLimit`).
  `db.SQLExpression` gains `Arguments`, which every where map, set map and builder adds to the statement's
  arguments, refusing a name already bound with another value. The old helpers stayed, deprecated and
  unchanged, through v1.137.0, and are removed in v1.138.0 (`SQLBuildWhereInClauseStrings` and
  `SQLBuildWhereInClauseInt64` no longer exist; call the `For` versions). No known consumer still called
  them at the removal. `TestInClauseFor*`, `TestWhereMapBindsTheArgumentsOfAnExpression`,
  `TestExpressionArgumentNameClashIsRefused`, `TestBuilderExpressionArgumentsAreBound` and
  `TestEncryptedStatementsAndExpressionArguments` cover it.

## BUG-139: a foreign key to a table with a suffix or physical name pointed at the model name

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `ModelDB.Init` resolves
  `References: "schema.table.field"` by the model's table name, but `CreateDDL` wrote that name as the
  table: a referenced table with `UseTableSuffix` or `PhysicalTableName` got `REFERENCES sales.customers`
  while CREATE TABLE made `customers_t`, so the CREATE TABLE of the referencing table was refused
  (PostgreSQL: relation does not exist). Writing the physical name instead makes `Init` return its
  "references ... not found" message.
- **Cause**: `databases/models/database_model_table.go` (`fieldToDDL`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-139`: the foreign key names the referenced model
  table by its physical name (`TableName()`); a name no model table has is written as before.
  `TestReferencesNameThePhysicalTable` covers it.

## BUG-138: index INCLUDE columns were not quoted

- **Reported**: 2026-12-04, in the audit of `databases/models/`. PostgreSQL and SQL Server index DDL quote
  the indexed columns but wrote the INCLUDE columns bare: `INCLUDE (Total, order)`. CREATE TABLE quotes
  every column, so a PostgreSQL column with capitals folded to another name and a reserved word such as
  `order` was a syntax error on SQL Server.
- **Cause**: `databases/models/database_model_index.go` (`createPostgreSQLDDL`, `createSQLServerDDL`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-138`: INCLUDE columns are quoted as the indexed
  columns are. `TestIndexIncludeColumnsQuoted` covers it.

## BUG-137: a MariaDB index with a method put USING between the table and the columns

- **Reported**: 2026-12-04, in the audit of `databases/models/`. The MariaDB DDL was
  `CREATE INDEX i ON t USING HASH (c)`; MariaDB and MySQL take the index type before `ON` or after the
  column list, so the statement was refused with a syntax error.
- **Cause**: `databases/models/database_model_index.go` (`createMariaDBDDL`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-137`: the index type is written before `ON`
  (`CREATE INDEX i USING HASH ON t (c)`). `TestMariaDBIndexMethodPlacement` covers it.

## BUG-135: ModelDBTable's query helpers name a MariaDB schema table by the wrong name

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `SelectOne`, `SelectMany`, `Insert`,
  `Update` and `Delete` build their SQL with `FullTableName()`, so on MariaDB a table of schema `sales`
  is queried as `sales.orders` (table `orders` of database `sales`), not the `` `sales.orders` `` that
  CREATE TABLE made; the same shape as BUG-126.
- **Cause**: `databases/models/database_model_table.go` (the query helpers).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-135`, on the owner's decision of the same day:
  all five helpers name the table as CREATE TABLE made it on each engine, and `Delete` takes the engine
  (`Delete(db, dbType, where, args...)`), a compile break listed under the README's Behaviour changes.
  `TestMariaDBQueryHelpersUseTheTableAsCreated` covers it.

## BUG-131: ModelDB and schema DDL panicked on an unknown engine and did not escape names

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `ModelDB.CreateDDL` and
  `ModelDBSchema.CreateDDL` return an error but panicked ("unhandled default case") on an engine they do not
  handle. PostgreSQL extension names were written unquoted, so `uuid-ossp` failed. A `'` in a SQL Server
  schema name ended the string literals of the `sys.schemas` check and the `EXEC('CREATE SCHEMA ...')`.
- **Cause**: `databases/models/database_model_db.go`, `databases/models/database_model_schema.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-131`: an unknown engine returns an error, extension names are quoted, and the SQL Server schema name has
  its quotes doubled inside the literals. `TestDatabaseAndSchemaDDL` covers it.

## BUG-130: ModelDBTable.SelectOne used LIMIT on Oracle

- **Reported**: 2026-12-04, in the audit of `databases/models/`. Oracle has no `LIMIT`; the query failed
  with ORA-00933.
- **Cause**: `databases/models/database_model_table.go` (`SelectOne`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-130`: Oracle gets `FETCH FIRST 1 ROWS ONLY`. `TestSelectOneOnOracle` covers it.

## BUG-129: a MariaDB trigger with several events kept the first one only

- **Reported**: 2026-12-04, in the audit of `databases/models/`. MariaDB allows one event per trigger; the
  DDL wrote `Events[0]` and dropped the others without a word, so an audit trigger on INSERT and UPDATE
  fired on INSERT only.
- **Cause**: `databases/models/database_model_trigger.go` (`createMariaDBDDL`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-129`: `CreateDDL` returns an error naming the trigger and its events unless exactly one is given.
  `TestMariaDBTriggerWithSeveralEvents` covers it.

## BUG-128: a PostgreSQL constraint trigger was written as a plain trigger

- **Reported**: 2026-12-04, in the audit of `databases/models/`. With `IsConstraint` the DDL was
  `CREATE TRIGGER ... DEFERRABLE ...`, a syntax error: DEFERRABLE and INITIALLY are only valid on
  `CREATE CONSTRAINT TRIGGER`.
- **Cause**: `databases/models/database_model_trigger.go` (`createPostgreSQLDDL`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-128`: `IsConstraint` writes `CREATE CONSTRAINT TRIGGER`. `TestPostgresConstraintTrigger` covers it.

## BUG-127: a generated column's name was not quoted

- **Reported**: 2026-12-04, in the audit of `databases/models/`. Every column is written with `quoteIdent`
  except a generated one, so a generated column named with a reserved word (`order`) or a character that
  needs quoting failed on every engine.
- **Cause**: `databases/models/database_model_table.go` (`generatedColumnDDL`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-127`: the name goes through `quoteIdent`, except a PostgreSQL name with capitals, which stays unquoted
  so existing tables keep the lower-case column. `TestGeneratedColumnNameIsQuoted` covers it.

## BUG-126: MariaDB views, materialized views and triggers referred to a schema's table by the wrong name

- **Reported**: 2026-12-04, in the audit of `databases/models/`. On MariaDB a table of schema `sales` is
  created as the single identifier `` `sales.orders` `` in the current database (`qualifiedTableName`), but
  views, materialized views and triggers wrote `sales.orders`, which MariaDB reads as table `orders` of
  database `sales`: the DDL failed or targeted another database.
- **Cause**: `databases/models/database_model_view.go`, `database_model_materialized_view.go`,
  `database_model_trigger.go` (`FullTableName` used in DDL).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-126`: a private `referenceName` gives the table as CREATE TABLE names it; on MariaDB that is
  `qualifiedTableName`, elsewhere the name stays as before. `TestMariaDBReferencesTheTableAsCreated` covers it.
- **Fixed for joins**: 2026-12-04, in the second commit that says `Fixes BUG-126`: the first fix left a
  joined table and its columns written with the entity's `schema.name` (`ModelDBEntity.FullName`), wrong on
  MariaDB and, on every engine, without the table suffix or physical name. A private
  `ModelDBEntity.referenceName` resolves a table entity to its `ModelDBTable` and names it as CREATE TABLE
  made it; a view entity kept `FullName` until BUG-136 named it as CREATE VIEW makes it.
  `TestJoinedTableIsNamedAsCreated` covers views and
  materialized views on MariaDB and PostgreSQL.

## BUG-125: an export with an unknown Timezone ignored it without a word

- **Reported**: 2026-12-04, in the audit of `databases/export/`. `resolveTimezone` returned nil when
  `time.LoadLocation` failed, so a misspelt zone wrote every timestamp in its original zone and the export
  reported success.
- **Cause**: `databases/export/export.go` (`resolveTimezone` and its four callers).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-125`: `ExportQueryResults` and `ExportToStream` return an error naming the zone before writing anything.
  `TestExportUnknownTimezone` covers it.

## BUG-124: the CSV export to a file reported success when the file could not be written

- **Reported**: 2026-12-04, in the audit of `databases/export/`. `exportToCSV` flushed the `csv.Writer` and
  closed the file in defers and dropped both errors. The writer buffers 4 KiB, so for a small export every
  byte goes out in the deferred flush: a full disk or a failed close left an empty or cut file, and
  `ExportQueryResults` returned nil. The Excel path already checked its close and removed the file.
- **Cause**: `databases/export/export.go` (`exportToCSV`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-124`: the flush and the close are checked, the error names the file, and the cut file is removed.
  `TestExportCSVReportsAWriteFailure` and `TestExportCSVRemovesAPartialFile` cover it.

## BUG-123: the PostgreSQL and SQL Server connection strings did not quote the user name and password

- **Reported**: 2026-12-04, in the audit of `databases/`. `GetConnectionString` wrote `user=%s password=%s`
  into the PostgreSQL key=value string and `user id=%s;password=%s` into the SQL Server ADO string as they
  were. A space, a quote or a backslash in a PostgreSQL password made the string unparseable, and a password
  such as `x dbname=other` set another key; a `;` in a SQL Server password cut the password there and the
  rest was read as further keys. The MariaDB DSN parses back correctly for the same values.
- **Cause**: `databases/database.go` (`GetConnectionString`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-123`: every PostgreSQL value is single-quoted with `\\` and `\'` escaped, every SQL Server value double-quoted with `""` for a quote; the strings parse back to the same values in the drivers' own parsers. `TestConnectionStringKeepsSpecialCharacters` covers it.

## BUG-122: CheckIsErrorBecauseDbNotExist was always false on PostgreSQL

- **Reported**: 2026-12-04, in the audit of `databases/`. It looked for the word `databases` in the error
  text; PostgreSQL says `database "x" does not exist` (SQLSTATE 3D000), so a missing database was never
  recognised. A nil error panicked.
- **Cause**: `databases/database.go` (`CheckIsErrorBecauseDbNotExist`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-122`: a nil error is false; on PostgreSQL a `*pgconn.PgError` is judged by SQLSTATE 3D000, other errors by the text `database "<name>" does not exist`. `TestCheckIsErrorBecauseDbNotExist` covers it.

## BUG-121: Connect kept the connection pool open when the first ping failed

- **Reported**: 2026-12-04, in the audit of `databases/`. On a failed ping `Connect` returned the error but
  left `Connection` (and, on PostgreSQL, `PgxPool` with its background goroutines) open. Each retry by
  `EnsureConnection` or `CheckConnectionAndReconnect` opened a new pool over the old one, which was never
  closed.
- **Cause**: `databases/database.go` (`Connect`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-121`: a failed ping closes the `*sql.DB` and the pgx pool and clears `Connection` and `PgxPool` before the error is returned. `TestConnectFailureReleasesThePool` covers it.

## BUG-120: database pool settings and create_script_files from a configuration file were ignored

- **Reported**: 2026-12-04, in the audit of `databases/`. `pool_max_open_conns`, `pool_max_idle_conns`,
  `pool_conn_max_lifetime_minutes` and `pool_conn_max_idle_time_minutes` were read with a type assertion to
  `int`, and `create_script_files` to `[]string`. A configuration file is decoded as JSON (`float64`, `[]any`),
  so every one was dropped without a word and the defaults (5, 3, 60, 30, none) applied. The same shape as
  BUG-099 in `redis/`.
- **Cause**: `databases/database.go` (`ApplyFromConfiguration`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-120`: read with `json.GetNumber[int]` and a list reader; an absent key keeps the default, and a value that cannot be used is logged as a warning naming the key and also keeps the default. `TestDatabaseSettingsFromJSONConfiguration` covers it.

## BUG-119: the database manager hid configuration errors and panicked on a missing configuration

- **Reported**: 2026-12-04, in the audit of `databases/`. `ConnectAll` and `ConnectAllAtStart` replaced the
  error of `ApplyFromConfiguration` with "Cannot configure to databases X to connect", so the reason (the
  missing section, the unsupported `database_type`) was lost. `LoadFromConfiguration` dereferenced the
  configuration without checking it was loaded, and panicked on an unknown name.
- **Cause**: `databases/database_manager.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-119`: both connect functions return
  "cannot configure database X to connect: <reason>", and `LoadFromConfiguration` returns an error naming a
  configuration that is not loaded. `TestManagerErrorsKeepTheirReason` covers it.

## BUG-118: DXDatabaseManager.NewDatabaseScript wrote its map without the lock

- **Reported**: 2026-12-04, in the audit of `databases/`. `Databases` is guarded by the manager's mutex,
  `Scripts` was not: two goroutines registering scripts are a concurrent map write, a fatal error in Go.
- **Cause**: `databases/database_manager.go` (`NewDatabaseScript`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-118`: the write takes the manager's lock.
  `TestNewDatabaseScriptConcurrent` covers it.

## BUG-117: IsErrorType matched every error against a target with an empty message

- **Reported**: 2026-12-04, in the audit of `databases/`. The text fallback is
  `strings.Contains(err.Error(), target.Error())`, which is true for any error when the target's text is
  empty.
- **Cause**: `databases/database_error_checker.go` (`IsErrorType`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-117`: a target without text matches by identity
  (`errors.Is`) only. `TestIsErrorTypeWithAnEmptyTarget` covers it.

## BUG-116: IsConnectionError took Oracle errors that name a "timeout" table for connection errors

- **Reported**: 2026-12-04, in the audit of `databases/`. PostgreSQL, MariaDB and SQL Server errors are judged
  by their code; an Oracle error fell through to the text match, where any message holding "timeout",
  "socket", "no connection" and the like counts. `ORA-00942: table or view "APP"."SESSION_TIMEOUT" does not
  exist` was taken for a lost connection: retried, and reported as `ERROR_DB_NOT_CONNECTED`.
- **Cause**: `databases/database_error_checker.go` (`IsConnectionError`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-116`: a `*network.OracleError` is judged by its
  code (ORA-03113, 03114, 03135, 03136, 12170, 12224, 12514, 12537, 12541, 12547, 12560), like the other
  drivers. `TestIsConnectionErrorReadsOracleErrorsByCode` covers it.

## BUG-115: CheckDatabaseError dropped the driver error it relabelled

- **Reported**: 2026-12-04, in the audit of `databases/`. `ReplaceErrorMessage` keeps the cause only when the
  error carries a stack trace; a driver error (`*pgconn.PgError`, `*mysql.MySQLError`, `io.EOF`) carries
  none, so the relabelled `ERROR_DB_DUPLICATE_KEY` or `ERROR_DB_NOT_CONNECTED` error was a new error with
  the text alone, and `errors.Is` / `errors.As` on it no longer found the driver error.
- **Cause**: `databases/database_error_checker.go` (`ReplaceErrorMessage`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-115`: an error without a stack is kept as the cause
  of the relabelled error, with the stack of the call. `TestCheckDatabaseErrorKeepsTheDriverError` covers it.

## BUG-114: sqlfile split a dollar-quoted body whose text starts right after the tag

- **Reported**: 2026-12-04, in the audit of `databases/`. The dollar-quote tag was read as `$` followed by any
  run of letters, digits and `$`, and taken for a tag only when that run ended in `$`. In `$$BEGIN ... END$$`
  or `$body$BEGIN` the run goes on into the body, so the quote was not seen and the first `;` inside the
  function ended the statement: the script failed with a syntax error, or ran half a function.
- **Cause**: `databases/sqlfile/sqlfile.go` (`splitSQLStatements`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-114`: the tag is read as PostgreSQL defines it,
  `$$` or `$name$` with a name that starts with a letter or underscore, so the body may start right after
  it; a `$` that continues an identifier or starts a positional parameter (`$1`) opens no quote.
  `TestSplitDollarQuotedBodies` covers it.

## BUG-113: sqlfile mangled every non-ASCII character of a script

- **Reported**: 2026-12-04, in the audit of `databases/`. `splitSQLStatements` read the script byte by byte
  and wrote each byte with `WriteRune(rune(b))`, so every byte of a multi-byte UTF-8 character became a
  character of its own: `'café'` was executed as `'cafÃ©'`. Seed data, comments kept in literals and
  non-ASCII identifiers loaded through `SqlFile` or `DXDatabase.ExecuteFile` were stored wrong.
- **Cause**: `databases/sqlfile/sqlfile.go` (`splitSQLStatements`, `addChar`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-113`: the splitter copies bytes, so a character
  comes out as it went in. `TestSplitKeepsNonASCIIText` covers it.

## BUG-099: redis pool settings from a configuration file were ignored

- **Reported**: 2026-12-04, in the audit of `redis/`. `pool_size`, `min_idle_conns`, `max_conn_age_minutes` and
  `idle_timeout_minutes` were read with a type assertion to `int`. A configuration file is decoded as JSON,
  which gives `float64`, so every one of them was dropped without a word and go-redis used its defaults. The
  warning for a missing `database_index` also said "address field".
- **Cause**: `redis/redis.go` (`ApplyFromConfiguration`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-099`: read with `json.GetNumber[int]`, which takes
  a whole `float64`; an absent key keeps 0 (the go-redis default); a fraction, a negative number or text is
  logged as a warning naming the key and also keeps 0. `TestRedisPoolSettingsFromJSONConfiguration` covers it.

## BUG-111: examples/db_testing committed a failed transaction

- **Reported**: 2026-12-04, in the audit of `examples/`. `testTableFunction` deferred
  `dtx.Finish(&log.Log, err)`: the argument is read when the defer is set, while `err` is still nil, so
  `Finish` committed whatever had run before a failure. Code copied from the example does the same. The
  example also ignored the error of its delete, pointed the Oracle database at `test1-ddl.sql` where the
  file is `test1-ddl-2.sql`, named the other database in a connect error, and listed sensitive keys
  (`postgres.*`) that match no entry, which added a `postgres` entry to the masked copy.
- **Cause**: `examples/db_testing/src/cmd/test1/main.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-111`: `defer func() { dtx.Finish(&log.Log, err) }()`,
  which reads the returned error, and the other four corrected. No test: the example needs a running
  database; `go build ./...` compiles it.

## BUG-110: websocket/gorillaws dial panicked on a proxy reply without a reason phrase

- **Reported**: 2026-12-04, in the audit of `websocket/`. The CONNECT reply's error was built from the second
  word of the status. A proxy that answers `HTTP/1.1 407` with no reason phrase gives a status of the code
  alone, and the dial ended in an index out of range panic.
- **Cause**: `websocket/gorillaws/proxy.go`, as in upstream v1.5.3.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-110`: the status is returned as the error. Listed in
  the folder's README under what differs from upstream. `TestProxyStatusWithoutReasonPhrase` covers it.

## BUG-109: app OpenAPI dump wrote an API's file outside the dump directory

- **Reported**: 2026-12-04, in the audit of `app/`. The dump names each file after the API's `NameId`. A model's
  `Name` was checked to be a file name; an API's `NameId` was not, so `../x` wrote `x.openapi.json` beside
  the dump directory and `sub/x` failed half-way through the writes.
- **Cause**: `app/openapi_dump.go` (`writeDumpDocuments`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-109`: the same check as for models, before anything
  is written (`OPENAPI_DUMP_API_NAME_NOT_A_FILE_NAME`). `TestDumpRefusesAPINameIdsThatAreNotFileNames` covers
  it.

## BUG-108: app SetupNewRelicApplication named the application after the package's App

- **Reported**: 2026-12-04, in the audit of `app/`. The method read `App.NameId` (the package variable) instead
  of its receiver's `NameId`, unlike `SetupOpenTelemetry`. Through `app.Set` the two are the same; on any
  other `DXApp` value New Relic got the wrong name, or none.
- **Cause**: `app/app.go` (`SetupNewRelicApplication`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-108`: it reads `a.NameId`. No test: New Relic
  takes the name only in an application that connects to its collector, which a test does not do.

## BUG-107: object_storage ConnectAll dropped the configuration error

- **Reported**: 2026-12-04, in the audit of `object_storage/`. `ConnectAll` and `ConnectAllAtStart` replaced the
  error of `ApplyFromConfiguration` with "Cannot configure to databases <name> to connect", which named
  neither the field that was wrong nor the cause, and spoke of databases.
- **Cause**: `object_storage/object_storage.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-107`: the error is wrapped as
  `OBJECT_STORAGE_CONFIGURATION_ERROR:<name>` with its cause. `TestConnectAllKeepsConfigurationError` covers it.

## BUG-106: object_storage SendStreamObject never found the stored file name

- **Reported**: 2026-12-04, in the audit of `object_storage/`. It looked up `UserMetadata["filename"]`, but
  minio-go keys user metadata by its canonical header name (`Filename`), so the lookup never matched and the
  download was always named after the object.
- **Cause**: `object_storage/object_storage.go` (`SendStreamObject`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-106`: the key is matched without regard to case.
  `TestSendStreamObjectContentDisposition` covers it. `UploadStream` still stores the name as the tag
  `original-filename`, which the download does not read; changing where it is stored is left as it is.

## BUG-105: object_storage Content-Disposition took the file name unescaped

- **Reported**: 2026-12-04, in the audit of `object_storage/`. The header was built as
  `attachment; filename="<name>"`, so a `"` in the name ended the parameter and the rest of the name became
  parameters of its own (`filename*=...`, which browsers prefer); a name outside ASCII was sent raw.
- **Cause**: `object_storage/object_storage.go` (`SendStreamObject`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-105`: built with `mime.FormatMediaType`, quoted and
  escaped, and in RFC 2231 form outside ASCII. `TestSendStreamObjectContentDisposition` covers it.

## BUG-104: object_storage uploads of unknown length took over 500 MiB each

- **Reported**: 2026-12-04, in the audit of `object_storage/`. `ReceiveStreamObject` passes the request's
  `ContentLength`, -1 for a chunked body. With no length, minio-go sizes its part buffer for the largest
  object S3 allows (5 TiB in 10000 parts), so each such request allocated about 537 MiB before reading a
  byte: a few concurrent chunked uploads could exhaust the service's memory. The endpoint's
  `RequestMaxContentLength` was checked against the declared length only, so a chunked body was not held
  to it.
- **Cause**: `object_storage/object_storage.go` (`UploadStream`, `ReceiveStreamObject`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-104`: an upload of unknown length uses a 16 MiB part
  (`UnknownSizePartSizeBytes`), and `ReceiveStreamObject` reads the body through `http.MaxBytesReader` at the
  endpoint's limit, answering 413 past it. `TestUploadStreamUnknownSizeKeepsPartBufferSmall` and
  `TestReceiveStreamObjectEnforcesEndPointLimitOnChunkedBody` cover it. An endpoint that declares no limit
  still takes a chunked body of any length (up to 10000 parts of 16 MiB).

## BUG-112: vault AppRole Stop waited out a renewal or login in flight

- **Reported**: 2026-12-04, in the audit of `vault/`. The renewal loop ran each renewal and login on a
  context of its own with `AppRoleConfig.Timeout` (30 s by default), which `Stop` did not end. A `Stop` that
  came while a request hung waited the whole timeout, and the cancelled request was then reported to
  `OnAuthError` as an auth failure.
- **Cause**: `vault/approle.go` (`renewLoop`, `loginWithBackoff`, `Stop`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-112`: those requests take a context `Stop`
  cancels, and a failure after `Stop` ends the loop without a report. `TestAppRoleStopEndsARenewalInFlight`
  covers it.

## BUG-103: vault reads ignored the caller's context

- **Reported**: 2026-12-04, in the audit of `vault/`. `VaultGetData`, `VaultMapString` and `VaultMapping` (and
  through them `GetString` and every `Get*OrDefault` and `Get*OrEnvOrDefault` helper) took a context but
  read with `Logical().Read`, which uses none. A caller whose context was cancelled or timed out waited
  for the Vault client's own timeout (60 s by default), and the read was not part of the caller's trace.
- **Cause**: `vault/vault.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-103`: one internal read, `ReadWithContext` with the
  span's context. `TestVaultReadsHonourContext` covers it.

## BUG-102: VaultMapString replaced placeholders in map order

- **Reported**: 2026-12-04, in the audit of `vault/`. Each key of the secret was replaced in turn with
  `strings.Replace`, in Go's random map order. With keys `DB` and `DB_PASS`, `VAULT:DB_PASS` became the
  value of `DB` followed by `_PASS` on some runs; and a value that itself held a placeholder was replaced
  again by a later key.
- **Cause**: `vault/vault.go` (`VaultMapString`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-102`: one `strings.NewReplacer` pass, longest
  placeholder first, so the longest key wins and a replaced value is not scanned again.
  `TestVaultMapStringLongestKeyAndNoSecondPass` covers it.

## BUG-101: VaultMapString and VaultMapping panicked on a missing client or path

- **Reported**: 2026-12-04, in the audit of `vault/`. Both read `hv.Client.Logical()` and `secret.Data` with no
  check, the two nil dereferences `VaultGetData` was fixed for on 2026-08-03: a client whose `Start` was not
  called and a path that does not exist (the Vault API returns no secret and no error for it) ended in a
  nil pointer panic.
- **Cause**: `vault/vault.go` (`VaultMapString`, `VaultMapping`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-101`: all three use one read that returns an error
  naming the path in both cases. `TestVaultMappingFailsNeverPanics` covers it.

## BUG-100: redis operations on a DXRedis that was not connected panicked

- **Reported**: 2026-12-04, in the audit of `redis/`. `Ping`, `Set`, `Get`, `GetEx`, `MustGet` and `Delete`
  called `r.Connection` without a check. Before `Connect`, after a failed `Connect` (not `MustConnected`) or
  after `Disconnect`, it is nil, and the call ended in a nil pointer panic that named neither the Redis nor
  the operation.
- **Cause**: `redis/redis.go` (the six operations).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-100`: each returns `REDIS_NOT_CONNECTED:<NameId>`
  instead. `TestRedisOperationsWhenNotConnected` covers it. Still open (suspected, not confirmed): `Connect`,
  `Disconnect` and the operations share `Connection` and `Connected` without a lock, so a `Disconnect` that
  runs while another goroutine operates is a data race.

## BUG-098: redis errors and trace spans carried the stored value

- **Reported**: 2026-12-04, in the audit of `redis/`. `Set` wrote the whole value into its error (`%v`) when
  it could not be marshalled or saved; `Get`, `GetEx` and `MustGet` wrote the stored bytes when they could
  not be decoded. The same text became the span's error status. A value held in Redis is often a session or
  a token, so it reached logs and the trace backend.
- **Cause**: `redis/redis.go` (`Set`, `Get`, `GetEx`, `MustGet`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-098`: the errors name the Redis and the key, and
  for a decode failure the length; the cause's own text is kept (encoding/json's quotes at most one
  character). `TestRedisErrorsCarryNoValue` covers it.

## BUG-097: utils/http/client logged and traced the full URL, query values and password included

- **Reported**: 2026-12-04, in the audit of `utils/`. A failed outbound TLS dial logged
  `TLS_CLIENT_HANDSHAKE_FAILED` at warn level (forwarded to the alarm channels) with the whole URL, twice:
  once as given and once inside Go's `*url.Error` text. The OpenTelemetry span carried the same URL as
  `http.url` and in its error status. A GET carries its parameters in the query, so an access token or an
  API key sent that way, or a password in the URL's user part, reached the log, the alarm channels and the
  trace backend.
- **Cause**: `utils/http/client/client.go` (`LogHandshakeFailure`, `httpClientOtelStart`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-097`: those lines carry the scheme, host, path
  and parameter names, each query value replaced by `REDACTED` and a password masked; the error the caller
  receives is unchanged. `TestLogHandshakeFailureKeepsQueryValuesOut` and `TestRedactURLForLog` cover it.

## BUG-095: utils.ConvertToInterfaceStringFromAny rounded float64 to six decimals

- **Reported**: 2026-12-04, in the audit of `utils/`. A float64 was formatted with `%f`: always six
  decimals, so `0.1234567` became `"0.123457"` and a small non-zero value such as `1e-7` became
  `"0.000000"`, a value turned into zero on the way to text.
- **Cause**: `utils/utils.go` (`ConvertToInterfaceStringFromAny`, and `MustConvertToInterfaceStringFromAny`
  through it).
- **Fixed**: 2026-12-04, on the owner's decision, in the commit that says `Fixes BUG-095`: the shortest
  decimal text that reads back as the same value (`strconv.FormatFloat(v, 'f', -1, 64)`).
  `TestConvertToInterfaceStringFromAnyFloatIsExact` covers it.

## BUG-094: utils/tls/tlstest raced when tests issued certificates in parallel

- **Reported**: 2026-12-04, in the audit of `utils/`. Every root, intermediate and leaf takes its serial from
  one package-level counter, changed without a lock. Tests that build their PKIs in parallel (`t.Parallel`,
  or goroutines in one test) raced on it under `go test -race`, and two certificates could get the same
  serial, which breaks any test that tells certificates apart by issuer and serial.
- **Cause**: `utils/tls/tlstest/tlstest.go` (`nextSerial`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-094`: the counter is guarded by a mutex.
  `TestIssueFromParallelGoroutines` covers it.

## BUG-093: utils/tls server could keep an older deny-file in force after a newer one was applied

- **Reported**: 2026-12-04, in the audit of `utils/`. `DXServerTLS.getConfigForClient` builds a new config
  clone when a handshake sees the CA files or the deny-file change. Two handshakes that each saw a different
  reload (the deny-file pushed twice in quick succession, or a CA rotation beside a deny push) each built a
  clone from what their own reload returned, and the one built from the older state could be stored last.
  The log then said the newer deny was applied while the listener kept offering the suites and curves it
  removed, until the file changed again.
- **Cause**: `utils/tls/server.go` (`getConfigForClient`): build and store were not serialised, and the
  clone used the values this handshake's reload calls returned rather than the reloaders' current state.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-093`: the clone is built and stored under one
  lock, from the CA pool and deny-list the reloaders hold at that moment, so the clone stored last carries
  every reload already reported. `TestGetConfigForClientKeepsTheNewestDenyFile` covers it.

## BUG-092: utils/xlsx.OpenReader read nothing when MaxFileSize was the largest int64

- **Reported**: 2026-12-04, in the audit of `utils/`. `OpenReader` reads one byte past `MaxFileSize` to tell a
  file over the limit; with `MaxFileSize` set to `math.MaxInt64` (a caller turning the limit off) that byte
  wrapped the count negative, `io.LimitReader` read nothing, and every workbook was refused as
  `not a readable zip package (0 bytes)`.
- **Cause**: `utils/xlsx/reader.go` (`OpenReader`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-092`: the extra byte is added only below
  `math.MaxInt64`. `TestOpenReaderMaxFileSizeAtInt64Max` covers it.

## BUG-091: utils/os.GetEnvDefaultValueAsInt panicked without naming the variable

- **Reported**: 2026-12-04, in the audit of `utils/`. A value that is not a whole number panicked with
  `strconv.Atoi: parsing "80a": invalid syntax`: the value was in the message, the variable's name was not, so
  the operator could not tell which setting to fix.
- **Cause**: `utils/os/os.go` (`GetEnvDefaultValueAsInt`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-091`: it still panics (the signature has no error),
  now with `ENV_VALUE_IS_NOT_AN_INTEGER:<name>:<reason>`, without the value.
  `TestGetEnvDefaultValueAsIntNamesTheKey` covers it.

## BUG-090: utils/os.LoadEnvFile set a commented-out line as an environment variable

- **Reported**: 2026-12-04, in the audit of `utils/`. Every line holding `=` was set, comments included: a
  setting commented out as `#DB_PASSWORD=old` became a variable named `#DB_PASSWORD` holding the old value,
  visible to every child process. `core` loads `run.env`, `key.env` and `.env` this way at start-up.
- **Cause**: `utils/os/os.go` (`LoadEnvFile`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-090`: blank lines and lines whose first
  non-blank character is `#` are skipped. CRLF files were already read correctly (the line scanner drops the
  CR); `TestLoadEnvFileCRLFAndComments` covers both.

## BUG-089: utils/http/client.HTTPClient put the request body's value in its error, and refused a nil body

- **Reported**: 2026-12-04, in the audit of `utils/`. A body of a type it does not send (a struct, say) was
  refused with `SHOULD_NOT_HAPPEN:TYPE_CANT_BE_CONVERTED_TO_BYTES:%v`, so the whole value, passwords and
  tokens included, went into the error and from there into logs. A nil body, the usual one for a GET or a
  DELETE, was refused the same way.
- **Cause**: `utils/http/client/client.go` (`HTTPClient`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-089`: a nil body sends no body, and an
  unsupported one is refused with `HTTP_CLIENT_BODY_TYPE_NOT_SUPPORTED:<type>:USE_STRING_BYTES_OR_MAP`.
  `TestHTTPClientRefusalNamesTypeNotValue` and `TestHTTPClientNilBody` cover it.

## BUG-088: utils/http.RequestContentType.String() misspelled the form encoding

- **Reported**: 2026-12-04, in the audit of `utils/`. `RequestContentTypeApplicationXWwwFormUrlEncoded`
  returned `application/x-public-form-urlencoded`, a media type no client sends; it showed in endpoint
  documentation and in the 422 message for an unsupported content type. The OpenAPI writer already worked
  around it with a table of its own.
- **Cause**: `utils/http/http.go` (`RequestContentType.String`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-088`: it returns
  `application/x-www-form-urlencoded`. `TestRequestContentTypeString` covers every value.

## BUG-087: utils/lv allocated the length a peer sent before checking the data held it

- **Reported**: 2026-12-04, in the audit of `utils/`. `LV.UnmarshalBinaryFromReader` and its little-endian
  twin made a slice of the length read from the input, then read into it: four bytes `ff ff ff ff` made the
  reader allocate 8 GiB (the slice and `binary.Read`'s copy) before failing. `datablock.UnpackLVPayload`
  reads envelopes sent by clients this way, so one short request could exhaust a server's memory.
- **Cause**: `utils/lv/lv.go`, `utils/lv/lvle.go` (`UnmarshalBinaryFromReader`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-087`: a length past the remaining data is refused
  first with `LV_LENGTH_EXCEEDS_DATA` (`LVLE_...`), wrapping `io.ErrUnexpectedEOF`, and the value is read with
  `io.ReadFull`. `TestUnmarshalRefusesLengthPastTheData` and `TestExpandRefusesNestedLengthPastTheData`
  check that less than 1 MiB is allocated.

## BUG-086: utils/jwt.Validate accepted a token signed with an empty key when its key was blank

- **Reported**: 2026-12-04, in the audit of `utils/`. `Validate` handed the key to the parser as it was, and
  HMAC with an empty key is still an HMAC: with the validation key left blank (a configuration value
  missing), any token signed with an empty key was valid.
- **Cause**: `utils/jwt/jwt.go` (`Validate`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-086`: an empty key is refused with
  `JWT_VALIDATION_KEY_IS_EMPTY`, and only HS256, HS384 and HS512 are accepted.
  `TestValidateRefusesAnEmptyKey` covers it.

## BUG-085: the testing helpers failed every negative test with a body, and hid the real error

- **Reported**: 2026-12-04, in the audit of `testing/`. `Style0HTTPClientTest` and `Style1HTTPClientTest`
  with `mustSuccess` false read the body with `ResponseBodyToJSON`, which fails the test on any status but
  200, so a negative test against an endpoint that answered its error with a JSON body always failed. A body
  sent without a Content-Length (chunked) was skipped, so a positive Style1 test passed without its `code`
  being checked. `DoHTTPClientTest` ignored the error of `HTTPClient` and dumped a nil request, so a refused
  connection showed up as a nil pointer panic instead of its cause. `THTTPClient` incremented `Counter`
  without a lock, a data race under `t.Parallel`.
- **Cause**: `testing/testing.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-085`: Style0 and Style1 read the body whatever the
  status and whatever its framing; `DoHTTPClientTest` fails the test with the client's error; `Counter` is
  changed under a lock. `TestNegativeTestsPassOnAnErrorAnswerWithABody`, `TestStyle1ReadsAChunkedBody` and
  `TestTHTTPClientFromParallelGoroutines` cover it.

## BUG-084: secure_memory could not read back an empty secret

- **Reported**: 2026-12-04, in the audit of `secure_memory/`. `memguard.NewEnclave` keeps no Enclave for empty
  data, so `Secure("")` and `StoreEnclave(key, nil)` stored an entry whose `Resolve` and `Get` failed with
  `SECURE_MEMORY_ENCLAVE_IS_NIL`: a secret left blank on purpose in a configuration could not be read.
- **Cause**: `secure_memory/secure_memory.go` (`StoreEnclave`, `DXSecureMemory.Get`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-084`: an entry stored from empty data is marked
  and reads back as empty. `TestAnEmptySecretResolvesToEmpty` covers it.

## BUG-083: language.ParseDictionary dropped every entry after a line past 64 KiB

- **Reported**: 2026-12-04, in the audit of `language/`. It read lines with a `bufio.Scanner` and ignored its
  error, so a line longer than the Scanner's 64 KiB buffer ended the scan and every later entry was lost
  without a word.
- **Cause**: `language/language.go` (`ParseDictionary`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-083`: the content is split on newlines, with no
  line limit. `TestParseDictionaryKeepsTheLinesAfterALongOne` covers it.

## BUG-082: crypto/rand.Float64 could return 1.0, RandomString broke characters past ASCII

- **Reported**: 2026-12-04, in the audit of `utils/crypto/`. `Float64` divided a uint64 by 2^64 in float64,
  and every value from 2^64 - 1024 up rounds to 1.0, outside the documented `[0, 1)`: an index built as
  `int(Float64() * n)` then reads one past the end. `RandomString` picked bytes of the charset, so a charset
  with characters past ASCII gave invalid UTF-8, and a negative length panicked.
- **Cause**: `utils/crypto/rand/rand.go` (`Float64`, `RandomString`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-082`: `Float64` uses the top 53 bits over 2^53;
  `RandomString` picks whole characters and gives `""` for a length below one.
  `TestFloat64FromBitsStaysBelowOne` and `TestRandomStringPicksWholeCharacters` cover it.

## BUG-081: datablock panicked on an Ed25519 key of the wrong length

- **Reported**: 2026-12-04, in the audit of `utils/crypto/`. `PackLVPayload`, `PackLVPayloadAESGCM` and
  `UnpackLVPayload` handed the key to `ed25519.Sign` or `ed25519.Verify` unchecked, and both panic on a key of
  the wrong length, so a truncated key from a configuration or a peer's key store took the caller down
  instead of failing the call.
- **Cause**: `utils/crypto/datablock/datablock.go` (`packLVPayload`, `UnpackLVPayload`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-081`: the length is checked first and refused with
  `ED25519_PRIVATE_KEY_LENGTH_INVALID` or `ED25519_PUBLIC_KEY_LENGTH_INVALID`.
  `TestPackAndUnpackRefuseAnEd25519KeyOfTheWrongLength` covers it.

## BUG-080: GetAllActualBindingAddress and TimeSubToString panicked on input they could refuse

- **Reported**: 2026-12-04, in the audit of `utils/`. `GetAllActualBindingAddress` read the part after `:`
  without checking there was one, so an address without a port panicked with an index out of range, and a
  bracketed IPv6 address split at the wrong colon. `TimeSubToString` asserted `time.Time` on both values
  and panicked on anything else.
- **Cause**: `utils/utils.go` (`GetAllActualBindingAddress`, `TimeSubToString`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-080`: the address is split with
  `net.SplitHostPort` and one without a port gives nil; a value that is not a `time.Time` gives `""`, as nil
  already did. `TestBindingAddressAndTimeSubDoNotPanic` covers it.

## BUG-079: the utils integer conversions truncated fractions and let out-of-range floats through

- **Reported**: 2026-12-04, in the audit of `utils/`. `ConvertToInt64` and `ConvertToInt` (which
  `databases/db` uses for counts) turned `1.5` into `1` with no error, and they, `ConvertToInterfaceIntFromAny`
  and `ConvertToInterfaceInt64FromAny` passed a whole float outside the type's range, such as `1e300`,
  through a bare conversion, whose result Go leaves to the platform. `ConvertToInt` and
  `ConvertToInterfaceIntFromAny` narrowed an `int64` to `int` unchecked.
- **Cause**: `utils/utils.go` (`ConvertToInt64`, `ConvertToInt`, `ConvertToInterfaceIntFromAny`,
  `ConvertToInterfaceInt64FromAny`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-079`: a fraction, NaN, an infinity or a value
  outside the type's range is refused with `FLOAT_NUMBER_IS_NOT_INTEGER`, `FLOAT_NUMBER_OUT_OF_RANGE` or
  `INTEGER_OUT_OF_RANGE_FOR_INT`. `TestIntegerConversionsRefuseWhatTheTypeCannotHold` covers it.

## BUG-078: ConvertToInterface*FromAny refused nil, and the array one refused every array

- **Reported**: 2026-12-04, in the audit of `utils/`. The functions switched on `go/types.Nil` and
  `go/types.Array`, struct types of the Go type checker that no value passed here ever has. So
  `ConvertToInterfaceBoolFromAny`, `...IntFromAny`, `...Int64FromAny`, `...Float64FromAny` and
  `ConvertToMapStringInterfaceFromAny` refused a nil instead of giving nil as written, and
  `ConvertToInterfaceArrayInterfaceFromAny` refused every `[]any`.
- **Cause**: `utils/utils.go`.
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-078`: the cases are `nil` and `[]any`; the
  string and array forms still refuse nil with `VALUE_CANT_BE_NIL`, as written.
  `TestConvertToInterfaceFromAnyHandlesNilAndArrays` covers it.

## BUG-077: IsValuesMatch took two different row ids past 2^53 for the same one

- **Reported**: 2026-12-04, in the audit of `utils/`. `IsValuesMatch` compared every pair of numbers as
  float64, so `2^53` and `2^53 + 1` (and any two neighbouring ids up there, the range time-based id
  generators use) matched. `tables`' unique-field check on insert and update calls it to tell the caller's
  own row from another one holding the same unique value, so a duplicate went through as the caller's own
  row. Two `[]byte` values panicked on `==`, and `int32`, `uint64` and other widths never matched an equal
  `int64`.
- **Cause**: `utils/utils.go` (`IsValuesMatch`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-077`: integers of any width are compared as
  integers; an integer matches a float only when the float is that whole number and within 2^53; `[]byte`
  is compared by content; maps, slices and other values that cannot be compared never match.
  `TestIsValuesMatchComparesIdsExactly` covers it.

## BUG-076: MaskForLog logged typed maps and slices whole, credentials inside included

- **Reported**: 2026-12-04, in the audit of `utils/`. `MaskForLog` and `MaskForAnswer` walked only
  `map[string]any`, `[]any` and `[]map[string]any`. A `map[string]string` (the Go form of a map-string-string
  parameter, or a header map), a `map[string][]string` or a `[]string` under a key with no rule was handed to
  the leaf masker as one value and, under default-allow, logged as it was: a `password` inside it went out in
  clear. A PII rule on such a slice masked the `%v` of the whole slice instead of each element.
- **Cause**: `utils/utils.go` (`maskForLogValue`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-076`: any map with string keys and any slice or
  array except `[]byte` is copied into `map[string]any` or `[]any` and walked like one.
  `TestMaskForLog_WalksTypedMapsAndSlices` covers it.

## BUG-075: utils/json.DeepMerge panicked on a nil target map

- **Reported**: 2026-12-04, in the audit of `utils/`. `DeepMerge(nil, x)` with a nil `utils.JSON` took the map
  branch and wrote into the nil map: `assignment to entry in nil map`.
- **Cause**: `utils/json/json.go` (`DeepMerge`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-075`: a nil target gets a new map.
  `TestDeepMergeIntoANilMap` covers it.

## BUG-074: utils/json.GetNumber truncated and wrapped numbers an integer cannot hold

- **Reported**: 2026-12-04, in the audit of `utils/`. `GetNumber` (and `GetInt64`, `GetInt`, which read row
  ids) turned a float64 into an integer type with a plain conversion: `1.5` came back as `1`, `300` as an
  `int8` as `44`, NaN, infinities and values past the type's range as whatever the conversion gave, all
  with no error. A number held as another Go integer type (`int` asked as `int64`) was refused, and the
  decimal text of an id past 2^53 lost its last digits. `GetNumberWithDefault` read only a float64, so a
  value held as the very type asked for came back as the default.
- **Cause**: `utils/json/json.go` (`GetNumber`, `GetNumberWithDefault`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-074`: a value the type cannot hold exactly
  (a fraction, NaN, an infinity, out of range, a float64 past 2^53 for an integer type) is refused with the
  reason; every Go integer and float type is read with a range check; decimal text is parsed as an integer
  first, so every digit is kept. `GetNumberWithDefault` is `GetNumber` with the default in place of an
  error. `TestGetNumberRefusesWhatAnIntegerCannotHold` and
  `TestGetNumberWithDefaultReadsEveryNumberGetNumberReads` cover it.

## BUG-073: utils/json getters wrote the whole map into their error

- **Reported**: 2026-12-04, in the audit of `utils/`. When a key was missing or of another type,
  `GetString`, `GetNumber` (and so `GetInt64`, `GetInt`, `GetFloat*`) and `GetTime` formatted the whole map
  with `%v` into the error, so a password, token or key beside the wanted key was written into the error
  and from there into the log.
- **Cause**: `utils/json/json.go` (`GetString`, `GetNumber`, `GetTime`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-073`: the error names the key and the type it
  found (or that the key is missing), never a value. `TestGetterErrorsDoNotCarryTheOtherValuesOfTheMap`
  covers it.

## BUG-072: a task whose configuration had no after_delay_sec stopped every task from starting

- **Reported**: 2026-12-04, in the audit of `task/`. `DXTask.ApplyConfigurations` returned the error of
  `json.GetNumber` when the task's entry under `tasks` had no `after_delay_sec`, so `StartAll` returned it and
  no task started, although the key is optional and `NewTask` already took a delay.
- **Cause**: `task/task.go` (`DXTask.ApplyConfigurations`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-072`: a missing key keeps the delay `NewTask` was
  given; a key that is there but not a whole number is refused with
  `TASK_CONFIGURATION_AFTER_DELAY_SEC_INVALID:<task>`. `TestApplyConfigurationsKeepsTheDelayWhenTheConfigurationNamesNone`
  and `TestApplyConfigurationsRefusesABadDelay` cover it.

## BUG-071: task.DXTaskManager.StopAll never stopped the tasks and waited for the whole error group

- **Reported**: 2026-12-04, from the review of BUG-049's fix and the audit of `task/`. `StopAll` called
  `ErrorGroupContext.Done()`, which returns a channel and cancels nothing, then waited for the whole error
  group, so in `DXApp.Stop` with an API server in the same group it never returned. A task asleep in its
  `after_delay_sec` slept on through a cancel, and `RuntimeIsActive` was written by the task's goroutine
  and read by the shutdown goroutine without a lock (a data race; a shutdown before the goroutine set it
  skipped `Cancel`).
- **Cause**: `task/task.go` (`DXTaskManager.StartAll`, `StopAll`, `DXTask.StartAndWait`, `StartShutdown`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-071`: `StopAll` signals the shutdown goroutine
  (as `api` does since BUG-049), every task's context is cancelled, the delay sleep wakes on the cancel, and
  `StopAll` waits only for the goroutines `StartAll` added, returning the first error a task ended with.
  `RuntimeIsActive` is set before the goroutine starts and read and written under a lock; `IsActive` reads
  it from elsewhere. `TestStopAllStopsItsTasksWhileTheGroupHasOtherMembers` and
  `TestStopAllReturnsTheErrorATaskEndedWith` cover it.

## BUG-070: a task that succeeded panicked on its nil error

- **Reported**: 2026-12-04, in the audit of `task/`. After `OnExecute` returned nil, the task logged
  `err.Error()`, so every successful `once` task and the first successful iteration of an `always` task
  panicked with a nil pointer dereference and took the process down.
- **Cause**: `task/task.go` (`DXTask.StartAndWait`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-070`: the error is logged with `%v`.
  `TestATaskThatSucceedsDoesNotPanic` covers both modes.

## BUG-069: HTTPClientDo put a second '?' into a GET url that already held a query

- **Reported**: 2026-12-04, from the review of BUG-064's fix. For a GET, `HTTPClientDo` (and `HTTPClient`,
  `HTTPClient2` and `ProxyHTTPAPIClient`, which call it) joined the url and the parameters with a bare `?`.
  A url that already held a query, `https://host/p?a=1` with `b=2`, went out as `?a=1?b=2`: the downstream
  read `a` as `1?b=2` and never saw `b`. An empty or nil parameter map left a trailing `?`.
- **Cause**: `api/api_endpoint_request_proxy.go` (`HTTPClientDo`).
- **Fixed**: 2026-12-04, in the commit that says `Fixes BUG-069`: the url is parsed with `net/url`; its own
  query is kept as written and the escaped parameters follow it after `&`; with no parameters the url is
  sent unchanged. A fragment stays at the end. `TestHTTPClientDoKeepsAQueryTheUrlAlreadyCarries` covers it.

## BUG-068: DXDatabaseTx.TxDelete dropped the result of a delete and the error of a failed one

- **Reported**: 2026-12-03, found while writing the test for BUG-066 in the audit of `login_system/`. The error
  check in `DXDatabaseTx.TxDelete` was inverted: a delete that succeeded returned a nil `sql.Result`, and one
  that failed returned no error, so the transaction committed as if the row were gone. `login_system`'s
  `txFireUnregister` called `RowsAffected()` on that nil result, so every logout, kick and expiry in DBOnly
  and RedisWithDB mode panicked inside the transaction. `tables`' `TxHardDelete` and `TxDeleteById` handed
  the same nil result and swallowed error to their callers.
- **Cause**: `databases/database_tx_delete.go` (`DXDatabaseTx.TxDelete`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-068`: it returns what `db.TxDelete` returns. A
  caller that relied on a failed delete looking like success now gets the error, and its transaction rolls
  back. `TestTxDeleteReturnsTheResultOfADelete`, `TestTxDeleteReturnsTheErrorOfAFailedDelete` and
  `TestDBModeUnregisterFiresTheCallback` cover it; the logout and expiry paths are now also in the BUG-066
  tests.

## BUG-067: an OpenAPI form or text body bound an operation no call could reach

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. The binder accepted a POST or PUT whose
  request body is `application/x-www-form-urlencoded` or `text/plain`, so the service started, and then
  `PreProcessRequest`, which reads only JSON, multipart, octet-stream and no body, answered every call to the
  operation 422 "Request content-type is not supported yet".
- **Cause**: `api/openapi_bind.go` (`openAPIEndPointFromOperation`, the request body branch).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-067`: such a document is refused at load with
  `OPENAPI_UNSUPPORTED_MEDIA_TYPE`, naming the media type and the operation's pointer, and nothing is bound.
  A GET's declared content type (`x-dxlib-request-content-type`) is still kept, since dxlib ignores it at
  request time. `TestOpenAPIBindRefusesABodyPreProcessRequestCannotRead` and
  `TestOpenAPIBindKeepsAContentTypeOnAGET` cover it.

## BUG-066: a session-table lookup by key reached another tenant's session

- **Reported**: 2026-12-03, from the line-by-line audit of `login_system/`. In DBOnly and RedisWithDB mode every
  statement that finds one session (read, sliding renewal, update, unregister, expiry, the delete that fires
  the unregister callback) filtered on `session_key` alone, so a `LoginSystem` for one tenant read, renewed,
  changed or removed another tenant's session whenever it was handed that session's key. The
  `LoginSystemManager` fallback scan therefore took the first instance it tried as the session's tenant and
  routed later calls there. Only the randomness of the key kept tenants apart.
- **Cause**: `login_system/login_system.go`: the `WHERE` maps of `redisWithDBInstanceUnregister`,
  `redisWithDBInstanceUpdateSessionData`, `redisWithDBExpirationCallback`, `dbOnlyInstanceGet`,
  `dbOnlyInstanceUnregister`, `dbOnlyInstanceUpdateSessionData` and `txFireUnregister`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-066`: each of them also filters on
  `appmanagement_appinstance_id` = the instance's `TenantId`, the value every row is inserted with. A
  deployment that reads sessions through an instance with another tenant id than the one that registered
  them no longer finds them. `TestDBOnlySessionLookupsAreTenantScoped` and
  `TestRedisWithDBSessionLookupsAreTenantScoped` cover it.

## BUG-065: sso read the user table's id column from the login column's key

- **Reported**: 2026-12-03, from the line-by-line audit of `sso/`. For `db_password` organizations
  `ApplyData` set `DatabaseTableUserFieldUserId` from `database_table_user_field_user_login`, so it always
  named the login column and no configuration could name the id column.
- **Cause**: `sso/sso.go` (`DXOrganization.ApplyData`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-065`: it is read from
  `database_table_user_field_user_id`; a configuration without that key keeps the login column, as before,
  and one where it is not a string is refused naming the key. `TestApplyDataReadsTheUserIdColumnFromItsOwnKey`,
  `TestApplyDataFallsBackToTheLoginColumnForTheUserId` and `TestApplyDataRefusesAUserIdColumnOfTheWrongType`
  cover it.

## BUG-064: HTTPClientDo sent GET parameters unescaped

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. For a GET, `HTTPClientDo` (and
  `HTTPClient`, `HTTPClient2` and `ProxyHTTPAPIClient`, which call it) joined each parameter as a raw `k=v`,
  so a value holding `&`, `=` or `#` added parameters of its own or cut the rest off: `a&role=admin` reached
  the downstream service as two parameters, and everything after a `#` was lost. A space made the request
  fail to build.
- **Cause**: `api/api_endpoint_request_proxy.go` (`HTTPClientDo`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-064`: keys and values are escaped with
  `url.Values.Encode` (keys now go out sorted). A caller that escaped its values itself now has them escaped
  twice and must pass them raw. `TestHTTPClientDoEscapesGETParameters` covers it.

## BUG-063: login_system RedisWithDB reported a failed session update as saved

- **Reported**: 2026-12-03, from the line-by-line audit of `login_system/`. In RedisWithDB mode
  `InstanceUpdateSessionData` logged a refused `HSET` or database update and returned `nil`, so the caller
  took a change as saved that Redis, the database or both did not hold.
- **Cause**: `login_system/login_system.go` (`redisWithDBInstanceUpdateSessionData`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-063`: both writes are still tried, and the failure
  of either is returned (both joined when both fail). `TestRedisWithDBUpdateReportsAFailedWrite` covers it.

## BUG-062: a negative tenant id shared tenant 0's sessions

- **Reported**: 2026-12-03, from the line-by-line audit of `login_system/`. The constructors gave a key prefix
  only to a tenant id above zero, so a `LoginSystem` for tenant -5 read, renewed and removed the sessions of
  tenant 0 (the single-tenant or system sessions), and the other way round.
- **Cause**: `login_system/login_system.go` (`NewLoginSystem`, `NewLoginSystemWithDB`, `NewLoginSystemDBOnly`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-062`: every tenant id other than 0 gets its prefix
  (`t-5:`). Sessions a negative tenant stored before the fix stay under the shared keys, so its users sign in
  again once. `TestNegativeTenantHasItsOwnKeyPrefix` covers it.

## BUG-061: login_system InstanceRegister panicked on nil sessionData

- **Reported**: 2026-12-03, from the line-by-line audit of `login_system/`. `InstanceRegister` and
  `InstanceRegisterWithTTL` wrote the system fields into the caller's map, which panicked when it was `nil`.
- **Cause**: `login_system/login_system.go` (`InstanceRegisterWithTTL`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-061`: a nil map is replaced by an empty one, and
  the session holds the system fields alone. `TestInstanceRegisterTakesNilSessionData` covers it.

## BUG-060: a session's user id past 2^53 came back as another id

- **Reported**: 2026-12-03, from the line-by-line audit of `login_system/`. Stored sessions were decoded with
  `json.Unmarshal` into `float64` and turned back into `int64`, so a user id of 9007199254740993 was read as
  9007199254740992, another user's id, and `InstanceUpdateSessionData` wrote the rounded id back into the
  session.
- **Cause**: `login_system/login_system.go`: every session read (`json.Unmarshal` followed by
  `fixJsonNumbers`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-060`: sessions are decoded with `UseNumber`; a whole
  top-level number comes back as `int64` with every digit, and every other number as `float64`, as before.
  `TestSessionUserIdPast2Pow53KeepsEveryDigit` covers it. A session row the database driver already decoded
  into a map is taken as it is.

## BUG-059: auth/simple Login panicked on a credential without a string secret

- **Reported**: 2026-12-03, from the line-by-line audit of `auth/`. A credential whose key matched but whose
  `secret` was missing or not a string made `Login` panic on a type assertion.
- **Cause**: `auth/simple/simple.go` (`Login`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-059`: such a credential is skipped, and the secret
  is compared in constant time. `TestLoginSkipsACredentialWithoutASecret` covers it.

## BUG-058: endpoint_rate_limiter Manager.Get always returned nil

- **Reported**: 2026-12-03, from the line-by-line audit of `endpoint_rate_limiter/`. `Get` was a stub returning
  `nil`, so a caller that reached the limiter through it panicked on the first call.
- **Cause**: `endpoint_rate_limiter/endpoint_rate_limiter_manager.go` (`Get`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-058`: `Get` returns the limiter `Init` made (the
  manager holds one for every group). `TestManagerGetReturnsTheLimiter` covers it.

## BUG-057: sso ApplyData panicked on a missing or mistyped field

- **Reported**: 2026-12-03, from the line-by-line audit of `sso/`. `DXOrganization.ApplyData` asserted each
  setting's type, so an organization configuration that left out a field, or gave it the wrong type, crashed
  the process at start-up instead of naming the field.
- **Cause**: `sso/sso.go` (`ApplyData`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-057`: every field is read through a helper that
  keeps the first missing or mistyped one, and `ApplyData` returns `SSO_ORGANIZATION_FIELD_INVALID:<field>`
  with the type it found. `TestApplyDataNamesAMissingField` covers it.

## BUG-056: auth/simple Authenticate read, and renewed, any Redis key the caller named

- **Reported**: 2026-12-03, from the line-by-line audit of `auth/`. `Authenticate` passed the caller's session
  value straight to `GETEX`, so any key of that Redis instance holding JSON was accepted as a session, and
  any key the caller named, a session or not, was given the session TTL, which made a key meant to last
  expire.
- **Cause**: `auth/simple/simple.go` (`Authenticate`): no check that the value was a key `Login` makes.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-056`: only a value of the form `Login` makes (64
  lowercase hex characters) reaches Redis; anything else is refused as an unknown session.
  `TestAuthenticateRefusesAKeyLoginDidNotMake` covers it.

## BUG-055: endpoint_rate_limiter ResetAll deleted other limiters' keys

- **Reported**: 2026-12-03, from the line-by-line audit of `endpoint_rate_limiter/`. `ResetAll` scanned
  `<prefix>:*:<group>:*`; the first `*` runs across colons, so it also deleted the attempts and blocks of a
  limiter whose prefix starts with this one's (`rl:x` for `rl`), and a group name holding `*`, `?` or `[` was
  read as a glob that reached other groups.
- **Cause**: `endpoint_rate_limiter/endpoint_rate_limiter.go` (`ResetAll`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-055`: it scans the two key forms the limiter
  writes, `<prefix>:attempts:<group>:*` and `<prefix>:blocked:<group>:*`, with the prefix and group
  glob-escaped. A group name that itself holds `:` still shares keys with the group named by its part before
  that colon, by the key format. `TestResetAllReachesOnlyItsOwnKeys` covers it.

## BUG-054: configuration GetInt and GetInt64 refused numbers read from JSON and YAML files

- **Reported**: 2026-12-03, from the line-by-line audit of `configuration/`. `GetInt` accepted only a Go `int`
  and `GetInt64` only an `int64`, but a JSON file decodes every number as `float64` and a YAML file as `int`,
  so `GetInt` failed on every JSON configuration and `GetInt64` on every JSON and YAML one with
  `CONFIGURATION_GET_INT*_TYPE_ERROR`.
- **Cause**: `configuration/configuration.go` (`GetInt`, `GetInt64`): a plain type assertion.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-054`: both read `int`, `int32`, `int64`, `uint64`
  and a whole `float64` up to 2^53 - 1; a fraction, a value out of range or a float past 2^53 (which the JSON
  decoder may already have rounded) is refused with the reason. `TestGetIntReadsJSONAndYAMLNumbers` covers it.

## BUG-053: the configuration dump showed secrets inside arrays

- **Reported**: 2026-12-03, from the line-by-line audit of `configuration/`. `FilterSensitiveData`, behind
  `ShowToLog` and `AsNonSensitiveString`, masked credential keys only in nested objects: a password or API key
  inside an array of objects (a list of upstreams, each with its own credentials) was written to the log at
  every start, and a `*SecureValue` inside an array was not masked either.
- **Cause**: `configuration/configuration.go`: neither `maskSecureValuesInMap` nor
  `utils.MaskSensitiveDataInJSON` walked arrays, and the shallow copy shared the arrays with the configuration.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-053`: the dump is a deep copy masked as it is
  built, objects inside arrays included, and the configuration itself is left unchanged.
  `TestFilterSensitiveDataMasksSecretsInsideArrays` covers it.

## BUG-052: Telegram alerts were cut inside a character, had no timeout and kept their connection

- **Reported**: 2026-12-03, from the line-by-line audit of `log/`. The handler `SetTelegramBot` installs cut
  an alert at byte 4096, often inside a multi-byte character, which Telegram refuses as invalid UTF-8, so a
  long alert in a non-ASCII language was lost. The request had no timeout, so a Telegram API that did not
  answer held the goroutine that logged the warning, and the response body was never closed, so each alert
  kept its connection. A failed send was dropped without a word.
- **Cause**: `log/log_telegram.go` (`http.PostForm` with the default client, its result discarded).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-052`: the alert is cut to 4096 characters on a
  character boundary, sent with a 10 s deadline, its body read and closed; a failure or a non-2xx answer is
  logged through `slog` (not through `DXLog`, so it raises no further alert) without the URL, which holds the
  bot token. `TestTelegramAlertIsCutOnACharacterAndClosed` covers it.

## BUG-051: an error logged with a location lost the location

- **Reported**: 2026-12-03, from the line-by-line audit of `log/`. `DXLog.LogText` replaced the caller's
  `location` with the log's prefix whenever an error was given, so `Panic(location, err)` never recorded
  where it came from.
- **Cause**: `log/log.go` (`LogText`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-051`: the prefix stands in only for an empty
  location. `TestLogTextKeepsTheCallersLocationWithAnError` covers it.

## BUG-050: GetIPAddress returned an empty address for a bare IPv6 address

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. An `X-Proxy-Client-IP`, `X-Forwarded-For` or
  `X-Real-IP` value such as `2001:db8::1` came back as `""`, so the audit log and any rate limit keyed on the
  address saw every IPv6 client as the same empty address.
- **Cause**: `api/api.go` (`GetIPAddress`) called `net.SplitHostPort` on any value with a colon and kept its
  empty result when it refused a value without a port.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-050`: the host is taken only when `SplitHostPort`
  succeeds; otherwise the value is kept, without its brackets when it is `[addr]`.
  `TestGetIPAddressKeepsABareIPv6Address` covers it.

## BUG-049: DXAPIManager.StopAll never stopped the servers, and an early shutdown left one running

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. `StopAll` called
  `ErrorGroupContext.Done()`, which only returns a channel, then waited on the group; nothing told the
  shutdown goroutine to run, so `StopAll` waited until the caller cancelled the group's context some other
  way. `DXAPI.RuntimeIsActive` was set by the serving goroutine and read by `StartShutdown` without a lock: a
  shutdown that came before the goroutine ran saw `false`, skipped `Shutdown`, and the server then started
  and stayed up.
- **Cause**: `api/api.go` (`StopAll`, `StartAndWait`, `StartShutdown`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-049`: `StopAll` closes a stop channel the
  shutdown goroutine also waits on; `StartAndWait` sets `RuntimeIsActive` before it starts the goroutine,
  and both it and `StartShutdown` use it under a lock. A `Shutdown` before `ListenAndServe` makes the
  server return `ErrServerClosed` at once. `TestStopAllStopsTheServersItStarted` covers it; on the old code
  `StopAll` still waited after 3 s.

## BUG-048: a WebSocket connection stayed open after its write pump stopped

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. In `runWSLoop`, when the write pump
  stopped on its own (a failed write, or `OnWSPeriodic` returning an error), the read loop kept reading a
  connection nobody wrote to any more: it waited as long as the client stayed connected, and a client that
  kept sending filled `Send` (256 replies) and blocked the loop for ever, holding the goroutine and the socket.
- **Cause**: `api/api_endpoint_websocket.go` (`runWSLoop`): the read loop did not know the pump had stopped.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-048`: a pump that stops on its own closes the
  connection, so `ReadMessage` returns, and the read loop also stops waiting on `Send` once the pump is
  gone. When the read loop ends first the pump leaves the connection to `OnWSClose`, as before.
  `TestWebSocketReadLoopEndsWhenTheWriterStops` covers it; the old loop still ran 3 s later.

## BUG-047: FormatNPWPorNIKCheckValid accepted text around 15 or 16 digits

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. Without a `.` or `-`, any value holding 15
  or 16 digits passed, letters, spaces, line breaks and markup included (`abc012345678901234`,
  `0123456789012345<script>`), so the `npwp` field format let such text through to the handler.
- **Cause**: `api/field_format_check.go`: the digits were counted after every other character was removed,
  and the value itself was not checked.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-047`: without separators the value must be the
  digits alone. `TestFormatNPWPorNIKCheckValidRefusesTextAroundTheDigits` covers it. The NIK branch after it
  is still unreachable (16 digits are taken as an NPWP first); that is left as it is.

## BUG-046: ProxyHTTPAPIClient refused every successful answer

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. A downstream answer of 200 was turned into
  `INVALID_PROXY_RESPONSE:200` and a 500 to the caller, so the call never succeeded.
- **Cause**: `api/api_endpoint_request_proxy.go`: the status check was inverted (it refused 2xx instead of
  anything else).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-046`: a 2xx answer is returned to the handler with
  its body and nothing is written to the caller. `TestProxyHTTPAPIClientPassesOnA200` covers it.

## BUG-045: an id past 2^53 sent as a JSON number reached the handler as a different id

- **Reported**: 2026-12-03, from the line-by-line audit of `api/`. An `int64`, `int64p`, `int64zp`,
  `nullable-int64` or `id` parameter sent as a JSON number was read through `float64`, so
  `{"id": 9007199254740993}` resolved to `9007199254740992` with no error, and a handler could read,
  change or delete the neighbouring row. `array-int64` items did the same, and a multipart value for those
  types was parsed with `ParseFloat`.
- **Cause**: `api/api_endpoint_request_parameter_value.go` (`rawValueToInt64`, the `array-int64` branch of
  `resolveValue`) accepted any whole float in the int64 range; `api/api_endpoint_request.go`
  (`multiPartValueToNative`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-045`: a JSON number for those types is taken only
  when its magnitude is at most 2^53 - 1; a larger one is refused with `INT64_NOT_EXACT_AS_JSON_NUMBER`, and
  the client sends it as a decimal string, which keeps every digit. `array-int64` items take a decimal
  string too, and a multipart value is parsed with `ParseInt`. `TestInt64ParameterPast2Pow53IsNotRounded`
  and the new rows of `TestResolveInt64RefusesFractionsAndOutOfRangeNumbers` cover it; the old path
  accepted `2^53+1` as `9007199254740992`.

## BUG-043: integer properties above 2^53 came back changed

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `DXPropertyTable.GetAsInt`,
  `GetAsIntOrDefault` and `GetAsInt64` decoded the stored JSON into `float64` and converted it, so an `INT64`
  value of 9007199254740993 came back as 9007199254740992, and a stored `1.5` was truncated to `1` without an
  error. A failed read also printed a nil error in place of the cause.
- **Cause**: `tables/tables_property_table.go` (`propertyGetAs[float64]`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-043`: integer properties are decoded with
  `json.Decoder.UseNumber` and read with `json.Number.Int64`; a fraction or a value out of range is refused
  with the reason, and `GetAsInt` refuses a value an `int` cannot hold. `TestPropertyIntegersKeepEveryDigit`
  covers it; the old `float64` path returned 9007199254740992.

## BUG-042: DXTableAuditOnly wrote SYSTEM over an identity the caller had set

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. Without a request user,
  `DXTableAuditOnly.SetInsertAuditFields` and `SetUpdateAuditFields` set `created_by_*` and
  `last_modified_by_*` to `0`/`SYSTEM` unconditionally. `Insert`, `TxInsert`, `Upsert` and `TxUpsert` run them
  again with no request, so a handler that set the user's identity first had the row recorded as SYSTEM's.
  `DXTable`'s setters keep an identity the caller set (their documented rule 2).
- **Cause**: `tables/tables_table_audit_only.go`.
- **Fixed**: 2026-12-03, in the commits that say `Fixes BUG-042`: with no request at all (`aepr` nil, the
  internal re-run) they fill only the identity fields the caller left unset, as `DXTable`'s documented rule 2
  says; a request user still always wins, and a request without a user (an endpoint open to anyone) still
  writes `0`/`SYSTEM`, so its body cannot name who created or changed the row. The first fix kept the
  caller's identity for that request too; the follow-up narrowed it. `TestAuditOnlyKeepsTheIdentityTheCallerSet`
  and `TestAuditOnlyAnonymousRequestCannotSetTheIdentity` each fail on the code before their commit.

## BUG-041: DoUpdate with no data panicked

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `DXTable.DoUpdate`,
  `DXTable.DoUpdateWithValidation` and `DXTableAuditOnly.DoUpdate` write the audit fields into the data map
  they are given. `RequestEdit` passes the request's `new` object, nil when the request leaves it out, and the
  write panicked (`assignment to entry in nil map`).
- **Cause**: `tables/tables_table_update.go`, `tables/tables_table_audit_only.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-041`: nil data is taken as an empty map, so the
  update sets the audit fields only. `TestDoUpdateWithNoDataDoesNotPanic` panics on the old code in all three.

## BUG-040: inserts that hand back the new id discarded the error of reading it

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. Fourteen insert paths read the new row
  id with `id, _ := GetInt64(returningValues, ...)`: `DXRawTable` `DoInsert`, `DoCreate`, the unique-checked
  create, `TxInsertAutoReturningId`, `InsertAutoReturningId`, `TxInsertWithEncryptionReturningId`,
  `InsertWithEncryptionReturningId`, and the `DXTable` and `DXTableAuditOnly` inserts, creates and upserts. A
  RETURNING row without a readable id (Oracle answers an empty string where the driver reported no value)
  gave the caller id 0 with a nil error, and the API answered id 0 for a row it had written, as
  `InsertReturningId` did before bfbef7f.
- **Cause**: `tables/tables_raw_table_insert.go`, `tables_auto_insert.go`, `tables_encrypted_insert.go`,
  `tables_table_insert.go`, `tables_table_audit_only.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-040`: each returns the read error; inside a
  transaction it rolls the insert back. `TestReturningIdReportsAnIdItCouldNotRead` fails on the old code.

## BUG-039: the tables package's encrypted insert and update wrote unchecked names into the statement

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `executeEncryptedInsert` and
  `executeEncryptedUpdate`, behind `TxInsertWithEncryption`, `TxUpdateWithEncryption` and the DXTable paths
  that use them, wrote the table name, every data and WHERE key, the encrypted and hash column names and the
  RETURNING list into the SQL as given. `RequestEdit` passes the request's `new` object as data, so a key
  such as `id = id OR 1=1 --` went into `SET`. An update with an empty WHERE was sent as `... WHERE `, and a
  column without its `EncryptionKeyDef` panicked. The update's RETURNING rows were not checked for an error
  that broke the result set (as BUG-012).
- **Cause**: `tables/tables_encrypted_insert.go`, `tables/tables_encrypted_updates.go`. The same class as
  BUG-025, which fixed the `databases/` copy of these statements; the `tables/` copy was not covered by it.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-039`: every name goes through `db.CheckIdentifier`
  for the engine before anything is sent (a WHERE entry whose value is a `db.SQLExpression` is written as the
  expression alone and keeps its key unchecked), an update without WHERE is refused, a column without its key
  is refused with its name, and the RETURNING rows' error is returned.
  `TestTableEncryptedStatementsRefuseWhatIsNotAnIdentifier` fails on the old code in all eight cases.

## BUG-038: encrypted paging with row_per_page 0 panicked with a divide by zero

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `executeEncryptedPaging` computed the
  page count as `totalRows / rowPerPage`, so a paging request with `row_per_page` 0 panicked.
- **Cause**: `tables/tables_encrypted_select.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-038`: a row count per page of 0 or less answers
  every row with total pages 0 and no LIMIT, as the plain paging path does. `TestEncryptedPagingWithZeroRowsPerPage`
  panics on the old code.

## BUG-034: a filter_key_values key was written into the statement as a bind name

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. The `gt`, `gte`, `lt`, `lte`, `between`
  and `like_any` operators of `filter_key_values` named their argument after the key the request sent
  (`GenerateParamName(key)`) and wrote it after the colon unquoted. A table with no `FilterableFieldNames`
  checks the key against nothing, so `{"x OR 1=1 -- ": {"op": "gt", "value": 1}}` wrote
  `"x OR 1=1 -- " > :x OR 1=1 -- _0`: SQL from the request in the statement. A qualified key (`t.amount`)
  gave a bind name the driver ends at the dot.
- **Cause**: `tables/tables_raw_table.go` (`processFilterKeyValues`, `applyOperatorFilter`),
  `tables/query_builder/tables_select_query_builder.go` (`GenerateParamName`).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-034`: a key that is not an identifier is refused
  with `INVALID_FILTER_FIELD_NAME`, and `GenerateParamName` turns every character but a letter, digit or
  underscore into an underscore and returns a name no argument holds yet. `TestFilterKeyIsNotWrittenIntoTheStatement`
  fails on the old code for all six operators.

## BUG-035: a second condition on the same field replaced the first one's value in the table builders

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `Eq`, `Ne`, `EqOrIn` (one value),
  `Like` and `ILike` on `TableSelectQueryBuilder` bound under the bare field name, `SearchLike` under
  `search_<i>`, `OrEq` under `or_<field>_<i>`, and `Ne` on the table update and delete builders under
  `w_<field>`, the name `Where` takes. A second condition on the same field overwrote the first one's value:
  a list that scoped its rows with `Eq("owner_id", mine)` and then applied a request's
  `filter_key_values {"owner_id": other}` read `owner_id = :owner_id AND owner_id = :owner_id` bound to the
  other owner's id, so the caller's own scoping was replaced by the request's.
- **Cause**: `tables/query_builder/tables_select_query_builder.go`, `tables_update_query_builder.go`,
  `tables_delete_query_builder.go`. The same class as BUG-028, on the table builders.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-035`: every value is bound under a name of its
  own; the first keeps the name it had (`owner_id`), a later one gets `_2`, `_3`...
  `TestConditionsOnTheSameFieldKeepEachValue` and `TestUpdateAndDeleteNeKeepTheWhereValue` fail on the old
  code.

## BUG-036: InStrings and OrAnyLocationCode wrote string values into the statement, open to injection on MariaDB

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `TableSelectQueryBuilder.InStrings`
  (also reached by `EqOrIn` with a string list, which `filter_key_values` sends) and `OrAnyLocationCode`
  quoted each value and doubled only the quote, as `In` did before BUG-023: on MariaDB and MySQL, where a
  backslash escapes inside a literal, `\' OR 1=1 -- ` closed the literal.
- **Cause**: `tables/query_builder/tables_select_query_builder.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-036`: both bind their values (`InStrings`
  through the builder's `BuildInClause`). `TestStringValuesAreBound` fails on the old code.

## BUG-037: the table builders' LIKE named ESCAPE '\' and used ILIKE on every engine

- **Reported**: 2026-12-03, from the line-by-line audit of `tables/`. `Like`, `ILike`, `SearchLike` and the
  `like_any` filter wrote `ESCAPE '\'`, which MariaDB and MySQL read as a literal that never closes, and
  `ILike` and `SearchLike` wrote `ILIKE`, which only PostgreSQL has: on MariaDB, SQL Server and Oracle these
  statements failed.
- **Cause**: `tables/query_builder/tables_select_query_builder.go`, `tables/tables_raw_table.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-037`: the wildcards are escaped with `!` under
  `ESCAPE '!'`, as BUG-022's fix does; the case-insensitive match is `ILIKE` on PostgreSQL and
  `LOWER(field) LIKE LOWER(:value)` elsewhere. `Like` stays case-sensitive. `TestLikeIsWrittenForTheEngine`
  fails on the old code.

## BUG-032: on Oracle the session key was written to one context and read from another

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `TxSetSessionKey` writes
  `app.encryption_key` with `DBMS_SESSION.SET_CONTEXT('APP_CTX', 'encryption_key', ...)`, and
  `models.BuildGetSessionConfigExpr` read it from there, but `databases`' encrypted statements,
  `db.SessionKeyExpression` (and through it `tables`' encrypted helpers) and the model DDL's DB-session key
  source read `SYS_CONTEXT('CLIENTCONTEXT', 'app.encryption_key')`, which is NULL. Oracle's column
  "encryption" is a cast and ignores the key (the data relies on an encrypted tablespace), but the hash salt
  was lost: `(NULL || :n)` hashed the bare value.
- **Cause**: two copies of the key-to-context rule and three readers written by hand:
  `databases/db/encryption_expression.go`, `databases/database_encryption.go`,
  `databases/database_tx_session.go`, `databases/models/database_model.go`,
  `databases/models/database_model_table.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-032`, on the owner's decision: one namespace, the
  one `TxSetSessionKey` writes. `db.OracleSessionContext` is the single rule (`app.x` is `APP_CTX`/`x`; a key
  with no dot is `APP_CTX`/key), `db.OracleSessionKeyExpression` the single read, and the writer and every
  reader use them. `TestOracleSessionKeyIsReadWhereItIsWritten` takes the context the writer bound and
  checks each reader reads it; it and `TestModelOracleSessionSaltIsReadFromTheAppContext` fail on the old code.
- **Rehash**: rows hashed on Oracle before this fix hold the hash of the bare value (no salt), so lookups by
  hash for them stop matching once the salt is read. A consumer on Oracle must, after upgrading: recompute
  every salted hash column from the decrypted value, in a transaction where `TxSetSessionKey` has set the salt
  key, and re-apply the DDL generated from `models` so views and triggers read `APP_CTX` too. Consumers on
  PostgreSQL, SQL Server and MariaDB are not affected.
- **Not tested on a live Oracle**: the statements are checked as text with a test driver only. Oracle lets
  only a context's trusted package call `SET_CONTEXT` on it (`CREATE CONTEXT app_ctx USING <package>`); if
  `APP_CTX` is bound to a package, the anonymous block `TxSetSessionKey` runs may raise ORA-01031, which
  needs a live check.

## BUG-031: CreateDatabase on Oracle created a user with a fixed, published password

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `utils.CreateDatabase` on Oracle ran
  `CREATE USER <name> IDENTIFIED BY "TemporaryPassword123!"`; the password is in this public repository, so
  every schema made this way could be signed into by anyone who reached the listener, until someone changed it.
- **Cause**: `databases/utils/utils.go`, the Oracle branch of `CreateDatabase`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-031`, on the owner's decision: the user gets a
  24-character password from `crypto/rand` (upper and lower case, digits and one of `#_$`; never logged,
  never returned, kept out of the error when the driver echoes the statement) and `ACCOUNT LOCK`.
  `TestCreateDatabaseOracleUsesARandomPasswordAndLocksTheUser` fails on the old code.
- **What a caller must do**: nobody can sign in as a user made this way until an administrator runs
  `ALTER USER <name> IDENTIFIED BY "<password>" ACCOUNT UNLOCK`. A caller that wants a known password from the
  start calls `CreateOracleUser` instead (not after `CreateDatabase`: both run `CREATE USER`, ORA-01920).
  Callers that signed in with the old fixed password stop working, as intended.
- **Not tested on a live Oracle**: the statement is checked as text with a test driver only.

## BUG-033: a statement retried after connection errors could end with a nil error

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `DXDatabase.Select`, `Count`,
  `SelectPaging`, `Update` and `Delete` retry a statement that failed on a connection error, reconnecting
  between tries, but stored the reconnect's result in the statement's `err`. When all four tries failed and
  the last reconnect succeeded (the ping passes while statements keep failing), they returned no rows, a nil
  `sql.Result` and a nil error: the caller took an update that never ran for one that did, and a call on the
  nil result panicked.
- **Cause**: `databases/database_select.go`, `database_update.go`, `database_delete.go` (and the same shape in
  `database_insert.go`, which happened to return earlier).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-033`: the reconnect's error has its own variable
  and is logged; the caller gets the statement's last error. `TestRetriedStatementsReturnTheirLastError` fails
  on the old code for the five.

## BUG-030: KillConnections on MariaDB reported success with connections still open

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. The MariaDB branch skipped rows it
  could not scan, ignored the error of every `KILL` and never checked the listing for an error raised
  mid-stream, so it returned nil with sessions still connected; `DropDatabase` then failed on its own later
  with no word of why.
- **Cause**: `databases/utils/utils.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-030`: the list is read whole and its errors
  returned; each failed `KILL` is named in the error, except 1094 (unknown thread id: the session ended by
  itself). `TestKillConnectionsMariaDBReportsWhatItCouldNotKill` fails on the old code.
- **Corrected before release**: the first fix recognised 1094 by the digits in the error text, so a refusal
  such as error 1095 "You are not owner of thread 1094" was skipped as gone. It now takes the server's
  error number (`*mysql.MySQLError`, `Number == 1094`); the test's case for thread 1094 refused with 1095
  fails on the first fix.

## BUG-029: the insert, update and delete builders' Returning took any text

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `Returning(fields...)` on
  `InsertQueryBuilder`, `UpdateQueryBuilder` and `DeleteQueryBuilder` stored the names unchecked. PostgreSQL,
  MariaDB and SQL Server quote them, but the Oracle path (`query/oracle_returning.go`) writes them unquoted
  into `RETURNING ... INTO` and into the SELECT it runs before an update or delete, so SQL in a name ran.
- **Cause**: `databases/db/query/builder/{insert,update,delete}_query_builder.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-029`: each name must pass `IsValidIdentifier`,
  as `Set` and `Where` already require; otherwise the builder's `Error` is set.
  `TestReturningRefusesWhatIsNotAnIdentifier` fails on the old code for all three.

## BUG-028: a second Where on the same field replaced the first one's value

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `Where` on `UpdateQueryBuilder` and
  `DeleteQueryBuilder` named its argument `w_<field>`, so `Where("id", 1).Where("id", 2)` wrote
  `id = :w_id AND id = :w_id` bound to 2: the statement updated or deleted the rows with id 2, where the
  caller's conditions matched none.
- **Cause**: `databases/db/query/builder/update_query_builder.go`, `delete_query_builder.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-028`: a name already taken gets `_2`, `_3`...
  `TestWhereOnTheSameFieldKeepsEachValue` fails on the old code for both builders.

## BUG-027: a builder's WithCTE was never written into the statement

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `SelectQueryBuilder.WithCTE` stored
  the clause and `BuildCTEClause` could build it, but neither `SelectWithSelectQueryBuilder2`,
  `CountWithSelectQueryBuilder2` nor their transaction variants called it: a query over the CTE's name ran
  against a table of that name, if one existed, or failed.
- **Cause**: `databases/db/query/select_query.go`, `select_tx_query.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-027`: all four write the WITH clause first.
  `TestSelectAndCountWriteTheirCTEs` fails on the old code for all four.

## BUG-026: CountWithSelectQueryBuilder2 with GROUP BY returned the first group's size

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. A COUNT over a GROUP BY returns one
  row per group; `CountWithSelectQueryBuilder2` read the first row, so it returned the size of one group, not
  the number of groups. `TxCountWithSelectQueryBuilder2` wrapped the grouped query but wrote
  `) AS _grouped`, which Oracle refuses twice (no AS before a table alias; no leading underscore).
- **Cause**: `databases/db/query/select_query.go`, `select_tx_query.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-026`: both wrap the grouped query and count its
  rows, aliased `grouped_count`, without AS on Oracle. `TestCountWithGroupByCountsTheGroups` fails on the old
  code on all four engines.

## BUG-025: the encrypted insert, update and select wrote unchecked names into the statement

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `DXDatabaseTx.InsertWithEncryption`,
  `UpdateWithEncryption` and `SelectWithEncryption` wrote the table name, every data and WHERE key, the column
  and RETURNING lists, the column definitions' names and the ORDER BY text into the SQL as given: a data map
  or filter built from a request body carried SQL straight into the statement (`WHERE id = id OR 1=1 -- = $1`,
  `ORDER BY id; DROP TABLE t`). An update with an empty WHERE map was sent as `... WHERE ` and a column
  definition without its `EncryptionKeyDef` panicked.
- **Cause**: `databases/database_encryption.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-025`: every name goes through
  `db.CheckIdentifier` for the engine before anything is sent, ORDER BY must be a list of
  `<identifier> [ASC|DESC]`, an update without WHERE is refused (as `Delete` does), and a definition without
  its key is refused with its field name. `TestEncryptedStatementsRefuseWhatIsNotAnIdentifier` fails on the old
  code in all ten cases.

## BUG-023: In and NotIn wrote string values into the statement, open to injection on MariaDB

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `SelectQueryBuilder.BuildInClause`
  (used by the table builder's `In`) and `SelectQueryBuilder.NotIn` put each string value between single
  quotes, doubling only the quote. MariaDB and MySQL treat a backslash inside a string literal as an escape by
  default, so the value `\' OR 1=1 -- ` became `'\'' OR 1=1 -- '`: the literal closed after the escaped
  quote and the rest ran as SQL.
- **Cause**: `databases/db/query/builder/select_query_builder.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-023`: string values are bound as named arguments
  (`in__<n>`, a name not already in the builder's arguments), on every engine. Integer values stay inline.
  `TestInClauseBindsStringValues` fails on the old code on all four engines. `utils.SQLBuildWhereInClauseStrings`
  builds the same inline list but returns a bare string with no arguments, so it cannot bind without a new
  signature; it is listed in `BUG_OUTSTANDING.md` until that is settled.

## BUG-022: ConditionGroup.SearchLike escaped with a backslash but named no ESCAPE character

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `SearchLike` escaped `%` and `_` in
  the search text with a backslash, which is the default LIKE escape on PostgreSQL and MariaDB only. SQL
  Server, Oracle and SQLite have none, so there a search for `50%` matched `50\` followed by anything, and a
  backslash in the text was doubled into the pattern.
- **Cause**: `databases/db/query/builder/condition_group.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-022`: every LIKE names `ESCAPE '!'`, and `!`,
  `%` and `_` in the text are escaped with `!`; a backslash is matched as itself. On SQL Server `[` still
  opens a character class (escaping it with `!` would make Oracle refuse the pattern, ORA-01424, and the group
  does not know its engine). `TestConditionGroupSearchLikeNamesItsEscape` fails on the old code.

## BUG-021: LogDBOperation's masking masked nothing

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `maskSensitiveArgs`, which
  `LogDBOperation` runs before it logs a statement's arguments, copied them unchanged: a password bound to the
  statement went into the log in clear, at debug level on success and error level on failure. The JSON masking
  used by the insert, update, delete and upsert logs and by `DBOperationError` masked top-level keys only, so a
  `password` inside a nested map was logged too.
- **Cause**: `databases/db/log.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-021`: a named argument is masked by its name; a
  positional argument, which has no name to judge it by, is logged as its type only; nested maps and slices are
  masked at every level. `TestLogMaskingHidesSensitiveValues` fails on the old code on all three.

## BUG-018: a SELECT's HAVING values were never bound and its keys never checked

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `SQLPartConstructSelect` writes
  `having <col>=:<col>` after a GROUP BY, but `BaseSelect` and `BaseTxSelect` bound only the WHERE map. A
  HAVING value therefore failed the statement (`could not find name`), or, when WHERE named the same column,
  ran with WHERE's value: `where status=$1 ... having status=$2` bound `where-value` twice. HAVING keys were
  written into the statement without `CheckIdentifier`.
- **Cause**: `databases/db/select.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-018`: HAVING placeholders are named
  `having__<col>` and bound from the HAVING map when a GROUP BY is there, and HAVING keys are checked like
  WHERE keys (a `SQLExpression` value is passed over, its key not being written).
  `TestSelectBindsHavingValuesOfTheirOwn` fails on the old code on all four engines.

## BUG-019: Count and TxCount refused the subquery their documentation offers

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. Count and TxCount wrap a subquery
  source as `(<subquery>) as subquery__sq_<n>` and then call `BaseSelect`/`BaseTxSelect`, which check the
  source with `CheckIdentifier` as a table name, so every subquery count failed with `invalid table name` on
  PostgreSQL, SQL Server and Oracle. On MariaDB `QualifyTableNameForExec` first quoted the whole wrapped
  subquery in backticks as one table name, which passed the check and sent a statement naming a table that
  does not exist.
- **Cause**: `databases/db/count.go` reused the public select, whose source must be a table name.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-019`: Count and TxCount call `baseSelect` /
  `baseTxSelect` with the source marked as their own wrapped subquery, which is neither qualified nor checked
  as a name; `BaseSelect` and `BaseTxSelect` keep the check. `TestCountAcceptsASubquery` fails on the old code
  on all four engines (on MariaDB by the quoted statement).
- **Corrected before release**: the first fix trusted the old subquery guess (a parenthesis anywhere, three
  spaces, a word such as `from `), so a table name holding SQL (`users) x; DELETE FROM accounts; --`) skipped
  the check and reached the database; `SelectPaging` reached it through `TxCount`. Only one balanced
  `( SELECT ... )` or `( WITH ... )` with no `;`, `--` or `/*` is now written as it is; anything else is checked
  as a table name. `TestCountRefusesSQLPassedAsATableName` fails on the first fix: the hostile names reach
  the driver.

## BUG-020: Count and TxCount with GROUP BY were refused on PostgreSQL, SQL Server and Oracle

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`, found by BUG-018's test. With a
  GROUP BY and no count expression, Count selects the literal `1` per group; the select-list check in
  `BaseSelect` sent `1` to `CheckIdentifier`, whose patterns for those three engines need a leading letter or
  underscore, so the count failed with `invalid field name: 1`. MariaDB's pattern accepts digits.
- **Cause**: `databases/db/select.go`, the field-name loops of `BaseSelect` and `BaseTxSelect`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-020`: an integer literal in the select list is
  passed over like an expression. `TestCountWithGroupBy`; the old code's failure shows in
  `TestSelectBindsHavingValuesOfTheirOwn`'s TxCount calls on the three engines.

## BUG-016: on Oracle, Delete and Insert without RETURNING bound a SQLExpression as an argument

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. A `SQLExpression` value is written
  into the SQL text; `Delete`/`TxDelete` (always) and `Insert`/`TxInsert` (without RETURNING) still left it in
  the argument map, and `OracleSafeBindNames` binds every key of that map, so go-ora received the struct as a
  named argument and refused the statement ("call register type before use user defined type (UDT)"). The
  other engines go through `sqlx.Named`, which binds only the names the SQL uses, so only Oracle failed.
- **Cause**: `databases/db/delete.go` copied the expression into `convertedWhereValues`; `insert.go`'s
  no-RETURNING path passed `convertedFieldValues` as it was; `OracleSafeBindNames` (`utils.go`) did not skip
  it.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-016`: `OracleSafeBindNames` skips a
  `SQLExpression` for every caller, and `Delete`/`TxDelete` no longer put it in the map.
  `TestOracleDeleteAndInsertBindNoSQLExpression` fails on the old code for all four functions.

## BUG-017: Upsert bound insertData, updateData and whereKeys as one map

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `Upsert` and `TxUpsert` merged the
  three maps into one parameter map keyed by column. A column in both insertData and updateData was inserted
  with updateData's value; the UPDATE branch on PostgreSQL (`EXCLUDED.<col>`), MariaDB (`VALUES(<col>)`) and
  SQL Server (`src.<col>`) assigned the INSERT's value, not updateData's; a column only in updateData was set
  to NULL on PostgreSQL and MariaDB and named a column the MERGE source does not have on SQL Server; and a
  whereKeys value overwrote the same column in both. `DXTable.Upsert` passes the same values in both maps, so
  it did not show; a direct caller with different values did.
- **Cause**: `databases/db/upsert.go`, `prepareUpsert`'s single `mergedArgs` map and the four builders'
  UPDATE assignments.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-017`: the three maps are bound as `i_<col>`,
  `u_<col>` and `w_<col>`, and every UPDATE branch assigns `:u_<col>`. `TestUpsertBindsInsertAndUpdateValuesApart`
  fails on the old code on all four engines, direct and in a transaction.

## BUG-014: an UPDATE that named a column in both SET and WHERE bound the WHERE value into SET

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `Update` and `TxUpdate` put the SET
  and WHERE values into one parameter map keyed by column name, so `SET status=:status WHERE status=:status`
  bound the WHERE value to both: `Update(..., {"status": "new"}, {"status": "old"}, ...)` wrote `old` over
  `old`, changed nothing and reported success. A compare-and-set on a state column is the usual case.
- **Cause**: `databases/db/update.go`, the "combine SET and WHERE values" step of both functions.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-014`: `updateClausesAndParams` gives the SET
  placeholder of a column that is also in WHERE a name of its own (`<column>__set`); every other statement is
  unchanged. `TestUpdateKeepsSetAndWhereValuesApartForTheSameColumn` fails on the old code on all four
  engines.

## BUG-015: an UPDATE's SET key went into the statement unchecked when its value was a SQLExpression

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `Update` and `TxUpdate` skipped
  `CheckIdentifier` for a SET key whose value was a `SQLExpression`, but the key is still written into the
  statement as the column (`<key>=<expression>`), so a key such as `name=name, secret=(select ...), x` ran as
  SQL on every engine.
- **Cause**: `databases/db/update.go`, the SET-name validation loops of `Update` and `TxUpdate`, which
  copied the WHERE loop's skip (in WHERE the key is not written for an expression; in SET it is).
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-015`: every SET key is checked.
  `TestUpdateRefusesAnUncheckedSetKeyBeforeAnExpression` fails on the old code on all four engines.

## BUG-013: a quoted identifier with one doubled quote let a lone quote end it early

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `CheckIdentifier` accepted a quoted
  identifier when its content held the quote character doubled anywhere, so `"a""b" , (select secret from
  users) as "c"` passed: the lone `"` after `b` ends the identifier and the rest runs as SQL. Every builder
  that checks a table or column name with `CheckIdentifier` and then puts it in the statement was open to it,
  on PostgreSQL, Oracle, MariaDB (backticks) and SQL Server's `"` form. SQL Server's `[...]` form checked for
  `[` where `]` is the character that closes it, so `[col[name]` was refused although it is valid.
- **Cause**: `databases/db/sqlchecker.go`, the quoted branch of `CheckIdentifier`: one `strings.Contains` of
  the doubled quote stood for every occurrence.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-013`: every closing-quote character inside the
  content must be doubled, and NUL is refused. `TestCheckIdentifierRefusesAQuoteThatClosesEarly` fails on
  the old code (five breakouts accepted, `[col[name]` refused).

## BUG-012: a result set that broke mid-stream was returned as complete

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. `rows.Next()` returns false both at
  the end of a result set and when the connection breaks; only `rows.Err()` tells them apart, and it was never
  read. A dropped connection or a server-side error after the first rows gave a short result and no error.
- **Cause**: `RawQueryRows`, `RawTxQueryRows` (`databases/db/raw_query.go`), `BaseQueryRows2`,
  `TxBaseQueryRows2` (`databases/db/query/base/`), and the encrypted select and update-returning loops in
  `databases/database_encryption.go`.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-012`: each loop checks `rows.Err()` and returns
  it, wrapped with the query. `TestRawQueryRowsReportsAnErrorRaisedMidStream` (a fake driver whose result set
  fails after one row) fails on the old code; `TestBaseQueryRows2ReportsAnErrorRaisedMidStream` and
  `TestExecuteEncryptedSelectReportsAnErrorRaisedMidStream` hold the other loops to the same.

## BUG-011: SelectPaging panicked when its commit failed, and lost the commit error

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. When the read transaction's
  commit failed, the deferred handler printed `err.Error()` with `err` still nil, which panicked; and the
  commit error itself was only printed, so a caller that recovered got the rows of a transaction that did
  not commit.
- **Cause**: `databases/db/select.go`, the commit branch of `SelectPaging`'s deferred function.
- **Fixed**: 2026-12-03, in the commit that says `Fixes BUG-011`: a failed commit now returns
  `SELECT_PAGING_COMMIT_ERROR` wrapping the driver's error, with no rows. `TestSelectPagingReturnsTheCommitError`
  panics on the old code.

## BUG-010: VaultMapString put a secret value that is not a string into its error

- **Reported**: 2026-12-02, found while adding the AppRole client: `VaultMapString` answered a value that is
  not a string (a number, a map) with `vault value for key <key> is not a string: <value>`, so the secret
  itself reached the error and every log line that printed it.
- **Cause**: the error formatted the value with `%v`.
- **Fixed**: 2026-12-02. Commit `2c9528f` changed the error to name the key, the path and the value's type
  (`%T`), never the value; the commit that says `Fixes BUG-010` adds `TestVaultMapStringErrorHoldsNoValue`,
  which fails on the old line.

## BUG-008: client WebSocket frames were masked with keys from math/rand (GO-2026-6278)

- **Reported**: 2026-12-02, by the owner, from osv-scanner on `go.mod`: GO-2026-6278 /
  GHSA-w67g-5rqw-f597 in `github.com/gorilla/websocket` v1.5.3. Before the fix: osv-scanner flagged
  `go.mod` (and the frozen SBOM records under `sbom/v1.128.0` and later); `govulncheck ./...` reported dxlib
  affected, with traces through `websocket/client.Dial` (`websocket.Dialer.DialContext`) and the server side
  in `api/api_endpoint_websocket.go`; grype and trivy reported nothing (their databases do not carry it yet).
- **Cause**: gorilla/websocket v1.5.3 draws the 4-byte mask key of every client frame from `math/rand`, which
  is predictable. The fix exists upstream only as commit `d67f418` on `main`; the advisory's fixed version is
  a pseudo-version, and no tag newer than v1.5.3 exists.
- **Fixed**: 2026-12-02, in the commit that says `Fixes BUG-008`. dxlib carries `websocket/gorillaws`, a copy
  of v1.5.3 with `d67f418`'s `conn.go` change (mask keys from `crypto/rand`); `websocket/client`, `api` and
  their tests import it, and `github.com/gorilla/websocket` is gone from `go.mod`, which is what clears the
  scanners' finding. `TestMaskKeyFromCryptoRand`, `TestClientFrameUsesMaskRand`. Retiring the copy is BUG-009.
  The exported types are now the copy's: a consumer that passes dxlib's `*websocket.Conn` or
  `*websocket.Dialer` to code typed against the upstream module imports
  `github.com/donnyhardyanto/dxlib/websocket/gorillaws` instead.

## BUG-007: a paging list could answer only the table's OrderByFieldNames as its columns

- **Reported**: 2026-12-02, by a consuming project that works around it. An operation whose 200 response
  declares its rows' properties (a view's columns beyond the sortable ones) still got only
  `OrderByFieldNames`; a caller could pre-set `qb.OutFields`, but that skipped the decryption mapping, so
  an encrypted column came back as ciphertext.
- **Cause**: `DoPagingWithSelectQueryBuilder` had one column source and applied the decryption mapping to
  it alone.
- **Fixed**: 2026-12-02, in the commit that says `Fixes BUG-007`. `DXAPIEndPoint.DeclaredListColumns`
  reads the row properties under `list.rows` (or `data.list.rows`) of the 200 response;
  `DXRawTable.AnswerDeclaredListColumns` (off by default) makes `DoRequestSearchPagingList` answer them,
  each checked as a plain column name; `TableSelectQueryBuilder.ListColumns` carries them and gets the same
  decryption mapping; an operation that declares none keeps `OrderByFieldNames`.
  `TestDeclaredListColumns*`, `TestListOutFieldsDecryptsDeclaredColumns`.

## BUG-006: the items of an array parameter were not checked against their enum

- **Reported**: 2026-12-02, by a consuming project that works around it. A document's
  `items: {type: string, enum: [...]}` bound without error, but the reader dropped `items.enum`, so any
  item passed; an `Enum` declared in Go on an `array-string` parameter was compared with the whole
  array's formatted text (`[a b]`), which no scalar member matches, so every call was refused.
- **Cause**: `enum` is not one of the bounds the reader refuses or carries below `items`, and `Validate`
  had one comparison for every type.
- **Fixed**: 2026-12-02, in the commit that says `Fixes BUG-006`. On `array`, `array-string` and
  `array-int64`, `Enum` lists what each item may be: `Validate` checks every item (case-insensitively, by
  formatted text, as before) and names the first one outside it (`INVALID_ENUM_VALUE:name[i]=...`); the
  reader carries `items.enum` onto the parameter and refuses an `enum` on the array itself; the emitter
  writes `items.enum`. `TestArrayItemsAreCheckedAgainstTheEnum`, `TestDocumentItemsEnumIsBoundAndEnforced`,
  `TestDocumentEnumOnTheArrayItselfIsRefused`, and the all-types round trip with item enums.

## BUG-005: values a pre-process hook put in LocalData were gone once the body was read

- **Reported**: 2026-12-02, by a consuming project that works around it. `OnBeforePreProcessRequest` runs
  before `PreProcessRequest` and may record what it learned (a tenant, a proxy identity) in
  `aepr.LocalData`, but `PreProcessRequest` replaced the map with a new one, so the middlewares and the
  handler never saw it.
- **Cause**: `PreProcessRequest` reset `LocalData` together with the other per-request fields, although
  `NewEndPointRequest` already gives every request its own map.
- **Fixed**: 2026-12-02, in the commit that says `Fixes BUG-005`. `PreProcessRequest` makes the map only
  when it is nil. `TestLocalDataSetBeforeTheBodyIsReadSurvives`.

## BUG-004: a POST to an operation that declares no request body was refused

- **Reported**: 2026-12-02, by a consuming project that works around it. An operation without a
  `requestBody` binds to `RequestContentTypeNone`; a POST or PUT to it fell to the "content-type is not
  supported yet" arm of `PreProcessRequest` and was answered 422 before the handler ran, whatever the
  client sent.
- **Cause**: the POST/PUT switch had arms for JSON, multipart and octet-stream only.
- **Fixed**: 2026-12-02, in the commit that says `Fixes BUG-004`. A call with no body, white space only,
  or `{}` is accepted; any other body is refused with 422 `REQUEST_BODY_NOT_DECLARED` (nothing would read
  it); the body cap still answers 413; mandatory `X-Var` parameters are still checked.
  `TestPostWithoutDeclaredBody*`.

## BUG-003: a failed DXRedis.Connect left a Redis client running for the life of the process

- **Reported**: 2026-11-15, from the review of the dxlib_module Redis connection change. Every failed
  `DXRedis.Connect` on a single node (no Sentinel) left a go-redis Ring behind; a caller that retries
  during a Redis or Valkey outage piled up one per attempt, each pinging the dead address every 500 ms.
- **Cause**: up to v1.133.0, `Connect` built `redis.NewRing` and returned on a failed `Ping` without
  closing it. Closing it (added in 9823d1e) frees the connection pool but not the Ring's heartbeat: in
  go-redis v8.11.5 `NewRing` starts `ringShards.Heartbeat`, which loops on its ticker with no way out, so
  even a closed Ring keeps one goroutine and its ticker. go-redis v9 stops the heartbeat in `Close`
  (`heartbeatCancelFn`), but moving to v9 changes the type of the exported `Connection` field and is a
  change for every consumer.
- **Fixed**: 2026-11-15, in the commit that says `Fixes BUG-003`. On a single node `Connect` first pings
  through a plain one-connection client with the same address, database, credentials and TLS settings,
  closes it, and builds the Ring only once that ping has answered; the Ring is still closed when its own
  first `Ping` fails. The Sentinel path closes its failover client on a failed `Ping`, which stops all of
  its goroutines. `TestFailedConnectLeavesNoGoroutineBehind` makes 20 failed Connects against a refused
  port on each path and checks the goroutine count does not grow; on the code before the fix it grew by
  20 on a single node. Still open, by go-redis v8's design: a Ring that did connect keeps its heartbeat
  goroutine after `Disconnect`, so a process that connects and disconnects repeatedly keeps one idle
  goroutine per cycle until dxlib moves to go-redis v9.

## BUG-001: releases claimed an SBOM they did not carry (v1.128.0 to v1.132.0)

- **Reported**: 2026-10-28, by a consumer who needs the SBOM for an audit. The releases v1.129.0 to
  v1.132.0 said in their notes "SBOM: dxlib-<version>.cdx.json (CycloneDX, 124 components)", but none
  had an asset, and the repository held no `sbom/<tag>/` records for any release from v1.128.0 on.
- **Cause**: `.github/workflows/release.yml` ran GoReleaser on every `v*` tag push and published the
  release at once (`release.draft` unset). GitHub makes a published release immutable, so the SBOM
  upload that followed was refused with HTTP 422 for each of v1.129.0 to v1.132.0; the scan summary
  still went into the notes, claiming the file. v1.128.0 was released before SBOMs were made at all.
  The `sbom/<tag>/` records were introduced on 2026-10-28, after these releases.
- **Fixed**: 2026-10-28. GoReleaser leaves a draft (`release.draft: true`, b2be0f4), published only once
  both SBOMs are on it; v1.132.1 was the first release made that way. `sbom/v1.128.0/` to `sbom/v1.132.0/`
  were scanned from their tags and committed, each with the findings its tree had then (fixed in v1.132.1)
  and an `osv-scanner.toml` naming them as that release's; `sbom/v1.132.1/` was scanned again without the
  component outside the tree that the first scan picked up. v1.128.0, not immutable, got both SBOMs
  attached (checksums equal to the committed files). v1.129.0 to v1.132.0 stay without an asset: an
  immutable release takes none, so their SBOMs are the records alone, and their notes are corrected to
  say so once the records are on `main`. The README's Compliance and Security section says where the
  SBOMs are and how to verify them, and `.agentq-release.json` adds trivy to the release scan.
