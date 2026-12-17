Feature: Pipeline tests using the flights dataset
    Test hierarchical record rejection and ensuring that records are removed correctly including
    any "orphan" records generated from record removal in parent entities.

    Scenario: A perfect flights file
        Given I submit the flights file perfect_flights.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the staff entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are no file rejections from the business_rules phase
        And there are no record rejections from the business_rules phase
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 3         |
            | staff       | 15        |
            | flights     | 10        |
            | passengers  | 25        |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 0     |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 3                           | 3                           |
            | staff       | 15                          | 15                          |
            | flights     | 10                          | 10                          |
            | passengers  | 25                          | 25                          |

    Scenario: A flights submission where the root record is rejected
        Given I submit the flights file missing_country_id.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the staff entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there is 1 record rejection from the data_contract phase
        And there are errors with the following details and associated error_count from the data_contract phase
            | FailureType | ErrorCode          | error_count |
            | record      | CountryIdIsMissing | 1           |
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType  | ErrorCode            | error_count |
            | record     | AirportHasNoCountry  | 3           |
            | record     | StaffHasNoAirport    | 15          |
            | record     | FlightHasNoAirport   | 10          |
            | record     | PassengerHasNoFlight | 25          |
            | submission | NoValidCountries     | 1           |
            | submission | NoValidAirports      | 1           |
            | submission | NoValidFlights       | 1           |
            | submission | NoValidStaff         | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 0         |
            | airport     | 0         |
            | staff       | 0         |
            | flights     | 0         |
            | passengers  | 0         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 4     |
            | number_record_rejections     | 54    |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 0                           |
            | airport     | 3                           | 0                           |
            | staff       | 15                          | 0                           |
            | flights     | 10                          | 0                           |
            | passengers  | 25                          | 0                           |

    Scenario: A flights submission where a child primary key is rejected
        Given I submit the flights file missing_flight_id.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the staff entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType | ErrorCode            | error_count |
            | record    | FlightIDMissing      | 1           |
            | record    | PassengerHasNoFlight | 3           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 3         |
            | staff       | 15        |
            | flights     | 9         |
            | passengers  | 22        |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 4     |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 3                           | 3                           |
            | staff       | 15                          | 15                          |
            | flights     | 10                          | 9                           |
            | passengers  | 25                          | 22                          |

    Scenario: A flights submission with only country id and name submitted
        Given I submit the flights file only_country_id.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType  | ErrorCode           | error_count |
            | record     | CountryHasNoAirport | 1           |
            | submission | NoValidCountries    | 1           |
            | submission | NoValidAirports     | 1           |
            | submission | NoValidFlights      | 1           |
            | submission | NoValidStaff        | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 0         |
            | airport     | 0         |
            | staff       | 0         |
            | flights     | 0         |
            | passengers  | 0         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 4     |
            | number_record_rejections     | 1     |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 0                           |
            | airport     | 0                           | 0                           |
            | staff       | 0                           | 0                           |
            | flights     | 0                           | 0                           |
            | passengers  | 0                           | 0                           |

    Scenario: A flights submission with a rejection on a node with one mandatory node
        Given I submit the flights file singular_node_rejections.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType  | Status | ErrorCode                | error_count |
            | record     | error  | InvalidFlightDestination | 2           |
            | record     | error  | PassengerHasNoFlight     | 4           |
            | record     | error  | AirportHasNoStaff        | 1           |
            | record     | error  | AirportHasNoFlights      | 1           |
            | record     | error  | CountryHasNoAirport      | 1           |
            | submission | error  | NoValidCountries         | 1           |
            | submission | error  | NoValidAirports          | 1           |
            | submission | error  | NoValidStaff             | 1           |
            | submission | error  | NoValidFlights           | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 0         |
            | airport     | 0         |
            | staff       | 0         |
            | flights     | 0         |
            | passengers  | 0         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 4     |
            | number_record_rejections     | 9     |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 0                           |
            | airport     | 1                           | 0                           |
            | staff       | 0                           | 0                           |
            | flights     | 2                           | 0                           |
            | passengers  | 4                           | 0                           |

    Scenario: A flights submission with a rejection on a node with two mandatory nodes
        Given I submit the flights file multi_node_file_rejection.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType | Status | ErrorCode            | error_count |
            | record    | error  | StaffIDMissing       | 7           |
            | record    | error  | AirportHasNoStaff    | 1           |
            | record    | error  | FlightHasNoAirport   | 1           |
            | record    | error  | PassengerHasNoFlight | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 1         |
            | staff       | 1         |
            | flights     | 1         |
            | passengers  | 1         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 10    |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 2                           | 1                           |
            | staff       | 8                           | 1                           |
            | flights     | 2                           | 1                           |
            | passengers  | 2                           | 1                           |

    Scenario: A flights submission with many types of rejections in a single submission
        Given I submit the flights file flights_full_regression.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are errors with the following details and associated error_count from the data_contract phase
            | FailureType | ErrorCode          | error_count |
            | record      | AirportIdIsMissing | 1           |
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType | Status | ErrorCode                | error_count |
            | record    | error  | InvalidFlightDestination | 1           |
            | record    | error  | PassengerNameMissing     | 1           |
            | record    | error  | StaffIDMissing           | 4           |
            | record    | error  | PassengerHasNoFlight     | 3           |
            | record    | error  | StaffHasNoAirport        | 1           |
            | record    | error  | FlightHasNoAirport       | 2           |
            | record    | error  | AirportHasNoStaff        | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 3         |
            | staff       | 3         |
            | flights     | 3         |
            | passengers  | 2         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 14    |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 5                           | 3                           |
            | staff       | 8                           | 3                           |
            | flights     | 6                           | 3                           |
            | passengers  | 6                           | 2                           |

    Scenario: A flights submission where mandatory entity has no records submitted
        Given I submit the flights file only_country_id.xml for processing
        And A duckdb pipeline is configured with schema file 'flights_add_reader_checks.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And there are errors with the following details and associated error_count from the file_transformation phase
            | FailureType | ErrorCode    | error_count |
            | submission  | AIRPORTEMPTY | 1           |
        And the latest audit record for the submission is marked with processing status error_report
        When I run the error report phase
        Then An error report is produced

    Scenario: A flights submission where group rejection for node triggered by multiple children
        Given I submit the flights file multi_group_rej_for_single_node.xml for processing
        And A duckdb pipeline is configured with schema file 'flights.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | FailureType | ErrorCode           | error_count |
            | record      | AirportHasNoFlights | 1           |
            | record      | AirportHasNoStaff   | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 2         |
            | flights     | 10        |
            | staff       | 15        |
            | passengers  | 25        |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 2     |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 3                           | 2                           |
            | staff       | 15                          | 15                          |
            | flights     | 10                          | 10                          |
            | passengers  | 25                          | 25                          |

    Scenario: A flights submission with a rejection on a node with two mandatory nodes (spark)
        Given I submit the flights file multi_node_file_rejection.xml for processing
        And A spark pipeline is configured with schema file 'flights_spark.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are no file rejections from the data_contract phase
        And there are no record rejections from the data_contract phase
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType | Status | ErrorCode            | error_count |
            | record    | error  | StaffIDMissing       | 7           |
            | record    | error  | AirportHasNoStaff    | 1           |
            | record    | error  | FlightHasNoAirport   | 1           |
            | record    | error  | PassengerHasNoFlight | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 1         |
            | staff       | 1         |
            | flights     | 1         |
            | passengers  | 1         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 10    |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 2                           | 1                           |
            | staff       | 8                           | 1                           |
            | flights     | 2                           | 1                           |
            | passengers  | 2                           | 1                           |

    Scenario: A flights submission with many types of rejections in a single submission (spark)
        Given I submit the flights file flights_full_regression.xml for processing
        And A spark pipeline is configured with schema file 'flights_spark.dischema.json'
        And I add initial audit entries for the submission
        Then the latest audit record for the submission is marked with processing status file_transformation
        When I run the file transformation phase
        Then the country entity is stored as a parquet after the file_transformation phase
        And the airport entity is stored as a parquet after the file_transformation phase
        And the flights entity is stored as a parquet after the file_transformation phase
        And the passengers entity is stored as a parquet after the file_transformation phase
        And the latest audit record for the submission is marked with processing status data_contract
        When I run the data contract phase
        Then there are errors with the following details and associated error_count from the data_contract phase
            | FailureType | ErrorCode          | error_count |
            | record      | AirportIdIsMissing | 1           |
        When I run the business rules phase
        Then there are errors with the following details and associated error_count from the business_rules phase
            | ErrorType | Status | ErrorCode                | error_count |
            | record    | error  | InvalidFlightDestination | 1           |
            | record    | error  | PassengerNameMissing     | 1           |
            | record    | error  | StaffIDMissing           | 4           |
            | record    | error  | PassengerHasNoFlight     | 3           |
            | record    | error  | StaffHasNoAirport        | 1           |
            | record    | error  | FlightHasNoAirport       | 2           |
            | record    | error  | AirportHasNoStaff        | 1           |
        And the final entities have the following row counts
            | entity_name | row_count |
            | country     | 1         |
            | airport     | 3         |
            | staff       | 3         |
            | flights     | 3         |
            | passengers  | 2         |
        When I run the error report phase
        Then An error report is produced
        And The statistics entry for the submission shows the following information
            | parameter                    | value |
            | number_submission_rejections | 0     |
            | number_record_rejections     | 14    |
            | number_warnings              | 0     |
        And the entity statistics match the following information
            | entity_name | number_of_submitted_records | number_of_records_projected |
            | country     | 1                           | 1                           |
            | airport     | 5                           | 3                           |
            | staff       | 8                           | 3                           |
            | flights     | 6                           | 3                           |
            | passengers  | 6                           | 2                           |
