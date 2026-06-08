# TODO

- Build out pokemon API, fetchign details, table structure, etc. 
    - Based on the API, how do you actually want it look like in duckdb and bigquery?
    - Also check out the list/root endpoints, looks like we get record counts, would be nice to validate against
    - ie - what do you want to nest/unnest?
- Implement incremental loading
- Pipeline stats and metadata logging / persisting
- Migrate to bigquery
    - Split out pipeline destination configuration
    - Cloud Storage staging
- How to expose to API and CLI handlers?
- How to run local vs bigquery?
    - app config? 
    - pipeline arg?
- Check out the DLT tools (openAPI building, AI tools, etc.) and build  skill or something for creating new pipelines from rest APIs
    - After getting demo structre in place create a SKILL or rule, or other context to build out new pipelines in the same way
    - Chekc out https://github.com/dlt-hub/dlt-init-openapi - generate pipelines from openAPI specs... (currently can't install....)
